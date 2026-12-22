"""One approved edition, one read-after-release audit. Never opens the legacy queue."""
from __future__ import annotations

import hashlib
import io
import re
import time
from urllib.parse import quote, urlsplit

from . import gate, ocr
from .acquire import Stop
from .common import MIB, decode, digest, fingerprint, integer, require, uid, wire

VERSION = "d140.edition-recheck.v1"


def plan(value, approved):
    """Bind the operator's detached approval to both historical receipts."""
    require(fingerprint(value) == digest(approved) and value.get("schema") == VERSION,
            "missing or different edition approval")
    item, name = value["id"], value["source_file"]
    require(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]*", item) and not item.endswith(".")
            and re.fullmatch(r"[^/\\%\x00-\x1f]+_djvu\.txt", name)
            and value["meta"]["url"] == "https://archive.org/metadata/" + item
            and value["ocr"]["url"] == "https://archive.org/download/" + item + "/" + quote(name, safe="")
            and isinstance(value["date"], str) and value["date"][:4] == str(integer(value["year"], 1996, 2001))
            and value["title"] and digest(value["observation_digest"]), "wrong edition or route")
    for ref, maximum in ((value["meta"], 2*MIB), (value["ocr"], 6*MIB)):
        digest(ref["sha256"])
        integer(ref["bytes"], 1, maximum)
    # A second approval cannot turn the same archived content into a fresh original.
    return fingerprint([VERSION, item, value["ocr"]["sha256"]])


def _member(value, data):
    doc = decode(data)
    fields = doc["metadata"]
    group = fields.get("collection", [])
    if isinstance(group, str):
        group = [group]
    require(isinstance(group, list) and not any(
        str(t).strip().lower() in ("inlibrary", "printdisabled", "sim_microfilm") for t in group)
        and not doc.get("is_unavailable") and all(not src.get("is_dark")
        and str(src.get("access-restricted-item", False)).lower() in ("false", "0", "none")
        for src in (doc, fields)), "restricted issue")
    require(fields.get("identifier") == value["id"] and fields.get("date") == value["date"]
            and fields.get("title") == value["title"] and ocr.edition_date(value, fields.get("date")),
            "changed edition")
    matches = [r for r in doc["files"] if r.get("name") == value["source_file"]]
    require(len(matches) == 1 and not matches[0].get("private")
            and int(matches[0]["size"]) == value["ocr"]["bytes"]
            and re.fullmatch(r"[a-f0-9]{40}", matches[0]["sha1"]), "unavailable OCR member")
    return doc, matches[0]


def _read(value, transfer, raw, receipt):
    meta, body = io.BytesIO(), io.BytesIO()
    transfer.read(value["meta"]["url"], meta, 2*MIB, exact=False, redirects=False)
    raw["meta"] = meta.getvalue()
    receipt["meta_sha256"] = hashlib.sha256(raw["meta"]).hexdigest()
    receipt["meta_exact"] = receipt["meta_sha256"] == value["meta"]["sha256"]
    doc, member = _member(value, raw["meta"])
    addr = value["ocr"]["url"]
    transfer.item_servers = ocr._replicas(doc)
    transfer.item_suffix = urlsplit(addr).path.removeprefix("/download")
    transfer.item_alternates = ocr._alternate_paths(doc, transfer.item_suffix)
    target, _ = transfer.read(addr, body, value["ocr"]["bytes"], exact=True, redirects=True)
    data = body.getvalue()
    receipt.update(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data), final=target)
    require(len(data) == value["ocr"]["bytes"] and receipt["sha256"] == value["ocr"]["sha256"]
            and hashlib.sha1(data, usedforsecurity=False).hexdigest() == member["sha1"]
            and not data.startswith((b"\x1f\x8b", b"%PDF-")), "different OCR content")
    raw["ocr"] = data


def recover(copies, value, *, approved):
    """Use the existing catalogue request journal and IA budget. No annual decisions."""
    scope = plan(value, approved)
    owner = copies.frontier
    policy = owner.providers["ia"]
    require(owner.kind == "recorded" and "archive.org" in policy["hosts"]
            and policy.get("ia_item_servers") is True, "no IA item grant")
    request = dict(provider="ia", requests_max=9, bytes_max=10*MIB, reuse=None)
    attempt = uid()
    addr = value["meta"]["url"]

    def reserve(db):
        row = db.execute("SELECT id FROM catalogue_copy_attempt WHERE scope=? LIMIT 1", (scope,)).fetchone()
        if row:
            return dict(state="prior", id=row[0]), None
        now = copies.clock()
        pair = owner._reserve(db, request, now, attempt, node="seeder")
        if not pair:
            return dict(state="wait"), None
        window, grant = pair
        grant.update(source_url=addr, hosts=["archive.org"], ia_item_servers=True, network_timing=True)
        db.execute("""INSERT INTO catalogue_copy_attempt VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)""",
                   (attempt, scope, addr, "ia", now, grant["expires_at"], request["requests_max"],
                    request["bytes_max"], window, wire(grant)))
        return window, grant

    window, grant = copies._transaction(owner, reserve)
    if grant is None:
        return window, {}

    def persist(value):
        def note(db):
            require(db.execute("UPDATE catalogue_copy_attempt SET cost=? WHERE id=? AND reported IS NULL",
                               (wire(value), attempt)).rowcount == 1, "missing edition audit")
        copies._transaction(owner, note)

    cost = dict(requests=0, bytes=0, unknown=False)
    tx = copies.transfer({"grant": grant}, cost, persist, agent=copies.agent, timeout=25)
    raw = {}
    result = dict(id=attempt, schema=VERSION, approval=approved, scope=scope, url=addr,
                  source=value["ocr"]["url"], code=0, state="unverified")
    start = time.monotonic()
    try:
        _read(value, tx, raw, result)
        result.update(code=200, state="received")
    except Stop as exc:
        result.update(code=cost.get("last_status", 0), state=exc.reason)
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
        result.update(state="inspection_failed", error=str(exc)[:100])
    cost["elapsed_ms"] = round((time.monotonic()-start)*1000)
    result.update(at=copies.clock(), cost=cost)

    def reconcile(db):
        require(db.execute("""UPDATE catalogue_copy_attempt SET cost=?,reported=?,response=?
                WHERE id=? AND reported IS NULL""", (wire(cost), result["at"], wire(result), attempt)).rowcount == 1,
                "changed edition audit")
        gate.reconcile(db, dict(window=window, attempt_id=attempt, **request), cost, result["at"], "ia",
                       reason=result["state"])

    copies._transaction(owner, reconcile)
    return result, raw
