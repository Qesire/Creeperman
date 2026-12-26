"""Private authority proposals for replayable archive and link-graph evidence.

There is no worker endpoint or standalone settlement command. Only the existing
controller writer calls drain(). Compilation and preview never open a writable
A. A proposal hash is a content identifier, not an operator credential.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import re
import tempfile
import time
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path

from .. import source_review
from ..competition_export import _classify
from ..core import YEARS, canonical, host, sha
from ..locking import collector_lock
from ..source_settlement import Coordinator, _directory
from . import (
    archive95_directory, boardwatch_directory, catalog_copies, consultants_directory,
    custodian_ia_cdx, custodian_ia_response, custodian_rules as rules, custodian_wayback,
    drum_graph, jisc_graph, local, portal, published_directories,
)
from .common import (
    DEFAULT_LIMITS, decode, digest, fingerprint, integer, require, save, seconds, sync_dir, wire,
)

SCHEMA = "d140.operator-custodian.v1"
PROFILES = {
    "published-directories": (published_directories.VERSION, "published-directories", "archive"),
    "consultants": (consultants_directory.VERSION, "consultants-directory", "tar"),
    "archive95": (archive95_directory.VERSION, "archive95-directory", "tar"),
    "boardwatch": (boardwatch_directory.VERSION, "boardwatch-isp", "text"),
    "ia-cdx": (custodian_ia_cdx.VERSION, "ia-cdx", "cdx"),
    "ia-cdx-response": (custodian_ia_response.VERSION, "ia-cdx-response", "cdx"),
    "ia-wayback": (custodian_wayback.VERSION, "ia-wayback", "json"),
    "pandora": (rules.PANDORA_VERSION, "nla-pandora", "html"),
    "arquivo": (rules.ARQUIVO_VERSION, "arquivo-pwa9609", "csv"),
    "webkb": (rules.WEBKB_VERSION, "cmu-webkb", "webkb-tar"),
    "jisc": (rules.JISC_VERSION, "ukwa-jisc", "jisc"),
    "drum": (drum_graph.VERSION, "umn-drum", "tar"),
}


class ResearchOnly(ValueError):
    """No individually provable core key or more material than this writer accepts."""


class InvalidApproval(ValueError):
    """Only bad input is isolated. Operational, fencing and commit errors propagate."""


def paths(inbox):
    return inbox.root / "authority" / "custodian-reviews"


def _private(inbox, name, *, create=False):
    base = inbox.root / "authority"
    require(base.is_dir() and not base.is_symlink(), "invalid authority directory")
    home = base.resolve()
    root = paths(inbox)
    for path in (root, root / name):
        if create and not path.exists():
            path.mkdir(mode=0o700, exist_ok=True)
            sync_dir(path.parent)
        require(not path.is_symlink() and path.resolve() == home / path.relative_to(base),
                "custodian authority directory redirected")
        if path.exists():
            st = path.stat()
            require(path.is_dir() and (os.name == "nt" or
                    (st.st_uid == os.geteuid() and not st.st_mode & 0o022)), "untrusted custodian directory")
    return root / name


def _read(path, maximum):
    path = Path(path)
    require(path.is_file() and not path.is_symlink(), "a regular receipt or source file is required")
    if path.stat().st_size > maximum:
        raise ResearchOnly("object exceeds the configured evidence packet budget")
    with path.open("rb") as file:
        data = file.read(maximum + 1)
    require(len(data) <= maximum, "object changed during read")
    return data


def _b64(data):
    return base64.b64encode(data).decode("ascii")


def _original(encoded, receipt, maximum):
    require(isinstance(encoded, str) and 0 < integer(receipt["bytes"]) <= maximum
            and len(encoded) == 4 * ((receipt["bytes"] + 2) // 3), "unexpected original extent")
    data = base64.b64decode(encoded, validate=True)
    require(len(data) == receipt["bytes"] and hashlib.sha256(data).hexdigest() == digest(receipt["sha256"]),
            "source receipt differs from original bytes")
    return data


def _receipt(value, *, partial=False):
    """Keep explicit acquisition identity, excluding headers and credentials."""
    require(isinstance(value, dict) and isinstance(value.get("url"), str), "missing acquisition receipt")
    codes = {str(value[k]) for k in ("http", "status", "code") if k in value}
    require(codes == {"200"} or (partial and codes == {"206"}), "unsuccessful or inconsistent retrieval")
    require(value.get("exit", 0) == 0 and value.get("curl_exit", 0) == 0
            and value.get("final_url", value["url"]) == value["url"], "unverified transfer")
    result = dict(url=value["url"], http=int(next(iter(codes))), sha256=digest(value["sha256"]),
                  bytes=integer(value["bytes"], 1))
    if "code" in value or "scope" in value:
        # Native catalogue_copy_attempt rows must match the private lookup chain.
        tep, cost = value["tep"], value["cost"]
        require(value["code"] == 200 and value["state"] in ("received", "prior")
                and value["scope"] == fingerprint([catalog_copies.VER, tep, result["url"]])
                and re.fullmatch(r"[0-9a-f]{32}", value["id"])
                and cost["unknown"] is False and integer(cost["requests"], 1)
                and integer(cost["bytes"]) >= result["bytes"], "unbound catalogue acquisition")
        result.update(tep=tep, scope=value["scope"], id=value["id"], code=200, state=value["state"],
                      at=seconds(value["at"]), cost={"unknown": False, "requests": cost["requests"],
                      "bytes": cost["bytes"], "elapsed_ms": integer(cost["elapsed_ms"])})
    elif value.get("tep"):
        result["tep"] = str(value["tep"]).removeprefix("/tep/")
    return result


DIRECTORIES = {"archive95": archive95_directory, "boardwatch": boardwatch_directory,
               "consultants": consultants_directory, "published-directories": published_directories}


def _profile_receipt(profile, value):
    if profile in ("consultants", "published-directories"):
        return DIRECTORIES[profile].validate_receipt(value)
    if profile != "archive95":
        return _receipt(value, partial=profile == "drum")
    # This is a retained volume. The certificate binds its metadata, the
    # inventory attempt and the selected original page fields separately.
    a = archive95_directory
    require(isinstance(value, dict) and set(value) == {
                "url", "sha256", "bytes", "inventory_url", "inventory_id", "inventory_sha1", "inventory_sha256"}
            and value["url"] == a.URL and value["sha256"] == a.BODY and integer(value["bytes"]) == a.SIZE
            and value["inventory_url"] == a.METADATA and value["inventory_sha1"] == a.SHA1
            and isinstance(value["inventory_id"], str) and re.fullmatch("[0-9a-f]{32}", value["inventory_id"])
            and digest(value["inventory_sha256"]), "unbound Archive95 volume")
    return dict(value)


def _catalogue_lookup(proof, receipt, limits):
    tep = rules._catalogue(receipt["url"], None)[2]
    require(str(receipt.get("tep", tep)).removeprefix("/tep/") == tep, "different NLA title")
    if "scope" in receipt or proof is not None:
        source = _receipt(proof["receipt"])
        page = _original(proof["response"], source, limits.compressed)
        title = "/tep/" + tep
        require(source == proof["receipt"] and source["url"] == catalog_copies.availability(title)
                and source["tep"] == title and source["id"] != receipt["id"]
                and catalog_copies.preserved(title, page) == receipt["url"], "different NLA archive copy")
    return tep


def _task(profile, receipt):
    _, family, fmt = PROFILES[profile]
    return dict(source_id=family + "-" + fingerprint([receipt["url"], receipt["sha256"]]),
                source_url=receipt["url"], origin_family=family, format=fmt,
                input={"sha256": receipt["sha256"], "bytes": receipt["bytes"]})


def _binding(inbox, context):
    source = inbox.root / "authority/frozen.json"
    raw = _read(source, inbox.limits.uncompressed)
    frozen = decode(raw)
    require(context.binding and context.binding == frozen["authority"] and context.tlds
            and frozen["data_kind"] == context.data_kind == inbox.kind
            and frozen["rule_version"] == context.rule_version, "different freeze or review authority")
    return dict(schema=SCHEMA, kind=inbox.kind, authority=context.binding["id"], policy=context.policy_sha256,
                rule_version=context.rule_version, freeze=hashlib.sha256(raw).hexdigest())


@contextmanager
def _context(inbox, settings, *, index=False):
    cfg = local._configuration(inbox, settings)
    if not index:
        cfg["baseline"] = None
    with tempfile.TemporaryDirectory() as tmp, closing(source_review.ReviewContext(cfg, Path(cfg["state"]), tmp)) as ctx:
        require(not index or ctx.index is not None, "unavailable frozen B")
        yield ctx
        require(ctx.unchanged(), "policy or baseline changed during review")


def _selected(keys, limits):
    if keys is None:
        return None
    result = set()
    for h, year in keys:
        require(host(h) == h and type(year) is int and year in YEARS, "invalid exact host-year selection")
        result.add((h, year))
        if len(result) > limits.records:
            raise ResearchOnly("split selection into configured packet sizes")
    require(result, "empty host-year selection")
    return result


def _produce(plan, context, limits):
    profile, material, receipt = plan["profile"], plan["material"], plan["receipt"]
    require(profile in PROFILES and plan["recipe"] == PROFILES[profile][0]
            and isinstance(plan["reviewer"], str) and plan["reviewer"].strip()
            and receipt == _profile_receipt(profile, receipt), "unknown or unbound recipe")
    task = _task(profile, receipt)
    require(plan["task"] == task, "custodian task identity mismatch")
    kwargs = dict(task=task, receipt=receipt, reviewer=plan["reviewer"], context=context,
                  location="sha256:" + task["input"]["sha256"])
    if profile in DIRECTORIES:
        require(set(material) == {"extract", "certificate"}
                and len(material["extract"]["rows"]) <= limits.records, "unexpected directory package")
        directory = DIRECTORIES[profile]
        yield from directory.decisions(material["extract"], material["certificate"], **kwargs)
        return
    if profile == "jisc" and "extract" in material:
        require(set(material) == {"extract", "certificate"}
                and len(material["extract"]["rows"]) <= limits.records
                and len(wire(material["extract"])) <= limits.compressed, "unexpected JISC package")
        yield from jisc_graph.selected_decisions(material["extract"], material["certificate"], **kwargs)
        return
    if profile == "drum":
        require(set(material) == {"extract", "certificate"}
                and len(material["extract"]["rows"]) <= limits.records, "unexpected DRUM package")
        yield from drum_graph.selected_decisions(material["extract"], material["certificate"], **kwargs)
        return
    fields = {"body"} | ({"lookup"} if profile == "pandora" else {"indexes"} if profile == "arquivo" else set())
    require(set(material) == fields, "foreign material in review")
    body = _original(material["body"], receipt, limits.compressed)
    if profile == "pandora":
        tep = _catalogue_lookup(material["lookup"], receipt, limits)
        yield from rules.pandora_decisions(body, tep=tep, **kwargs)
    elif profile == "ia-cdx":
        yield from custodian_ia_cdx.decisions(body, **kwargs)
    elif profile == "ia-cdx-response":
        yield from custodian_ia_response.decisions(body, **kwargs)
    elif profile == "ia-wayback":
        yield from custodian_wayback.decisions(body, **kwargs)
    elif profile == "webkb":
        yield from rules.webkb_decisions(body, **kwargs)
    elif profile == "jisc":
        yield from rules.jisc_decisions(body, **kwargs)
    else:
        indexes = material["indexes"]
        require(isinstance(indexes, dict) and indexes and all(re.fullmatch(r"0|[1-9][0-9]*", k) for k in indexes),
                "document the approved PWA subcollections")
        yield from rules.arquivo_decisions(body, capture_indexes={int(k): v for k, v in indexes.items()}, **kwargs)


def _collect(plan, context, limits, wanted):
    selected = {}
    for row in _produce(plan, context, limits):
        key = row["hostname"], row["year"]
        if (wanted is not None and key not in wanted) or key in selected:
            continue
        if len(selected) == limits.records or len(wire(row)) > limits.line:
            raise ResearchOnly("select a bounded subset of the available evidence")
        require(row["review_rule_id"] == plan["recipe"] and row["source_sha256"] == plan["receipt"]["sha256"]
                and row["source_url"] == plan["receipt"]["url"] and row["record_locator"]
                and row["date_semantics"] and row["evidence"]["observed_year"] == row["year"]
                and row["evidence"]["hostname"] == row["hostname"]
                and _classify(row, context.binding["id"], context, policy_sha256=context.policy_sha256) == ("main", None),
                "custodian entry failed direct review")
        selected[key] = row
    if not selected:
        raise ResearchOnly("no qualified core host-year in this material")
    require(wanted is None or selected.keys() == wanted, "missing or ineligible selected observation")
    return sorted(selected.values(), key=lambda r: (r["year"], r["hostname"]))


def _entries(rows):
    return [dict(hostname=r["hostname"], year=r["year"], line=r["parser_record_line"],
                 evidence_id=r["evidence_id"], decision_sha256=fingerprint(r)) for r in rows]


def propose(inbox, settings, *, profile, original, receipt, reviewer, wanted=None, lookup=None,
            capture_indexes=None, certificate=None):
    """Compile local bytes into a transportable, unapproved, content-pinned proposal.

    For modern NLA, lookup is (locate receipt, availability bytes). For certified graphs and directories,
    original is the bound extraction. The separate certificate must be
    obtained from the authority-side operator who checked the volume.
    """
    require(profile in PROFILES, "unsupported custodian profile")
    receipt = _profile_receipt(profile, receipt)
    limits = inbox.limits
    graph_extract = profile == "jisc" and (isinstance(original, dict) or certificate is not None)
    if profile == "drum" or profile in DIRECTORIES or graph_extract:
        require(certificate and isinstance(original, dict), f"trusted local {profile.upper()} extraction required")
        material = dict(extract=original, certificate=certificate)
    else:
        data = original if isinstance(original, bytes) else _read(original, limits.compressed)
        if len(data) > limits.compressed:
            raise ResearchOnly("large originals stay on the extraction machine")
        material = dict(body=_b64(data))
        if profile == "pandora":
            material["lookup"] = None if lookup is None else dict(receipt=_receipt(lookup[0]), response=_b64(lookup[1]))
        elif profile == "arquivo":
            material["indexes"] = {str(k): v for k, v in (capture_indexes or {}).items()}
    with _context(inbox, settings) as context:
        plan = dict(**_binding(inbox, context), profile=profile, reviewer=reviewer, recipe=PROFILES[profile][0],
                    receipt=receipt, task=_task(profile, receipt), material=material)
        plan["entries"] = _entries(_collect(plan, context, limits, _selected(wanted, limits)))
    if len(wire(plan)) + 1 > limits.uncompressed:
        raise ResearchOnly("review package exceeds configured evidence size")
    return plan


def extract_drum(path, receipt, wanted, *, limits=DEFAULT_LIMITS):
    """Trusted local operation. Never send the original tar to the controller."""
    r = _receipt(receipt, partial=True)
    keys = _selected(wanted, limits)
    require(keys, "a narrow exact-host selection is required")
    proof, certificate = drum_graph.selected_rows(path, source_url=r["url"], input_bytes=r["bytes"],
                                                 input_sha256=r["sha256"], wanted=keys)
    if len(wire(proof)) > limits.compressed:
        raise ResearchOnly("partition this graph selection before transport")
    return proof, certificate


def extract_jisc(path, receipt, wanted, *, limits=DEFAULT_LIMITS):
    """Validate a complete retained gzip and issue only selected UKWA graph rows."""
    r = _receipt(receipt)
    keys = _selected(wanted, limits)
    require(keys, "a narrow exact-host selection is required")
    proof, certificate = jisc_graph.selected_rows(path, r, keys)
    if len(wire(proof)) > limits.compressed:
        raise ResearchOnly("partition this graph selection before transport")
    return proof, certificate


def decisions(inbox, context, plan):
    binding = _binding(inbox, context)
    require(set(plan) == set(binding) | {"profile", "reviewer", "recipe", "receipt", "task", "material", "entries"}
            and all(plan[key] == value for key, value in binding.items())
            and isinstance(plan["entries"], list) and 0 < len(plan["entries"]) <= inbox.limits.records
            and len(wire(plan)) + 1 <= inbox.limits.uncompressed, "unbound custodian proposal")
    wanted = _selected(((row["hostname"], row["year"]) for row in plan["entries"]), inbox.limits)
    rows = _collect(plan, context, inbox.limits, wanted)
    require(wire(_entries(rows)) == wire(plan["entries"]), "different source observation or review decision")
    version = fingerprint(plan)
    for row in rows:
        row["custodian_review"] = dict(approval=version, profile=plan["profile"], recipe=plan["recipe"],
                                        original=f"authority/custodian-reviews/approved/{version}.json",
                                        acquisition=fingerprint(plan["receipt"]))
        row["evidence_id"] = fingerprint([version, row["evidence_id"]])
        require(_classify(row, plan["authority"], context, policy_sha256=plan["policy"]) == ("main", None),
                "unexportable custodian decision")
    return rows


def _outside(index, rows):
    index.verify_sources()
    result = [r for r in rows if not index.contains(r["year"], r["hostname"])]
    index.verify_sources()
    return result


def _known(inbox, keys):
    """Read a bounded projection of current A without starting a Coordinator."""
    root = inbox.root / "authority"
    if (root / "initialized.json").is_file():
        with portal.readonly(root / "ledger.sqlite") as db:
            return {key for key in keys if db.execute(
                "SELECT 1 FROM discovery_seen WHERE hostname=? AND year=?", key).fetchone()}
    pointer = decode((root / "current-reviewed.json").read_bytes())
    require(pointer["ledger"] == "reviewed-" + digest(pointer["sha256"]) + ".jsonl", "unknown ledger layout")
    found, checksum = set(), hashlib.sha256()
    with (root / pointer["ledger"]).open("rb") as f:
        for raw in f:
            checksum.update(raw)
            record = decode(raw)
            key = record["hostname"], record["year"]
            if key in keys:
                found.add(key)
    require(checksum.hexdigest() == pointer["sha256"], "published A changed during preview")
    return found


def preview(inbox, settings, plan):
    """A point-in-time estimate only. Final membership is decided in import_settlement."""
    with _context(inbox, settings, index=True) as context:
        rows = decisions(inbox, context, plan)
        outside = _outside(context.index, rows)
        keys = {(r["hostname"], r["year"]) for r in outside}
        remainder = keys - _known(inbox, keys)
        estimate = sum((context.weights.get(h.rsplit(".", 1)[-1], Decimal(0)) for h, _ in remainder), Decimal(0))
        return dict(state="preview", approval=fingerprint(plan), profile=plan["profile"], qualified=len(rows),
                    baseline=len(rows) - len(outside), outside_b=len(keys), current_a=len(keys) - len(remainder),
                    prospective_keys=len(remainder), estimated_eed=str(estimate))



def _active(inbox):
    file = paths(inbox) / "control.json"
    if not file.exists() and not file.is_symlink():
        return set(PROFILES)
    control = decode(_read(file, inbox.limits.line))
    require(control["schema"] == SCHEMA and control["freeze"] == sha(inbox.root / "authority/frozen.json")
            and isinstance(control["enabled"], list) and set(control["enabled"]) <= set(PROFILES),
            "invalid custodian controls")
    return set(control["enabled"])


def set_enabled(inbox, enabled, *, fence, profile=None):
    """Pause all custody reviews, or one family. Keep existing jobs and receipts."""
    require(type(enabled) is bool and (profile is None or profile in PROFILES), "invalid profile switch")
    with collector_lock(inbox.root / "settlement", wait=True):
        fence()
        _private(inbox, "approved", create=True)
        modes = _active(inbox)
        change = {profile} if profile else set(PROFILES)
        modes = modes | change if enabled else modes - change
        control = dict(schema=SCHEMA, freeze=sha(inbox.root / "authority/frozen.json"),
                       enabled=sorted(modes), at=time.time())
        save(paths(inbox) / "control.json", control, replace=True)
        return control


def _file(inbox, folder, version, *, create=False):
    return _private(inbox, folder, create=create) / (digest(version) + ".json")


def _grant(plan, version, wall_millis):
    return dict(schema=SCHEMA, approval=version, freeze=plan["freeze"], profile=plan["profile"],
                acquisition=fingerprint(plan["receipt"]), reviewer=plan["reviewer"],
                extraction=fingerprint(plan["material"].get("certificate")),
                review_cost=dict(requests=0, bytes=0, wall_millis=integer(wall_millis, 1)))


def approve(inbox, settings, plan, *, expected, receipt, fence, certificate=None):
    """Commission exactly one previewed proposal using independent operator inputs.

    The expected digest, acquisition and (for a graph extract) extraction
    certificate must come from the operator, never from a Worker HTTP payload.
    """
    fence()
    started = time.monotonic_ns()
    version = digest(expected)
    require(fingerprint(plan) == version
            and plan["receipt"] == _profile_receipt(plan["profile"], receipt)
            and certificate == plan["material"].get("certificate"), "approval or trusted receipt mismatch")
    report = preview(inbox, settings, plan)
    cost = max(1, math.ceil((time.monotonic_ns() - started) / 1_000_000))
    require(report["approval"] == version, "proposal changed during preview")
    with collector_lock(inbox.root / "settlement", wait=True):
        fence()
        require(plan["profile"] in _active(inbox) and fingerprint(plan) == version, "paused or changed proposal")
        if _file(inbox, "settled", version).exists():
            return dict(report, state="settled")
        require(not _file(inbox, "held", version).exists(), "approval has a hold")
        path = _file(inbox, "approved", version, create=True)
        pending = _file(inbox, "pending", version, create=True)
        require(not path.is_symlink() and not pending.is_symlink(), "redirected operator file")
        if pending.exists():
            require(_read(path, inbox.limits.uncompressed) == wire(plan) + b"\n", "different pending approval")
        else:
            save(path, plan)
            fence()
            save(pending, _grant(plan, version, cost))
    return dict(report, state="queued")


def _pending(inbox):
    directory = _private(inbox, "pending")
    if not directory.is_dir():
        return
    active = _active(inbox)
    if not active:
        return
    markers = None
    for p in sorted(directory.glob("*.json")):
        if not re.fullmatch(r"[0-9a-f]{64}", p.stem):
            continue
        # Resolve the private marker directories once for this enumeration.
        # settle() independently authenticates all paths again before use
        # and under the ownership fence.
        if markers is None:
            markers = [_private(inbox, name) for name in ("held", "settled")]
        if any((folder / p.name).exists() for folder in markers):
            continue
        try:
            profile = decode(_read(p, inbox.limits.line)).get("profile")
            if profile in PROFILES and profile not in active:
                continue
        except (KeyError, TypeError, ValueError, RecursionError):
            pass   # isolate malformed markers in the same way as malformed proposals
        yield p


def next_request(inbox):
    return next(_pending(inbox), None)


def _checked(inbox, settings, version):
    """Untrusted data errors are confined to validation, before the writer."""
    with _context(inbox, settings) as context:
        try:
            request = _file(inbox, "pending", version)
            path = _file(inbox, "approved", version)
            marker = _read(request, inbox.limits.line)
            grant = decode(marker)
            raw = _read(path, inbox.limits.uncompressed)
            plan = decode(raw)
            require(fingerprint(plan) == version and wire(grant) == wire(
                _grant(plan, version, grant["review_cost"]["wall_millis"])), "approval digest or grant changed")
            rows = decisions(inbox, context, plan)
            return plan, rows, grant, hashlib.sha256(marker).hexdigest(), hashlib.sha256(raw).hexdigest()
        except (KeyError, TypeError, ValueError, AttributeError, IndexError, OverflowError, RecursionError,
                EOFError, OSError) as exc:
            if isinstance(exc, OSError) and exc.errno is not None:
                raise
            raise InvalidApproval(type(exc).__name__) from exc


def _award(c, plan, rows, grant, fence):
    outside = _outside(c._baseline(), rows)
    stats = dict(approved=len(plan["entries"]), qualified=len(rows), baseline=len(rows)-len(outside),
                 outside_b=len(outside))
    if not outside:
        return dict(**stats, new_count=0, net_eed="0", settlement=None, idempotent=False)
    version, task = grant["approval"], plan["task"]
    # Do not subtract A here. The coordinator rechecks it inside its own
    # import transaction, including after a process death before publication.
    directory = _directory(c.state / "receipts", version, outside, c.binding, c.rule_version, c.model,
                           c._meta("published_sha256"))
    with (directory / "reviewed_decisions.jsonl").open("rb") as source:
        for row in outside:
            require(source.readline() == canonical(row), "different retained custodian decision")
        require(not source.read(1), "unexpected additional settlement row")
    node = "d140-custodian:" + version
    with c.f.db:
        c.f.policy.register(node, kind="artifact", family=task["origin_family"], url=task["source_url"],
                            operator=plan["recipe"], state="reviewed", context="D140 dated web evidence")
    pointer = Path(c.assets["reviewed_pointer"])
    with collector_lock(pointer, wait=True):
        head = decode(pointer.read_bytes())
        require(head["sha256"] == c._meta("published_sha256") and head["authority"] == plan["authority"],
                "custodian publication diverged")
        fence()
        result = c.f.policy.import_settlement(
            directory, c.model, node_id=node, scope_id="reviewed-custodian:" + version,
            complete=True, learn_zero=False, cost=grant["review_cost"],
            metric_context=dict(job=version, source_id=task["source_id"]))
    return dict(**stats, new_count=result["new_count"], net_eed=str(result["net_eed"]),
                settlement=result["batch_id"], idempotent=result["idempotent"])


def _credit(c, plan, grant, stats):
    version = grant["approval"]
    expected = (stats["settlement"], plan["profile"], plan["task"]["source_id"], stats["approved"],
                stats["qualified"], stats["baseline"])
    with c.f.db:
        c.f.db.execute("""CREATE TABLE IF NOT EXISTS d140_custodian_credit(
            approval TEXT PRIMARY KEY, at REAL NOT NULL, batch_id TEXT UNIQUE, profile TEXT NOT NULL,
            source TEXT NOT NULL, approved INTEGER NOT NULL, qualified INTEGER NOT NULL, baseline INTEGER NOT NULL)""")
        c.f.db.execute("""INSERT INTO d140_custodian_credit VALUES(?,?,?,?,?,?,?,?)
                          ON CONFLICT(approval) DO NOTHING""", (version, time.time(), *expected))
        row = c.f.db.execute("""SELECT at,batch_id,profile,source,approved,qualified,baseline
                                FROM d140_custodian_credit WHERE approval=?""", (version,)).fetchone()
        require(tuple(row)[1:] == expected, "conflicting custodian audit receipt")
    return row[0]


def _finish(request):
    request.unlink(missing_ok=True)
    sync_dir(request.parent)


def settle(inbox, settings, request, *, fence):
    """Only for the controller writer. Reparse outside the settlement lock."""
    fence()
    version = digest(request.stem)
    require(request == _file(inbox, "pending", version), "private custodian queue required")
    if any(_file(inbox, name, version).exists() for name in ("held", "settled")):
        return None
    plan, rows, grant, marker_sha, plan_sha = _checked(inbox, settings, version)
    with collector_lock(inbox.root / "settlement", wait=True):
        fence()
        if plan["profile"] not in _active(inbox):
            return None
        if any(_file(inbox, name, version).exists() for name in ("held", "settled")):
            return None
        with portal.readonly(inbox.path) as db:
            if db.execute("SELECT 1 FROM settlement_round").fetchone():
                return None
        source = _file(inbox, "approved", version)
        require(not request.is_symlink() and not source.is_symlink() and sha(request) == marker_sha
                and sha(source) == plan_sha, "private approval changed during validation")
        with closing(Coordinator(local._configuration(inbox, settings))) as c:
            binding = _binding(inbox, c.review)
            require(all(plan[k] == v for k, v in binding.items()), "writer policy changed during validation")
            auth = inbox.root / "authority"
            if not (auth / "initialized.json").exists():
                save(auth / "initialized.json", {"freeze": plan["freeze"]})
            fence()
            stats = _award(c, plan, rows, grant, fence)
            fence()
            c.publish_reviewed()
            reviewed = c._meta("published_sha256")
            stamp = _credit(c, plan, grant, stats)
            done = _file(inbox, "settled", version, create=True)
            save(done, dict(at=stamp, approval=version, authority=plan["authority"], profile=plan["profile"],
                            source=plan["task"]["source_id"], reviewed=reviewed, grant=grant,
                            evidence_ids=[r["evidence_id"] for r in rows], **stats))
        _finish(request)
    return dict(state="consumed", custodian=1, profile=plan["profile"], reviewed=reviewed,
                net=0 if stats["idempotent"] else stats["new_count"],
                eed="0" if stats["idempotent"] else stats["net_eed"])


def drain(inbox, settings, *, fence):
    """Handle at most one approval between regular writer rounds."""
    request = next_request(inbox)
    if request is None:
        return None
    try:
        return settle(inbox, settings, request, fence=fence)
    except InvalidApproval as exc:
        with collector_lock(inbox.root / "settlement", wait=True):
            fence()
            held = _file(inbox, "held", request.stem, create=True)
            if not held.exists() and not _file(inbox, "settled", request.stem).exists():
                save(held, dict(approval=request.stem, at=time.time(), state="blocked", reason=str(exc)))
                _finish(request)
        return dict(state="idle", held_custodian=request.stem, net=0, eed="0")



def main(argv=None):
    """Operator actions only. No command can open the A writer or fetch a URL."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="private consumer node configuration")
    sub = parser.add_subparsers(dest="action", required=True)
    extract = sub.add_parser("extract-drum", help="locally verify a retained tar and issue a narrow proof")
    graph = sub.add_parser("extract-jisc", help="verify a retained graph gzip and select exact endpoints")
    build = sub.add_parser("compile", help="compile an unapproved proposal")
    for command in (extract, graph, build):
        command.add_argument("--source", type=Path, required=True)
        command.add_argument("--receipt", type=Path, required=True)
        command.add_argument("--selection", type=Path, required=command is not build,
                             help='exact keys JSON, {"keys":[["example.org",1999]]}')
        command.add_argument("--certificate", type=Path, required=command is not build)
        command.add_argument("--out", type=Path, required=True)
    build.add_argument("--profile", choices=sorted(PROFILES), required=True)
    build.add_argument("--reviewer", required=True)
    build.add_argument("--indexes", type=Path, help="PWA index numbers mapped to capture provenance")
    build.add_argument("--locate", type=Path)
    build.add_argument("--availability", type=Path)
    inspect = sub.add_parser("preview")
    authorize = sub.add_parser("approve", help="queue a previewed hash for the existing authority writer")
    for command in (inspect, authorize):
        command.add_argument("--proposal", type=Path, required=True)
    authorize.add_argument("--expected", required=True, help="independently checked approval SHA-256")
    authorize.add_argument("--receipt", type=Path, required=True, help="trusted acquisition record")
    authorize.add_argument("--certificate", type=Path, help="trusted extraction receipt")
    for action in ("disable", "enable"):
        sub.add_parser(action).add_argument("--profile", choices=sorted(PROFILES))
    args = parser.parse_args(argv)

    def read(path, maximum=DEFAULT_LIMITS.line):
        return decode(_read(path, maximum)) if path else None

    if args.action in ("extract-drum", "extract-jisc", "compile"):
        acquisition = read(args.receipt)
        wanted = read(args.selection)["keys"] if args.selection else None
    if args.action in ("extract-drum", "extract-jisc"):
        extractor = extract_jisc if args.action == "extract-jisc" else extract_drum
        proof, cert = extractor(args.source, acquisition, wanted)
        save(args.out, proof)
        save(args.certificate, cert)
        result = dict(state="extracted", proof=cert["proof_sha256"], rows=len(proof["rows"]))
    else:
        if not args.config:
            parser.error("authority operations require --config")
        from types import SimpleNamespace
        from . import cloud
        from .cli import Node

        node = Node(args.config)
        require(node.role == "consumer" and node.values.get("controller"), "authority consumer configuration required")
        # Read the policy without instantiating a writable inbox for preview.
        box = SimpleNamespace(root=node.root, kind=node.kind, limits=node.limits)
        settings = cloud.settings(node.root, node.path(node.values["controller"]["baseline"]), node.kind)
        if args.action == "compile":
            lookup = None
            if args.profile == "pandora" and ("scope" in acquisition or args.locate or args.availability):
                lookup = (read(args.locate or args.source.with_name("locate.json")),
                          _read(args.availability or args.source.with_name("availability.json"), node.limits.compressed))
            extracted = args.profile == "drum" or args.profile in DIRECTORIES or (
                args.profile == "jisc" and args.certificate)
            material = read(args.source, node.limits.compressed) if extracted else args.source
            plan = propose(box, settings, profile=args.profile, original=material, receipt=acquisition,
                           reviewer=args.reviewer, wanted=wanted, lookup=lookup, capture_indexes=read(args.indexes),
                           certificate=read(args.certificate, node.limits.uncompressed))
            save(args.out, plan)
            result = dict(state="proposed", approval=fingerprint(plan), entries=len(plan["entries"]))
        elif args.action == "preview":
            result = preview(box, settings, read(args.proposal, node.limits.uncompressed))
        else:
            controller = cloud.Controller(args.config)
            if args.action == "approve":
                result = approve(controller.inbox, controller.settings, read(args.proposal, node.limits.uncompressed),
                                 expected=args.expected, receipt=read(args.receipt),
                                 certificate=read(args.certificate, node.limits.uncompressed), fence=controller.fence)
            else:
                result = set_enabled(controller.inbox, args.action == "enable", fence=controller.fence,
                                     profile=args.profile)
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except ResearchOnly as exc:
        print(json.dumps(dict(state="research", reason=str(exc))))
