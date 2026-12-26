"""Only called by the existing authority writer, between durable review rounds."""
from __future__ import annotations

import hashlib
import json
import re
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from ..locking import collector_lock
from .. import cdx
from ..core import host, timestamp_year, url_host
from ..source_review import _integrity
from ..source_settlement import Coordinator, _directory
from . import annual_http, annual_queue, local, portal
from .common import database, decode, digest, fingerprint, require, wire


def _rank(capture):
    """Exact public CDX records, distinct from a custodian's summary flag.

    Keep all MIME types and HTTP outcomes. A response from the CDX API
    itself is never a captured response of the historical hostname.
    """
    status = capture["statuscode"]
    if re.fullmatch(r"[1-5][0-9]{2}", status):
        return (0 if status.startswith("2") else 1 if status.startswith("3") else 2)
    if status in ("", "-") and re.fullmatch("[A-Z2-7]{32}", capture["digest"]) and (
            capture["length"].isdecimal() and int(capture["length"]) > 0):
        return 3
    return None


def _witness(db, result):
    # annual_http.replay has validated each field, header and page identity.
    # Scan later rows too. The old HTML preference is not a rejection rule.
    best, value = 100, None
    first = 0 if result.get("pagination") == annual_http.PAGE_MODE else 1
    for key in result["request_ids"][first:]:
        page = db.execute("SELECT body FROM annual_attempt WHERE id=?", (key,)).fetchone()
        body = json.loads(page[0])
        for ordinal, fields in enumerate(body[1:], 1):
            item = dict(zip(cdx.FIELDS, fields, strict=True))
            rank = _rank(item)
            if rank is not None and rank < best:
                best, value = rank, (item, key, ordinal)
                if not best:
                    return value
    return value


def evidence(db, q, target, origin):
    """Bind the complete page sequence, not a selected snippet or the issue date."""
    result = annual_http.replay(db, decode(target["result"]))
    require((result["hostname"], result["year"]) == (target["hostname"], target["year"])
            and result["query_scope_complete"], "different annual target")
    for rid in result["request_ids"]:
        paid = db.execute("""SELECT a.hostname,a.year,a.provider,a.cost,a.reported,a.attempt_id,
                           u.requests,u.url,u.started FROM attempts a JOIN annual_attempt u ON u.id=a.ref
                           WHERE a.ref=?""", (rid,)).fetchone()
        require(paid and paid["provider"] == annual_http.PROVIDER and paid["reported"] is not None
                and paid["hostname"] == target["hostname"] and paid["year"] == target["year"]
                and decode(paid["cost"])["requests"] == paid["requests"]
                and not decode(paid["cost"])["unknown"], "unbound annual HTTP charge")
    cost = dict(bytes=0, requests=0, wall_millis=0)
    for (spent,) in db.execute("""SELECT cost FROM attempts WHERE hostname=? AND year=? AND reported IS NOT NULL""",
                               (target["hostname"], target["year"])):
        row = decode(spent)
        for k in ("requests", "bytes"):
            cost[k] += row[k]
        cost["wall_millis"] += row["elapsed_ms"]
    selected = _witness(db, result)
    if not selected:
        return None, cost
    capture, request, ordinal = selected
    page = db.execute("SELECT * FROM annual_attempt WHERE id=?", (request,)).fetchone()
    raw = page["body"]
    ref = dict(kind="d140-annual-response-v1", attempt=request, bytes=len(raw), sha256=digest(page["sha256"]))
    require(url_host(capture["original"]) == host(target["hostname"]) == target["hostname"]
            and timestamp_year(capture["timestamp"]) == target["year"], "different captured resource")
    locator = dict(kind="exact_host_cdx_response", attempt=request, index_record=capture, row_ordinal=ordinal,
                   query_scope=result["query_scope"], request_ids=result["request_ids"])
    if result.get("pagination") == annual_http.PAGE_MODE:
        locator.update(pagination=annual_http.PAGE_MODE, reported_pages=result["reported_pages"])
    record = dict(validation_status="pending_review", authority=q.authority["id"], hostname=target["hostname"],
                  year=target["year"], provider="ia", original_url=capture["original"],
                  timestamp=capture["timestamp"], source_ref=ref, source_sha256=ref["sha256"],
                  index_record=capture, query_url=page["url"], record_locator=locator,
                  date_semantics="archive_capture_timestamp", query_scope_complete=True,
                  capture_status=capture["statuscode"], capture_mimetype=capture["mimetype"],
                  archive_digest=capture.get("digest"), review_evidence_type="original_archive_record",
                  discovery_origin=origin)

    return record, cost


def award(coordinator, q, network, target, locator):
    require(coordinator.binding == q.authority and coordinator.review.data_kind == q.kind, "wrong annual authority")
    origin = annual_queue.verified_origin(q.root, q.authority, target, locator)
    with portal.readonly(network) as db:
        auth = db.execute("SELECT value FROM identity WHERE name='annual-network-v1'").fetchone()
        require(auth and auth[0] == wire([q.kind, q.authority["id"], annual_http.cdx.ENDPOINT,
                 annual_http.cdx.QUERY_SCOPE, annual_http.POLICY]), "unbound CDX evidence ledger")
        record, costs = evidence(db, q, target, origin)
    if record is None:
        return "manual", None
    if (not coordinator.review.tlds or
            _integrity(record["hostname"], record["year"], coordinator.review)):
        return "manual", None
    # This profile is confined to the authenticated public CDX response
    # chain above. It cannot promote references or unbound third-party flags.
    decision = dict(hostname=record["hostname"], year=record["year"], authority=coordinator.binding["id"],
                    rule_version=coordinator.rule_version, validation_status="verified_web_year",
                    reviewer="d140-exact-archive-v2",
                    reason="Exact HTTP(S) host and target-year capture timestamp in the original public "
                           "archive index, verified response hash, query, page and row locator")
    index = coordinator._baseline()
    index.verify_sources()
    require(not index.contains(target["year"], target["hostname"]), "baseline key in annual adjudication")
    index.verify_sources()
    capture_id = fingerprint({"provider": "ia", "original_url": record["original_url"],
                              "timestamp": record["timestamp"], "archive_digest": record["archive_digest"]})
    scope = "reviewed-capture-index:" + capture_id
    name = fingerprint(dict(scope=scope, job=origin["job"]))
    node = "d140-capture:" + name
    proof = {k: decision[k] for k in ("hostname", "year", "authority", "rule_version", "validation_status",
                                     "reviewer", "reason")}
    proof.update(evidence_id=capture_id, evidence_type="original_archive_record",
                 **{k: record[k] for k in ("original_url", "date_semantics", "source_ref", "source_sha256",
                                           "record_locator", "discovery_origin", "query_url")})
    parent = coordinator.state / "receipts"
    existing = (parent / name).is_dir()
    bound = dict(proof, review_policy_sha256=digest(coordinator.review.policy_sha256))
    directory = _directory(parent, name, [bound], coordinator.binding,
                           coordinator.rule_version, coordinator.model, coordinator._meta("published_sha256"))
    raw = (directory / "reviewed_decisions.jsonl").read_bytes()
    saved = decode(raw)
    # A crash before queue acknowledgement can leave a pre-upgrade receipt.
    # Check its original bytes so neither adding nor removing the binding
    # can silently change the policy of a decision during replay.
    if existing:
        report = decode((directory / "report.json").read_bytes())
        require(report.get("decisions_sha256") == hashlib.sha256(raw).hexdigest(), "changed annual decision")
    require(saved == bound or (existing and saved == proof), "changed annual decision")
    with portal.readonly(q.root / "inbox.sqlite") as db:
        source = decode(db.execute("SELECT entry FROM incoming WHERE batch_id=?", (locator["batch"],))
                        .fetchone()[0])["task"]
    with coordinator.f.db:
        coordinator.f.policy.register(node, kind="artifact", family=source["origin_family"],
                                       url=source["source_url"], operator="source-capture-index-review-v1",
                                       state="reviewed", context="D140 exact host-year verification")
    pointer = Path(coordinator.assets["reviewed_pointer"])
    with collector_lock(pointer, wait=True):
        current = decode(pointer.read_bytes())
        require(current["sha256"] == coordinator._meta("published_sha256")
                and current["authority"] == q.authority["id"], "annual publication diverged")
        receipt = coordinator.f.policy.import_settlement(
            directory, coordinator.model, node_id=node, scope_id=scope, complete=True, cost=costs, learn_zero=False,
            metric_context={"job": origin["job"], "source_id": source["source_id"]})
    return "settled", dict(batch=locator["batch"], review=locator["version"], evidence_id=capture_id,
                           settlement_id=receipt["batch_id"], receipt=name, new_count=receipt["new_count"],
                           net_eed=str(receipt["net_eed"]), idempotent=receipt["idempotent"])


def settle(inbox, settings, q, network, *, limit):
    """Resume the same award after a crash, including a crash after A committed."""
    with database(q.path) as db:
        targets = [dict(r) for r in db.execute(
            "SELECT * FROM targets WHERE state='witness' ORDER BY id LIMIT ?", (limit,))]
    if not targets:
        return None
    receipts = []
    with collector_lock(inbox.root / "settlement"):
        with portal.readonly(inbox.path) as box:
            if box.execute("SELECT 1 FROM settlement_round").fetchone():
                return None
        with closing(Coordinator(local._configuration(inbox, settings))) as coordinator:
            outcomes = []
            for row in targets:
                locator = q.current(row)
                if not locator:
                    state, receipt = "superseded", None
                else:
                    state, receipt = award(coordinator, q, network, row, locator)
                outcomes.append((row["id"], state, receipt))
            coordinator.publish_reviewed()
            published = coordinator._meta("published_sha256")
            with database(q.path, write=True) as db:
                for target, state, receipt in outcomes:
                    if receipt:
                        db.execute("INSERT INTO resolutions VALUES(?,?,?,?)",
                                   (target, q.clock(), published, wire(receipt)))
                        if not receipt["idempotent"]:
                            receipts.append(receipt)
                    require(db.execute("UPDATE targets SET state=? WHERE id=? AND state='witness'",
                                       (state, target)).rowcount, "annual single-writer conflict")
    return dict(state="consumed", annual=len(targets), reviewed=published,
                net=sum(r["new_count"] for r in receipts),
                eed=str(sum((Decimal(r["net_eed"]) for r in receipts), Decimal(0))))
