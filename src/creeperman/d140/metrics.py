"""Explicit, offline inspection. The scheduling loop never scans historical tables."""
from __future__ import annotations

import hashlib
import math
import shutil
import sqlite3
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from ..runtime_resources import available_memory, process_resident_bytes
from .common import decode, require, save, sync, wire


def _counts(db, query):
    return dict(db.execute(query))


def _latencies(db, method):
    count = db.execute("SELECT count(*) FROM operations WHERE method=?", (method,)).fetchone()[0]
    def percentile(p):
        if count:
            return db.execute("""SELECT elapsed_ms FROM operations WHERE method=?
                ORDER BY elapsed_ms LIMIT 1 OFFSET ?""", (method, math.ceil(count*p)-1)).fetchone()[0]
    return {"operations": count, "p50_ms": percentile(.50), "p95_ms": percentile(.95),
            "p99_ms": percentile(.99)}


def _ready_latencies(db):
    result = dict(db.execute("""SELECT count(*) attempts,
        count(*) FILTER(WHERE ready_at IS NULL OR started_at IS NULL) missing,
        count(*) FILTER(WHERE ready_at IS NOT NULL AND
            (started_at<ready_at OR started_at>reported)) clock_anomalies
        FROM attempts""").fetchone())
    count = db.execute("""SELECT count(*) FROM attempts
        WHERE ready_at IS NOT NULL AND started_at>=ready_at AND (reported IS NULL OR started_at<=reported)""").fetchone()[0]
    def percentile(p):
        if count:
            return db.execute("""SELECT (started_at-ready_at)*1000 latency FROM attempts
                WHERE ready_at IS NOT NULL AND started_at>=ready_at AND (reported IS NULL OR started_at<=reported)
                ORDER BY latency LIMIT 1 OFFSET ?""", (math.ceil(count*p)-1,)).fetchone()[0]
    return {**result, "samples": count, "p50_ms": percentile(.50),
            "p95_ms": percentile(.95), "p99_ms": percentile(.99)}


def discovery_costs(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='discovery_attempts'").fetchone():
        return {}
    return {r["lane"]: {k: v for k, v in dict(r).items() if k != "lane"} for r in db.execute("""
        SELECT lane,count(*) attempts,count(*) FILTER(WHERE reported IS NULL OR json_extract(cost,'$.unknown'))
            uncertain_attempts,coalesce(sum(json_extract(cost,'$.requests')),0) known_requests,
            coalesce(sum(json_extract(cost,'$.bytes')),0) known_bytes,
            coalesce(sum(json_extract(cost,'$.elapsed_ms')),0) elapsed_ms,
            count(*) FILTER(WHERE json_extract(cost,'$.retry_after_s')>0) backoffs
        FROM discovery_attempts GROUP BY lane""")}


def lineage(task):
    result = {"format": task["format"]}
    if "edition" in task:
        result["edition"] = {k: task["edition"][k] for k in (
            "producer", "series", "id", "year", "query_sha256", "doc_index", "query_receipt", "query_attempt")
            if k in task["edition"]}
    if "lineage" in task:
        result["discovery"] = {"candidate_id": task["provenance"]["candidate_id"],
                               "parent": task["lineage"]["parent"],
                               "witnesses_sha256": task["lineage"]["witnesses_sha256"]}
    return result


def _frontier(db):
    pending = db.execute("SELECT min(reported) FROM batches WHERE state='PENDING' AND lost IS NULL").fetchone()[0]
    attempts = db.execute("""SELECT count(*) attempts,coalesce(sum(requests),0) known_requests,
        coalesce(sum(bytes),0) known_bytes,count(*) FILTER(WHERE unknown OR reported IS NULL) uncertain_attempts,
        coalesce(sum(late),0) late_reports,coalesce(sum(cursor-start),0) physical_lines_reported,
        coalesce(sum(json_extract(details,'$.lines_read')),0) physical_lines_read,
        coalesce(sum(json_extract(details,'$.input_verified_bytes')),0) verified_input_bytes,
        count(*) FILTER(WHERE retry_after>0) backoffs FROM attempts""").fetchone()
    acquisition = dict(attempts)
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='document_receipts'").fetchone():
        n = db.execute("SELECT count(*) FROM document_receipts").fetchone()[0]
        acquisition["physical_lines_reported"] -= n
        acquisition["native_objects_reported"] = n
    batches = db.execute("""SELECT count(*) batches,sum(json_extract(manifest,'$.compressed_bytes')) bytes,
        sum(json_extract(manifest,'$.record_count')) records,count(lost) lost FROM batches""").fetchone()
    return {"tasks": _counts(db, "SELECT state,count(*) FROM tasks GROUP BY state"),
            "reasons": _counts(db, "SELECT reason,count(*) FROM tasks WHERE reason IS NOT NULL GROUP BY reason"),
            "delivery": _counts(db, "SELECT state,count(*) FROM batches GROUP BY state"),
            "oldest_pending_s": time.time()-pending if pending is not None else None,
            "acquisition": acquisition, "discovery": discovery_costs(db),
            "transfer": dict(batches),
            "feedback": [dict(r) for r in db.execute("SELECT * FROM provider_feedback ORDER BY provider")]
                if db.execute("SELECT 1 FROM sqlite_schema WHERE name='provider_feedback'").fetchone() else [],
            "providers": [dict(r) for r in db.execute("""SELECT provider,window,requests,bytes,busy_until,
                next_epoch,interval FROM providers""")],
            "handler_before_commit": {m: _latencies(db, m) for m in ("claim_batch", "report_batch", "ack_batch")},
            "ready_to_start": _ready_latencies(db),
            "conflicts": db.execute("SELECT count(*) FROM conflicts").fetchone()[0]}


def _local(db, root):
    totals = db.execute("""SELECT sum(bytes) compressed_bytes, sum(transfer_bytes) downloaded_bytes,
        sum(attempts) pull_attempts, count(last_error) failures FROM incoming""").fetchone()
    pending = db.execute("SELECT min(processed) FROM reviews WHERE backup IS NULL").fetchone()[0]
    result = {"inbox": _counts(db, "SELECT state,count(*) FROM incoming GROUP BY state"),
              "checkpoint": dict(db.execute("""SELECT version,request IS NOT NULL AS unfinished
                  FROM cold_checkpoint""").fetchone()),
              "interrupted_round": bool(db.execute("SELECT 1 FROM settlement_round").fetchone()),
              "oldest_queued": db.execute("SELECT min(received) FROM incoming WHERE state='ACKED'").fetchone()[0],
              "transfer": dict(totals), "backup_pending_since": pending,
              "backup_lag_s": None if pending is None else time.time()-pending}
    pointer = root / "authority" / "current-reviewed.json"
    if pointer.exists():
        body = decode(pointer.read_bytes())
        result["authority"] = {key: body.get(key) for key in ("authority", "revision", "host_years", "sha256")}
    return result


def periodical_stock(root, kind, consumer, limits, output):
    from ..core import sha
    from .gate import stock
    uri = (root / "frontier.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        require(db.execute("SELECT 1 FROM identity WHERE name='frontier-v1' AND value=?",
                           (wire([kind, consumer]),)).fetchone(), "wrong Frontier stock identity")
        at = int(time.time())
        counts = stock(db, limits)
    save(output, counts)
    return {"data_kind": kind, "at": at, "series": len(counts), "tasks": sum(counts.values()), "sha256": sha(output)}


def discovery_status(root, kind, cfg):
    """No owner construction, network, state creation or export of source identifiers."""
    from . import catalog, gate
    lanes = {}
    for lane in gate.LANES:
        folder = "periodical" if lane == "periodical" else "catalog"
        if folder not in cfg:
            continue
        path = root / folder / "discovery.sqlite"
        journal = root / "journals" / lane
        lanes[lane] = summary = {"initialized": path.is_file(), "unreconciled": (journal / "request.json").is_file(),
                                 "has_release": (journal / "last-feed.json").is_file()}
        if not summary["initialized"]:
            continue
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            if lane == "periodical":
                require(db.execute("""SELECT 1 FROM identity WHERE name='d140.d112.v1'
                                    AND json_extract(value,'$[0]')=?""", (kind,)).fetchone(), "wrong D112 identity")
                summary["searches"] = _counts(db, "SELECT state,count(*) FROM searches GROUP BY state")
                summary["remaining"] = db.execute(
                    "SELECT coalesce(sum(total-sent),0) FROM searches WHERE total>sent").fetchone()[0]
                summary["legacy"] = _counts(db, "SELECT disposition,count(*) FROM legacy_items GROUP BY disposition")
                summary["catalogue"] = _counts(db, "SELECT projection,count(*) FROM catalogue GROUP BY projection")
            else:
                catalog._kind(db, kind)
                table = "tasks" if lane == "catalog" else "page_tasks"
                if db.execute("SELECT 1 FROM sqlite_schema WHERE name=?", (table,)).fetchone():
                    summary["tasks"] = _counts(db, f"SELECT state,count(*) FROM {table} GROUP BY state")
                summary["pending_publication"] = (root / folder / "pending.json").is_file()
    return {"role": "discovery", "data_kind": kind, "lanes": lanes}


def _slot_status(root, expected):
    from .outbox import occupancy

    uri = (root / "outbox.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("BEGIN")
        row = db.execute("SELECT value FROM identity WHERE name='outbox-v1'").fetchone()
        require(row and (expected is None or row[0] == expected), "state identity mismatch: outbox-v1")
        quarantine = root / "quarantine"
        size = sum(p.stat().st_size for p in quarantine.iterdir() if p.is_file())
        used, reserved = occupancy(db, size)
        return row[0], {"files": _counts(db, "SELECT state,count(*) FROM files GROUP BY state"),
                        "phase": db.execute("SELECT phase FROM journal").fetchone()[0],
                        "anomalies": _counts(db, "SELECT reason,count(*) FROM anomalies GROUP BY reason"),
                        "used": used, "reserved": reserved}


def _worker_status(root, config):
    """Keep primary-slot fields stable. Include draining slots, never sum disk free."""
    from .outbox import capacity_report, slot_roots

    expected = wire([config["node_id"], config["data_kind"]]) if config else None
    identity, primary = _slot_status(root, expected)
    slots = {"0": dict(primary)}
    files, anomalies = Counter(primary["files"]), Counter(primary["anomalies"])
    complete = True
    for number, path in sorted(slot_roots(root).items()):
        if not number:
            continue
        try:
            _, sample = _slot_status(path, identity)
        except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, IndexError) as exc:
            complete = False
            slots[str(number)] = {"unavailable": type(exc).__name__}
            continue
        slots[str(number)] = sample
        files.update(sample["files"])
        anomalies.update(sample["anomalies"])
    totals = {key: sum(row[key] for row in slots.values()) if complete else None for key in ("used", "reserved")}
    primary["pool"] = {"slots": slots, "complete": complete, **totals,
                       "files": dict(files) if complete else None, "anomalies": dict(anomalies) if complete else None}
    if config:
        from .worker import effective_capabilities
        configured = set(config.get("capabilities", ["cdxj"]))
        available = effective_capabilities(configured)
        primary["adapters"] = {"implicit_cdxj": "capabilities" not in config,
                               "available": sorted(available), "unavailable": sorted(configured - available)}
        primary.update(capacity_report(root, primary["used"], primary["reserved"], **config["outbox"]))
    return primary


def status(role, root, *, workers=None, worker_config=None, frontier_config=None):
    root = Path(root)
    if role == "worker":
        result = _worker_status(root, worker_config)
    else:
        result = _status(role, root, workers, frontier_config or {})
    return {**result, "at": time.time(), "disk_free_bytes": shutil.disk_usage(root).free,
            "available_memory": available_memory(), "inspector_rss_bytes": process_resident_bytes()}


def _status(role, root, workers, config):
    db_name = {"frontier": "frontier.sqlite", "consumer": "inbox.sqlite"}[role]
    uri = (root / db_name).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        if role == "frontier":
            from . import dispatch, registry, routing, supply
            result = _frontier(db)
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
            if {"legacy_spans", "choices", "missing_inputs", "supply_files", "extensions"} <= tables:
                result["acquisition"].update(db.execute("""SELECT
                    (SELECT count(*) FROM held_inputs WHERE until>?) held_inputs,
                    (SELECT count(*) FROM reused_inputs) reused_inputs,
                    (SELECT coalesce(sum(renewals),0) FROM extensions) renewals""", (time.time(),)).fetchone())
                result["migration"] = _counts(db, "SELECT disposition,count(*) FROM legacy_spans GROUP BY disposition")
                result["supply"] = supply.summary(db)
                result["strategy"] = routing.status(db)
                now = time.time()
                workers = config.get("workers", workers)
                if "deployments" in tables and config.get("elastic"):
                    # Use the claim-time release and expiry checks without
                    # constructing a Frontier or running a schema migration.
                    view = SimpleNamespace(workers=workers or {}, elastic=config["elastic"])
                    workers = registry.roster(view, db, now)
                if workers:
                    ttl = (config.get("discovery") or {}).get("online_s", 600)
                    result["queue_by_worker"] = dispatch.inspect(db, now, workers, online_s=ttl)
            else:
                result["upgrade_pending"] = True
        else:
            result = _local(db, root)
    return result


def funnel(inbox, output):
    """One line per immutable review version, including earlier interpretations."""
    from ..core import canonical
    with (closing(sqlite3.connect(inbox.path.resolve().as_uri() + "?mode=ro", uri=True)) as db,
          Path(output).open("xb") as stream):
        count = 0
        for entry, result, received, processed in db.execute(
                """SELECT i.entry,r.result,i.received,r.processed FROM incoming i JOIN reviews r USING(batch_id)
                   ORDER BY r.processed,r.batch_id,r.version"""):
            value = decode(entry)
            manifest, task = value["manifest"], value["task"]
            details = decode(result)
            content = {}
            if "binding" in manifest:
                content = {"input": manifest["binding"]["input"], "record_start": manifest["record_start"],
                           "inspection": manifest["binding"]["inspection"]}
            stream.write(canonical({**details, **lineage(task), **content, "data_kind": inbox.kind, "origin_family": task["origin_family"],
                "source_id": task["source_id"], "parser_version": task["parser_version"],
                "outside_baseline": details["dated_keys"] - details["baseline_keys"],
                **{k: manifest[k] for k in ("node_id", "task_id", "attempt_id", "coverage", "record_count",
                                            "compressed_bytes", "uncompressed_bytes")},
                "late": value["late"], "received": received, "processed": processed}))
            count += 1
    return {"reviews": count, "data_kind": inbox.kind}


def attempts(frontier, output):
    """Bounded-memory export including failed/late attempts and real provider costs."""
    from ..core import canonical
    count, checksum = 0, hashlib.sha256()
    receipt = Path(str(output) + ".receipt.json")
    require(not receipt.exists(), "attempt export receipt already exists")
    with closing(sqlite3.connect(frontier.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        states = _counts(db, "SELECT state,count(*) FROM tasks GROUP BY state")
        operations = _counts(db, "SELECT method,count(*) FROM operations GROUP BY method")
        metadata = discovery_costs(db)
        captured = time.time()
        with Path(output).open("xb") as stream:
            for row in db.execute("""SELECT a.*,t.description,t.state task_state,r.source_attempt reused_from,
                    coalesce(e.renewals,0) renewals,coalesce(e.until,a.expires) lease_until
                    FROM attempts a JOIN tasks t USING(task_id)
                    LEFT JOIN extensions e ON a.attempt_id=e.attempt_id
                    LEFT JOIN reused_inputs r ON a.attempt_id=r.attempt_id ORDER BY a.issued,a.attempt_id"""):
                task = decode(row["description"])
                summary = {k: row[k] for k in ("task_id", "task_state", "attempt_id", "grant_id", "node_id", "start",
                           "stop", "issued", "expires", "reported", "cursor", "late", "outcome", "reason",
                           "bytes_max", "requests_max", "output_max", "elapsed_ms", "window", "reused_from",
                           "renewals", "lease_until", "ready_at", "started_at")}
                summary.update({k: task[k] for k in ("source_id", "origin_family", "object_identity",
                               "scope", "parser_version", "contract", "transport", "provider", "data_kind")})
                summary.update(lineage(task))
                if "acquisition" in task:
                    receipt_row = db.execute("SELECT binding FROM document_receipts WHERE attempt_id=?",
                                             (row["attempt_id"],)).fetchone()
                    if receipt_row:
                        binding = decode(receipt_row[0])
                        summary.update(input=binding["input"], inspection=binding["inspection"],
                                       parser_result=binding["result"])
                summary["cost"] = decode(row["details"]) if row["details"] else None
                summary["batches"] = [dict(b) for b in db.execute("""SELECT batch_id,state,reported,received,
                    cleaned,lost,loss_reason,json_extract(manifest,'$.compressed_bytes') compressed_bytes,
                    json_extract(manifest,'$.record_count') record_count FROM batches
                    WHERE attempt_id=? ORDER BY ordinal""", (row["attempt_id"],))]
                line = canonical(summary)
                stream.write(line)
                checksum.update(line)
                count += 1
            sync(stream)
            size = stream.tell()
    result = {"schema": "d140.attempts.v1", "data_kind": frontier.kind, "consumer_id": frontier.consumer,
              "captured": captured, "discovery": metadata, "attempts": count, "tasks": states, "unique_operations": operations,
              "bytes": size, "sha256": checksum.hexdigest()}
    save(receipt, result)
    return result
