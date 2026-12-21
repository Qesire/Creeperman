"""Offline reconciliation of one isolated Frontier export with its local ledger."""
from __future__ import annotations

import hashlib
import sqlite3
from collections import Counter
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from ..core import jsonl, sha
from ..local_transfer import current_snapshot
from ..locking import collector_lock
from . import attribution, metrics
from .common import MIB, decode, digest, fingerprint, integer, require, save
from .history import _measure
from .local import checkpoint_assets


def _attempts(db, inbox, path, groups):
    receipt = decode(Path(str(path) + ".receipt.json").read_bytes())
    require(receipt["schema"] == "d140.attempts.v1" and receipt["data_kind"] == inbox.kind
            and receipt["consumer_id"] == inbox.consumer, "wrong Frontier export")
    db.executescript("""
        CREATE TABLE attempts(id TEXT PRIMARY KEY, family TEXT, witness TEXT);
        CREATE TABLE packets(id TEXT PRIMARY KEY,task TEXT,attempt TEXT,node TEXT,size INTEGER,
            records INTEGER,state TEXT,lost INTEGER,matched INTEGER DEFAULT 0);
    """)
    counts = Counter(attempts=0, known_requests=0, known_bytes=0, input_verified_bytes=0,
                     uncertain_attempts=0, physical_lines_read=0, late_attempts=0,
                     renewals=0, reused_inputs=0)
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for line in stream:
            checksum.update(line)
            row = decode(line)
            require(row["data_kind"] == inbox.kind, "attempt data kind mismatch")
            attribution.attempt(groups, row)
            db.execute("INSERT INTO attempts VALUES(?,?,?)",
                       (row["attempt_id"], attribution.origin(row), attribution.witness(row)))
            counts["attempts"] += 1
            counts["renewals"] += integer(row.get("renewals", 0))
            counts["reused_inputs"] += int(bool(row.get("reused_from")))
            cost = row["cost"]
            if cost is None or cost["unknown"]:
                counts["uncertain_attempts"] += 1
            if cost is not None:
                counts["known_requests"] += integer(cost["requests"])
                counts["known_bytes"] += integer(cost["bytes"])
                counts["physical_lines_read"] += integer(cost.get("lines_read", 0))
                counts["input_verified_bytes"] += integer(cost.get("input_verified_bytes", 0))
            counts["late_attempts"] += int(bool(row["late"]))
            for batch in row["batches"]:
                db.execute("INSERT INTO packets VALUES(?,?,?,?,?,?,?,?,0)",
                           (digest(batch["batch_id"]), digest(row["task_id"]), row["attempt_id"], row["node_id"],
                            batch["compressed_bytes"], batch["record_count"], batch["state"], batch["lost"] is not None))
        require(checksum.hexdigest() == receipt["sha256"] and stream.tell() == receipt["bytes"]
                and counts["attempts"] == receipt["attempts"], "attempt export digest or count mismatch")
    return receipt, dict(counts)


def _funnel(db, root, groups):
    """Deduplicate physical observations and adjudicated keys separately on disk."""
    db.executescript("""
        CREATE TABLE observations(id BLOB PRIMARY KEY,host TEXT,year INTEGER) WITHOUT ROWID;
        CREATE TABLE qualified(host TEXT,year INTEGER,family TEXT, PRIMARY KEY(host,year,family)) WITHOUT ROWID;
        CREATE TABLE candidates(host TEXT,year INTEGER,baseline INTEGER,qualified INTEGER,
            PRIMARY KEY(host,year)) WITHOUT ROWID;
    """)
    totals = Counter(processed_batches=0, observations=0, rejected=0, undated=0, gaps=0,
                     compressed_bytes=0, record_count=0)
    reasons = Counter()
    for bid, entry, raw in db.execute("""SELECT batch_id,entry,result FROM pc.incoming
                                         WHERE state='PROCESSED' ORDER BY batch_id"""):
        delivery = decode(entry)
        manifest = delivery["manifest"]
        lineage = metrics.lineage(delivery["task"])
        family = attribution.origin(lineage)
        updated = db.execute("""UPDATE packets SET matched=1 WHERE id=? AND task=? AND attempt=? AND node=?
            AND size=? AND records=? AND state IN ('RECEIVED','CLEANED')
            AND EXISTS(SELECT 1 FROM attempts WHERE id=packets.attempt AND witness=?)""",
            (bid, manifest["task_id"], manifest["attempt_id"], manifest["node_id"],
             manifest["compressed_bytes"], manifest["record_count"], attribution.witness(lineage)))
        require(updated.rowcount == 1, "missing or mismatched delivery in Frontier export")
        result = decode(raw)
        version = digest(result["review_version"])
        require(db.execute("SELECT 1 FROM pc.reviews WHERE batch_id=? AND version=? AND result=?",
                           (bid, version, raw)).fetchone(), "missing current review receipt")
        totals["processed_batches"] += 1
        for key in ("compressed_bytes", "record_count"):
            totals[key] += integer(manifest[key])
        for key in ("observations", "rejected", "undated", "gaps"):
            totals[key] += integer(result[key])
            groups[family][key] += result[key]
        groups[family]["pending_keys"] += integer(result["pending_keys"])
        if "binding" in manifest:
            totals["native_objects"] += int(manifest["next_cursor"] == 2)
            totals["source_links"] += integer(result["source_links"])
        if "transport" in result:
            from .transport_receipt import validate
            receipt = db.execute("SELECT receipt FROM pc.incoming WHERE batch_id=?", (bid,)).fetchone()[0]
            validate(delivery, decode(receipt), result)
            continue
        directory = root / "reviews" / digest(bid) / version
        for _, row in jsonl(directory / "parser.jsonl"):
            if row["record_type"] == "observation":
                r = row["record"]
                identity = (fingerprint([delivery["task"]["source_id"], manifest["binding"]["input"]["sha256"],
                                         row["record_line"], r]) if "binding" in manifest
                            else digest(r["source_record_id"]))
                year = None if r.get("year_evidence_for_target") is False else r.get("observed_year")
                db.execute("INSERT OR IGNORE INTO observations VALUES(?,?,?)",
                           (bytes.fromhex(identity), r["hostname"], year))
        for _, row in jsonl(directory / "review.jsonl"):
            if row["record_type"] == "evidence_gap":
                if row["qualification"].get("resolution") != "covered_by_independent_witness":
                    reasons[row["pending_reason"] or "unresolved"] += 1
            elif row["record_type"] == "host_year":
                if row["decision"] and row["membership"]["baseline"] is False:
                    db.execute("INSERT OR IGNORE INTO qualified VALUES(?,?,?)", (row["hostname"], row["year"], family))
                db.execute("""INSERT INTO candidates VALUES(?,?,?,?)
                    ON CONFLICT(host,year) DO UPDATE SET qualified=max(qualified,excluded.qualified)""",
                    (row["hostname"], row["year"], row["membership"]["baseline"], bool(row["decision"])))
    require(sum(reasons.values()) == totals["gaps"], "gap counts differ from review sidecars")
    unique, hosts, undated = db.execute("""SELECT count(*),count(DISTINCT host),
        count(*) FILTER(WHERE year IS NULL) FROM observations""").fetchone()
    dated, baseline, qualified, outside = db.execute("""SELECT count(*),count(*) FILTER(WHERE baseline),
        count(*) FILTER(WHERE qualified),count(*) FILTER(WHERE qualified AND NOT baseline) FROM candidates""").fetchone()
    return {**totals, "unique_observations": unique, "unique_hosts": hosts, "unique_undated": undated,
            "dated_keys": dated, "baseline_keys": baseline, "outside_baseline": dated - baseline,
            "qualified_keys": qualified, "qualified_outside_baseline": outside, "gap_reasons": dict(reasons)}


def _authority(db, root):
    authority = root / "authority"
    frozen = decode((authority / "frozen.json").read_bytes())
    pointer = authority / "current-reviewed.json"
    snapshot, ledger = current_snapshot({"audit": authority / "audit.json", "model": authority / "model.json",
                                         "reviewed_pointer": pointer})
    require(snapshot["authority"] == frozen["authority"]["id"]
            and decode((authority / "initialized.json").read_bytes()) == {"freeze": sha(authority / "frozen.json")},
            "wrong trial authority")
    # The current A, not the sum of historical review events, defines the award.
    db.execute("""CREATE TABLE awards AS SELECT batch_id,json_extract(result,'$.settlement_id') AS id
        FROM pc.reviews WHERE json_extract(result,'$.settlement_id') IS NOT NULL""")
    db.execute("CREATE UNIQUE INDEX by_settlement ON awards(id)")
    require(not db.execute("""SELECT 1 FROM ledger.discovery_seen s LEFT JOIN awards a ON a.id=s.first_batch
                              WHERE s.prior=0 AND a.id IS NULL LIMIT 1""").fetchone(),
            "non-prior award has no local settlement receipt")
    counts, values = [0, 0], [Decimal(0), Decimal(0)]
    for prior, weight, n in db.execute("SELECT prior,weight,count(*) FROM ledger.discovery_seen GROUP BY prior,weight"):
        counts[prior] += n
        values[prior] += Decimal(weight) * n
    actual = _measure(ledger, frozen["authority"], frozen["rule_version"], authority / "model.json",
                      database=authority / "ledger.sqlite", kind=frozen["data_kind"])
    publication = decode(pointer.read_bytes())
    require(sum(counts) == publication["host_years"] == actual["host_years"]
            and Decimal(actual["eed"]) == sum(values) and counts[1] == frozen["host_years"]
            and values[1] == Decimal(frozen["eed"]), "prior or published ledger changed during trial")
    return {**snapshot, "prior_sha256": frozen["sha256"], "revision": publication["revision"],
            "prior_keys": counts[1], "prior_eed": str(values[1]),
            "net_keys": counts[0], "net_eed": str(values[0]), "cumulative_keys": sum(counts),
            "cumulative_eed": str(sum(values))}


def report(inbox, export, output, *, elapsed_seconds=None, online_seconds=None):
    """Reconcile a full isolated run. No remote calls or production credit."""
    if elapsed_seconds is not None:
        integer(elapsed_seconds, 1)
    if online_seconds is not None:
        require(elapsed_seconds is not None, "online time requires elapsed time")
        integer(online_seconds, 1, elapsed_seconds)
    root = inbox.root
    with (collector_lock(root / "settlement"), collector_lock(root / "pull"),
          closing(sqlite3.connect("", uri=True)) as db):
        db.execute("ATTACH DATABASE ? AS pc", (inbox.path.resolve().as_uri() + "?mode=ro",))
        ledger = root / "authority" / "ledger.sqlite"
        db.execute("ATTACH DATABASE ? AS ledger", (ledger.resolve().as_uri() + "?mode=ro",))
        require(not db.execute("SELECT 1 FROM pc.settlement_round").fetchone(), "finish the interrupted round")
        groups = attribution.initialize()
        receipt, costs = _attempts(db, inbox, Path(export), groups)
        for _ in checkpoint_assets(root, inbox.kind):
            pass
        funnel = _funnel(db, root, groups)
        authority = _authority(db, root)
        overlap = attribution.summarize(db, groups, receipt.get("discovery", {}), authority)
        require(overlap["qualified_outside_baseline"] == funnel["qualified_outside_baseline"],
                "source union differs from reviewed funnel")
        delivery = dict(db.execute("SELECT state,count(*) FROM packets GROUP BY state"))
        unfinished = db.execute("SELECT count(*) FROM packets WHERE NOT matched AND NOT lost").fetchone()[0]
        lost = db.execute("SELECT count(*) FROM packets WHERE lost").fetchone()[0]
        pending = db.execute("SELECT count(*) FROM pc.incoming WHERE state!='PROCESSED'").fetchone()[0]
        versions = [r[0] for r in db.execute("SELECT DISTINCT version FROM pc.reviews ORDER BY version")]
        head, outstanding = db.execute("SELECT version,request FROM pc.cold_checkpoint").fetchone()
        dirty = db.execute("SELECT 1 FROM pc.reviews WHERE backup IS NULL LIMIT 1").fetchone()
    # Keep unknown or incomplete denominators null. Times are measured by the
    # operator over this run, never inferred by subtracting two machine clocks.
    reasons = []
    if unfinished or pending or lost:
        reasons.append("unreconciled_delivery")
    if inbox.vault and (outstanding or dirty or not head):
        reasons.append("pending_checkpoint")
    discovery = receipt.get("discovery", {})
    if costs["uncertain_attempts"] or any(lane["uncertain_attempts"] for lane in discovery.values()):
        reasons.append("uncertain_cost")
    requests = costs["known_requests"] + sum(lane["known_requests"] for lane in discovery.values())
    network = costs["known_bytes"] + sum(lane["known_bytes"] for lane in discovery.values())
    active = sum(g["acquisition_ms"] + g["review_ms"] + g["discovery_ms"] for g in groups.values())
    if not costs["attempts"] or any(receipt["tasks"].get(s) for s in ("LEASED", "READY", "DEFERRED")):
        reasons.append("open_or_empty_workload")
    value = Decimal(authority["net_eed"])

    def rate(scale, denominator):
        if not reasons and denominator:
            return str(value * scale / denominator)

    result = {"schema": "d140.trial.v1", "data_kind": inbox.kind,
              "production_contribution": "0" if inbox.kind == "synthetic_fixture" else None,
              "export": receipt, "authority": authority, "review_versions": versions, "checkpoint": head,
              "acquisition": costs, "discovery": discovery, "delivery": delivery, "unprocessed_batches": unfinished,
              "inbox_outstanding": pending, "lost_batches": lost, "funnel": funnel,
              "elapsed_seconds": elapsed_seconds, "online_seconds": online_seconds, "active_ms": active,
              "by_source": attribution.rates(groups, reasons), "source_union": overlap,
              "rates_withheld": reasons,
              "trial_eed_per": {"day": rate(86400, elapsed_seconds), "online_hour": rate(3600, online_seconds),
                                "request": rate(1, requests), "active_second": rate(1000, active),
                                "response_gib": rate(1024*MIB, network),
                                "verified_input_gib": rate(1024*MIB, costs["input_verified_bytes"])}}
    save(Path(output), result)
    return result
