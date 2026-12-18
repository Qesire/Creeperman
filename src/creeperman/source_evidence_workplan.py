"""Plan retained evidence work on a local snapshot, without querying sources.

Use the existing review and capture routing contracts. The derived SQLite index
is temporary and local; outputs are review conditions and capture hypotheses,
not another dispatch queue, qualified hostname-years or net EED. No original is
opened. Current B/A and provider eligibility remain the capture lane's job.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from .core import YEARS, canonical, weights
from .source_capture_evidence import _query_reference, _retained_csv_link, _suggest
from .source_evidence_routing import EvidenceRoutes
from .source_review import identity
from .source_review_status import queue_items, worker_items


SCHEMA = "source-evidence-workplan-v1"
DDL = """
CREATE TABLE versions(job TEXT PRIMARY KEY, identity TEXT NOT NULL);
CREATE TABLE hypotheses(year INTEGER,hostname TEXT,PRIMARY KEY(year,hostname)) WITHOUT ROWID;
CREATE TABLE origins(year INTEGER,hostname TEXT,job TEXT,line INTEGER,body TEXT,
 PRIMARY KEY(year,hostname,job,line)) WITHOUT ROWID;
CREATE TABLE actions(id TEXT PRIMARY KEY,job TEXT,worker TEXT,action TEXT,body TEXT,n INTEGER);
CREATE TABLE action_origins(id TEXT,job TEXT,line INTEGER,body TEXT,
 PRIMARY KEY(id,job,line)) WITHOUT ROWID;
CREATE TABLE sources(job TEXT PRIMARY KEY,body TEXT);
"""


def _sha(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _version(item):
    return {"job": item["job"], "parser_result": item.get("parser", {}).get("result"),
            "review_result": item.get("review", {}).get("result"),
            "review_policy_sha256": item.get("review", {}).get("policy_sha256")}


def _reference(item, row, version):
    return {**version, "parser_record_line": row["record_line"],
            "record_locator": row["record"].get("record_locator") or row["record"].get("locator") or row.get("record_locator"),
            "source_url": item["task"].get("source_url")}


def _condition(db, item, row, gap, version, action):
    detail = gap["qualification"]
    condition = {"job": item["job"], "action": action, "reason": gap["pending_reason"],
                 "missing_facts": sorted(detail.get("missing_facts", [])),
                 "conflicts": sorted(detail.get("conflicts", [])),
                 "review_policy_sha256": version["review_policy_sha256"],
                 "source_input": item["parser"]["input"],
                 "source_url": item["task"].get("source_url")}
    key = _sha(condition)
    entrance = ("node source_review rule configuration; source_directory_rules for supported directory editions"
                if action in ("review_source_contract", "review_directory_entry_scope") else
                "creeperman.source_review_status --inspect-parser" if action == "restore_bound_source_record" else
                "node review assets, followed by creeperman.source_worker --rereview-only")
    body = {"record_type": "source_condition", "id": key, **condition,
            "worker": item.get("worker"), "status": "requires_evidence_or_asset_change",
            "entrance": entrance,
            "then": "rereview retained parser under the approved rule/assets on its owner; retain original receipts"}
    db.execute("""INSERT INTO actions VALUES(?,?,?,?,?,1)
        ON CONFLICT(id) DO UPDATE SET n=n+1""", (
        key, item["job"], item.get("worker"), action, canonical(body).decode()))
    db.execute("INSERT INTO action_origins VALUES(?,?,?,?)", (
        key, item["job"], row["record_line"], canonical(_reference(item, row, version)).decode()))


def _scan_source(db, routes, item, tlds):
    job, task, parser, review = (item[key] for key in ("job", "task", "parser", "review"))
    if not parser or not review:
        raise ValueError("completed_parser_and_review_required")
    if "evidence_gap_records" not in (review.get("stats") or {}):
        raise ValueError("current_evidence_gap_review_required")
    # Never interpret a remote producer pathname as a local readable parser.
    local = item.get("parser_local", item.get("local_cache", False))
    parsed = (item.get("parser_cache") or {}).get("path")
    if not local or not parsed:
        raise ValueError("retained_parser_required_on_this_machine")
    parsed = Path(parsed)
    before = identity(parsed)
    routing = routes.load(job, task, parser, review, sidecar_path=item.get("sidecar_path"))
    version = _version(item)
    source_years = tuple(sorted({year for year in (task.get("source_semantics") or {}).get("core_years", [])
                                if type(year) is int and year in YEARS}))
    digest, size, total = hashlib.sha256(), 0, 0
    counts, routes_count = Counter(), Counter()
    kinds = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
    with parsed.open("rb") as stream:
        for total, raw in enumerate(stream, 1):
            digest.update(raw)
            size += len(raw)
            row = json.loads(raw)
            if (not isinstance(row, dict) or row.get("record_line") != total
                    or row.get("record_type") not in kinds or not isinstance(row.get("record"), dict)
                    or row.get("input") != parser["input"] or row.get("source_url") != task.get("source_url")):
                raise ValueError("retained_parser_row_binding_mismatch")
            counts[kinds[row["record_type"]]] += 1
            routes.bind_parser_row(job, row)
            gap_record = db.execute("SELECT route,body FROM evidence_routes WHERE job=? AND line=?", (job, total)).fetchone()
            if gap_record is not None:
                route, gap = gap_record[0], json.loads(gap_record[1])
                routes_count[route] += 1
                # Source-contract work is an alternative to capture lookup;
                # count it separately rather than counting both as deliveries.
                if route not in ("covered", "extended_scoring_wait"):
                    for action in dict.fromkeys(gap["qualification"]["next_actions"]):
                        if action not in ("lookup_exact_host_year", "retain_reference_occurrence", "retain_extended_evidence"):
                            _condition(db, item, row, gap, version, action)
            hint = row["record"].get("kind") == "capture_index_hint"
            hint_years, hint_route = (routes.allowed(job, total, row["record"].get("hostname"), YEARS)
                                     if hint else ((), None))
            candidate = _suggest(row, hint_years if hint else source_years, tlds,
                review_lookup=bool(hint_years and hint_route and hint_route["route"] == "capture_lookup"))
            if candidate is None:
                continue
            years, hostname, url = candidate
            allowed, action = routes.allowed(job, total, hostname, years,
                                             legacy=row["record_type"] == "source_link")
            _, assumption = _query_reference(row["record"])
            if row["record_type"] == "source_link":
                assumption = ("retained_csv_link_requires_independent_capture" if _retained_csv_link(row) else
                              "legacy_source_link_token_integrity_unknown")
            for year in allowed:
                db.execute("INSERT OR IGNORE INTO hypotheses VALUES(?,?)", (year, hostname))
                origin = {"record_type": "capture_origin", **_reference(item, row, version),
                          "year": year, "hostname": hostname, "query_url": url, "route": action,
                          "observed_url": row["record"].get("original_url") if row["record_type"] != "source_link" else None,
                          "query_assumption": assumption,
                          "evidence_status": "query_hypothesis"}
                db.execute("INSERT INTO origins VALUES(?,?,?,?,?)", (year, hostname, job, total, canonical(origin).decode()))
    routes.finish_parser(job)
    actual = {"sha256": digest.hexdigest(), "bytes": size}
    expected_counts = {"records": total, **{key: counts[key] for key in kinds.values()}}
    if (actual != parser["result"] or expected_counts != parser["stats"] or before != identity(parsed)):
        raise ValueError("retained_parser_fingerprint_counts_or_identity_mismatch")
    return {"status": "verified", "parser_bytes_read": size,
            "sidecar_bytes_read": routing["sidecar_bytes_read"], "routes": dict(routes_count),
            "gap_rows": sum(routes_count.values())}


def _emit(path, rows):
    count = 0
    with path.open("x", encoding="utf-8", newline="\n") as output:
        for row in rows:
            output.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
            count += 1
    return count


def _batches(db, maximum):
    worker, jobs = None, []
    for next_worker, job in db.execute("SELECT DISTINCT coalesce(worker,''),job FROM actions ORDER BY 1,2"):
        if jobs and (next_worker != worker or len(jobs) >= maximum):
            yield {"record_type": "review_batch", "worker": worker or None, "jobs": jobs,
                   "module": "creeperman.source_worker", "job_arguments": [part for value in jobs for part in ("--job", value)],
                   "requires": "approved rule/asset change and the owner's existing --rereview-only configuration"}
            jobs = []
        worker = next_worker
        jobs.append(job)
    if jobs:
        yield {"record_type": "review_batch", "worker": worker or None, "jobs": jobs,
               "module": "creeperman.source_worker", "job_arguments": [part for value in jobs for part in ("--job", value)],
               "requires": "approved rule/asset change and the owner's existing --rereview-only configuration"}


def build_workplan(items, *, model, out, data_kind="recorded", batch_size=128):
    """Stream immutable selected versions to a bounded, reconstructible plan."""
    if data_kind not in ("recorded", "synthetic_fixture") or type(batch_size) is not int or batch_size < 1:
        raise ValueError("explicit data kind and positive batch size required")
    model, out = Path(model), Path(out)
    model_before = identity(model)
    model_sha = hashlib.sha256(model.read_bytes()).hexdigest()
    tlds = {tld for tld, weight in weights(model).items() if weight > 0}
    if identity(model) != model_before:
        raise ValueError("capture model changed during loading")
    out.mkdir(parents=True, exist_ok=False)
    counts = Counter(dict.fromkeys(("input_source_records", "sources", "verified_sources", "blocked_sources",
        "duplicate_input_records", "parser_bytes_read", "sidecar_bytes_read", "gap_rows"), 0))
    blockers, route_totals = Counter(), Counter()
    try:
        with TemporaryDirectory(prefix="evidence-workplan-", dir=out) as temporary, closing(
                sqlite3.connect(str(Path(temporary) / "plan.sqlite3"))) as db:
            db.executescript(DDL)
            routes = EvidenceRoutes(db, out, max_sources=1)
            for item in items:
                counts["input_source_records"] += 1
                version = _version(item)
                encoded = canonical(version).decode()
                old = db.execute("SELECT identity FROM versions WHERE job=?", (item["job"],)).fetchone()
                if old is not None:
                    if old[0] != encoded:
                        raise ValueError("multiple retained versions for one job; use a consistent snapshot")
                    counts["duplicate_input_records"] += 1
                    continue
                db.execute("INSERT INTO versions VALUES(?,?)", (item["job"], encoded))
                if (item.get("review") or {}).get("data_kind") not in (None, data_kind):
                    raise ValueError("workplan data_kind differs from retained review")
                source = {"record_type": "source", **version, "worker": item.get("worker"),
                          "review_state": item.get("review_state"),
                          "retained_review_counts": (item.get("review") or {}).get("stats") or {},
                          "pending_update_outboxes": item.get("pending_update_outboxes", 0)}
                db.execute("SAVEPOINT workplan_source")
                try:
                    scanned = _scan_source(db, routes, item, tlds)
                except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.IntegrityError) as exc:
                    db.execute("ROLLBACK TO workplan_source")
                    routes.cache.pop(item["job"], None)
                    source.update(status="blocked", blocker=str(exc), error_type=type(exc).__name__)
                    counts["blocked_sources"] += 1
                    blockers[type(exc).__name__ + ": " + str(exc).split(":", 1)[0]] += 1
                else:
                    source.update(scanned)
                    counts["verified_sources"] += 1
                    for key in ("parser_bytes_read", "sidecar_bytes_read", "gap_rows"):
                        counts[key] += scanned[key]
                    route_totals.update(scanned["routes"])
                finally:
                    db.execute("RELEASE workplan_source")
                db.execute("INSERT INTO sources VALUES(?,?)", (item["job"], canonical(source).decode()))
                db.commit()
            if identity(model) != model_before:
                raise ValueError("capture model changed during planning")
            counts["sources"] = _emit(out / "sources.jsonl", (json.loads(row[0]) for row in db.execute(
                "SELECT body FROM sources ORDER BY job")))
            counts["source_conditions"] = _emit(out / "source-conditions.jsonl", (
                {**json.loads(body), "gap_rows": n} for body, n in db.execute("SELECT body,n FROM actions ORDER BY job,action,id")))
            counts["source_condition_origins"] = _emit(out / "source-condition-origins.jsonl", (
                {"condition_id": row[0], **json.loads(row[1])} for row in db.execute("SELECT id,body FROM action_origins ORDER BY id,job,line")))
            counts["capture_host_year_hypotheses"] = _emit(out / "capture-hypotheses.jsonl", (
                {"record_type": "capture_hypothesis", "year": year, "hostname": hostname,
                 "origin_count": n, "entrance": "creeperman.source_capture_evidence",
                 "requires": ["current accepted source review", "current baseline and cumulative A subtraction",
                              "existing capture target/attempt state", "provider budget and configured query scope"],
                 "qualified": False}
                for year, hostname, n in db.execute("""SELECT h.year,h.hostname,count(o.line) FROM hypotheses h
                  JOIN origins o USING(year,hostname) GROUP BY h.year,h.hostname ORDER BY h.year,h.hostname""")))
            counts["capture_origins"] = _emit(out / "capture-origins.jsonl", (
                json.loads(row[0]) for row in db.execute("SELECT body FROM origins ORDER BY year,hostname,job,line")))
            counts["review_batches"] = _emit(out / "review-batches.jsonl", _batches(db, batch_size))
            version_digest = hashlib.sha256()
            for row in db.execute("SELECT identity FROM versions ORDER BY job"):
                version_digest.update(row[0].encode())
            summary = {"schema": SCHEMA, "data_kind": data_kind, "selected_versions_sha256": version_digest.hexdigest(),
                       "capture_model_sha256": model_sha, "counts": dict(counts), "blockers": dict(blockers),
                       "verified_routes": dict(route_totals), "batch_size": batch_size,
                       "capture_scope": "globally deduplicated exact-host/year hypotheses before current B/A and provider filtering",
                       "condition_scope": "distinct source-level evidence/asset conditions; may be alternatives to capture lookup",
                       "http_requests": 0, "original_bytes_read": 0, "writes_to_source_state": 0,
                       "qualified_new_host_years": None, "qualified_new_eed": None}
            (out / "summary.json").write_bytes(canonical(summary))
            return summary
    except BaseException:
        # A missing summary means the directory is an incomplete run. Keep its
        # diagnostics for inspection; never present partial files as a plan.
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--queue-state", type=Path, help="local consistent Hub snapshot including retained results")
    source.add_argument("--worker-state", type=Path, help="local selected Worker state or its consistent copy")
    parser.add_argument("--model", type=Path, required=True, help="the capture lane's existing EED language model")
    parser.add_argument("--out", type=Path, required=True, help="new local output directory")
    parser.add_argument("--data-kind", choices=("recorded", "synthetic_fixture"), default="recorded")
    parser.add_argument("--job", action="append", default=[])
    parser.add_argument("--batch-size", type=int, default=128, help="source job IDs per review batch; distinct from key batch sizes")
    args = parser.parse_args(argv)
    items = (queue_items(args.queue_state, jobs=args.job) if args.queue_state else worker_items(args.worker_state, jobs=args.job))
    if not args.job:
        # The backlog unit is an accepted review version. Ordinary queued or
        # in-flight originals are not missing-year reviews. Explicitly selected
        # jobs still report their missing parser/review as a blocker.
        items = (item for item in items if item.get("review"))
    result = build_workplan(items, model=args.model, out=args.out,
                            data_kind=args.data_kind, batch_size=args.batch_size)
    print(canonical(result).decode(), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
