"""Consumer-only gap projection for verified D140 frames.

D138's retained-worker planner numbers each file from one. Native D140 parser
streams retain *original* ordinals across files. Use the same routing, condition
and reference contracts without rewriting a parser file or its sidecar.
"""
from __future__ import annotations

import hashlib
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .. import source_evidence_workplan as legacy
from ..core import YEARS, canonical, sha, weights, host
from ..source_capture_evidence import (
    _capture_url,
    _query_reference,
    _retained_csv_link,
    _suggest,
)
from ..source_evidence_routing import EvidenceRoutes
from ..source_review import DEFAULT_TLDS, DEFAULT_TLDS_SHA256, identity
from . import native
from .common import KINDS, decode, require, save


def _edition_hint(row, edition, tlds):
    # The raw issue is bound at receipt. Only literal HTTP(S) URLs constitute
    # observed URLs. A publication date alone never establishes Web presence.
    record = row["record"]
    ocr = record["ocr"]
    raw, _ = _query_reference(record)
    require(row["record_type"] == "observation" and record["kind"] == "periodical_reference"
            and record["observed_year"] is None and record["year_evidence_for_target"] is False
            and record["date_semantics"] == "carrier_publication"
            and ocr["sha256"] == row["input"]["sha256"] and ocr["source_url"] == row["source_url"]
            and ocr["hostname"] == record["hostname"] and ocr["locator"] == record["locator"]
            and ocr["edition"] == edition["id"] and ocr["series"] == edition["series"]
            and ocr["catalogue_sha256"] == edition["query_sha256"] and ocr["catalogue_row"] == edition["doc_index"],
            "unbound periodical reference")
    if not raw or raw != ocr.get("literal_url") or len(raw) > 4096:
        return None
    target = _capture_url(raw)
    if target and target[0] == record["hostname"] and target[0].rsplit(".", 1)[-1] in tlds:
        return YEARS, *target
    return None


def _project(db, routes, item, version, row, years, tlds, *, emit=None):
    job, line, record = item["job"], row["record_line"], row["record"]
    routes.bind_parser_row(job, row)
    gap = None if emit is not None else db.execute(
        "SELECT route,body FROM evidence_routes WHERE job=? AND line=?", (job, line)).fetchone()
    if gap and gap[0] not in ("covered", "extended_scoring_wait"):
        detail = decode(gap[1])
        for action in dict.fromkeys(detail["qualification"]["next_actions"]):
            if action not in ("lookup_exact_host_year", "retain_reference_occurrence", "retain_extended_evidence"):
                legacy._condition(db, item, row, detail, version, action)
    lookup_only = None
    if "edition" in version:
        candidate = _edition_hint(row, version["edition"], tlds)
        if emit is not None and candidate is None:
            # These are independent host observations. The issued query is
            # a hypothesis, including when the host occurred after an @.
            # Never infer a www variant, or claim the issue date as Web proof.
            ocr = record["ocr"]
            role = "dot_space" if ocr.get("repair") else ocr.get("role")
            if role in ("literal_name", "address_domain_only", "literal_web_address", "dot_space"):
                try:
                    name = host(record["hostname"])
                except ValueError:
                    return
                if name == record["hostname"] and name.rsplit(".", 1)[-1] in tlds:
                    candidate = YEARS, name, "http://" + name + "/"
                    lookup_only = "ocr_exact_host_lookup:" + role
    else:
        lookup = False
        if record.get("kind") == "capture_index_hint":
            years, route = routes.allowed(job, line, record.get("hostname"), YEARS)
            lookup = bool(years and route and route["route"] == "capture_lookup")
        candidate = _suggest(row, years, tlds, review_lookup=lookup)
    if candidate is None:
        return
    years, hostname, url = candidate
    link = row["record_type"] == "source_link"
    allowed, action = routes.allowed(job, line, hostname, years, legacy=link)
    _, assumption = _query_reference(record)
    if link:
        assumption = ("retained_csv_link_requires_independent_capture" if _retained_csv_link(row) else
                      "legacy_source_link_token_integrity_unknown")
    reference = legacy._reference(item, row, version)
    for year in allowed:
        origin = {"record_type": "capture_origin", **reference,
                  "year": year, "hostname": hostname, "query_url": url, "route": action,
                  "observed_url": None if link else record.get("original_url"),
                  "query_assumption": assumption, "evidence_status": "query_hypothesis"}
        if lookup_only:
            origin.update(observed_url=None, query_assumption=lookup_only)
        if emit is None:
            db.execute("INSERT INTO origins VALUES(?,?,?,?,?)", (year, hostname, job, line, canonical(origin).decode()))
        else:
            emit(origin, record)


def _scan(db, routes, item, tlds, *, emit=None):
    task, job, parser = item["task"], item["job"], item["parser"]
    if task["evidence_schema"] != native.SCHEMA:
        return legacy._scan_source(db, routes, item, tlds)
    routing = routes.load(job, task, parser, item["review"], sidecar_path=item["sidecar_path"])
    require(routing["active"], "missing evidence gap routes")
    source, manifest = (task["d140"][key] for key in ("task", "manifest"))
    version = legacy._version(item)
    if source["format"] == "periodical":
        version["edition"] = {key: source["edition"][key] for key in ("id", "series", "query_sha256", "doc_index")}
    years = sorted({y for y in (task.get("source_semantics") or {}).get("core_years", [])
                    if type(y) is int and y in YEARS})
    parsed = Path(item["parser_cache"]["path"])
    before = identity(parsed)
    require(not parsed.is_symlink() and parsed.is_file() and before[2] == parser["result"]["bytes"],
            "file length or digest mismatch")
    digest, size, count = hashlib.sha256(), 0, 0
    with parsed.open("rb") as stream:
        for count, raw in enumerate(stream, 1):
            digest.update(raw)
            size += len(raw)
            row = decode(raw)
            require(row["record_line"] == manifest["record_start"] + count - 1
                    and row["input"] == parser["input"] and row["source_url"] == task["source_url"],
                    "unbound D140 parser row")
            _project(db, routes, item, version, row, years, tlds, emit=emit)
    routes.finish_parser(job)
    require(count == manifest["record_count"] and identity(parsed) == before
            and {"bytes": size, "sha256": digest.hexdigest()} == manifest["segment"] == parser["result"],
            "changed D140 parser segment")
    return {"status": "verified", "parser_bytes_read": size, "sidecar_bytes_read": routing["sidecar_bytes_read"],
            "routes": routing["routes"], "gap_rows": sum(routing["routes"].values())}


def project_candidates(items, model, data_kind, emit):
    """Use the same checked routes without producing or parsing six offline reports."""
    before, model_sha = identity(model), sha(model)
    # An English weight is an accounting input, not a suffix registry.
    # The checked review still gates every proposed host and year.
    raw = DEFAULT_TLDS.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == DEFAULT_TLDS_SHA256, "different IANA snapshot")
    registered = {s.strip().lower() for s in raw.decode("ascii").splitlines()
                  if s.strip() and not s.startswith("#")}
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(legacy.DDL)
        routes = EvidenceRoutes(db, Path(model).parent, max_sources=1)
        for item in items:
            review = item["review"]
            require(review["data_kind"] == data_kind, "different review data kind")
            policy = review["review_policy"]
            tlds = registered | {r["tld"] for r in policy.get("historical_tlds", ())
                                 if r.get("source_url") and r.get("reason") and
                                 r["from_year"] <= YEARS[-1] and r["through_year"] >= YEARS[0]}
            if item["task"]["evidence_schema"] == native.SCHEMA:
                # No candidate escapes until every parser ordinal, the
                # review, the segment digest and the final identity match.
                pending = []
                _scan(db, routes, item, tlds, emit=lambda row, record: pending.append((row, record)))
                for row, record in pending:
                    emit(row, record)
                pending.clear()
            else:
                legacy._scan_source(db, routes, item, tlds)
                for (body,) in db.execute("SELECT body FROM origins WHERE job=?", (item["job"],)):
                    emit(decode(body), {})
                db.execute("DELETE FROM origins")
    require(before == identity(model), "capture model changed")
    return model_sha


def _export(db, out, counts):
    def emit(key, name, rows):
        counts[key] = legacy._emit(out / (name + ".jsonl"), rows)

    emit("sources", "sources", (decode(body) for body, in db.execute("SELECT body FROM sources ORDER BY job")))
    emit("source_conditions", "source-conditions", (
        {**decode(body), "gap_rows": n, "module": "creeperman.d140",
         "entrance": "review bound evidence on the D140 consumer",
         "then": "after an approved change, use rereview BATCH on the consumer followed by consume"}
        for body, n in db.execute("SELECT body,n FROM actions ORDER BY job,action,id")))
    emit("source_condition_origins", "source-condition-origins", (
        {"condition_id": key, **decode(body)}
        for key, body in db.execute("SELECT id,body FROM action_origins ORDER BY id,job,line")))
    emit("capture_host_year_hypotheses", "capture-hypotheses", (
        {"record_type": "capture_hypothesis", "year": year, "hostname": host,
         "origin_count": n, "entrance": "creeperman.source_capture_evidence",
         "requires": ["current accepted source review", "current baseline and cumulative A subtraction",
                      "existing capture target/attempt state", "provider budget and configured query scope"],
         "qualified": False}
        for year, host, n in db.execute("""SELECT year,hostname,count(*) FROM origins
                                          GROUP BY year,hostname ORDER BY year,hostname""")))
    emit("capture_origins", "capture-origins", (
        decode(body) for body, in db.execute("SELECT body FROM origins ORDER BY year,hostname,job,line")))
    emit("review_batches", "review-batches", (
        {"record_type": "review_batch", "worker": owner, "jobs": [job], "module": "creeperman.d140",
         "job_arguments": ["rereview", job], "requires": "approved change, consumer configuration, then consume"}
        for owner, job in db.execute("SELECT DISTINCT worker,job FROM actions ORDER BY worker,job")))


def build_workplan(items, *, model, out, data_kind):
    """Use only the unique, ordered current versions selected by the Inbox."""
    require(data_kind in KINDS, "unknown review data kind")
    before, model_sha = identity(model), sha(model)
    tlds = {tld for tld, weight in weights(model).items() if weight > 0}
    out = Path(out)
    out.mkdir(parents=True, exist_ok=False)
    counts = Counter(dict.fromkeys(("input_source_records", "verified_sources", "blocked_sources",
                                   "duplicate_input_records", "parser_bytes_read", "sidecar_bytes_read", "gap_rows"), 0))
    versions, totals, blockers = hashlib.sha256(), Counter(), Counter()
    with TemporaryDirectory(dir=out) as scratch, closing(sqlite3.connect(Path(scratch) / "plan.sqlite")) as db:
        db.executescript(legacy.DDL)
        routes = EvidenceRoutes(db, out, max_sources=1)
        for item in items:
            counts["input_source_records"] += 1
            require(item["review"]["data_kind"] == data_kind, "workplan review data kind differs")
            version = legacy._version(item)
            versions.update(canonical(version))
            source = {"record_type": "source", **version, "worker": item["worker"], "review_state": "PROCESSED",
                      "retained_review_counts": item["review"]["stats"], "pending_update_outboxes": 0}
            db.execute("SAVEPOINT frame")
            try:
                stats = _scan(db, routes, item, tlds)
            except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.IntegrityError) as exc:
                db.execute("ROLLBACK TO frame")
                routes.cache.pop(item["job"], None)
                source.update(status="blocked", blocker=str(exc), error_type=type(exc).__name__)
                counts["blocked_sources"] += 1
                blockers[type(exc).__name__ + ": " + str(exc).split(":", 1)[0]] += 1
            else:
                source.update(stats)
                counts["verified_sources"] += 1
                for key in ("parser_bytes_read", "sidecar_bytes_read", "gap_rows"):
                    counts[key] += stats[key]
                totals.update(stats["routes"])
            finally:
                db.execute("RELEASE frame")
            db.execute("INSERT INTO sources VALUES(?,?)", (item["job"], canonical(source).decode()))
        require(before == identity(model), "capture model changed during planning")
        _export(db, out, counts)
    summary = {"schema": legacy.SCHEMA, "data_kind": data_kind, "selected_versions_sha256": versions.hexdigest(),
               "capture_model_sha256": model_sha, "counts": dict(counts), "blockers": dict(blockers),
               "verified_routes": dict(totals), "batch_size": 1,
               "capture_scope": "exact host/year hypotheses before current B/A and provider filtering",
               "condition_scope": "evidence or asset conditions per batch, potentially alternatives to capture lookup",
               "http_requests": 0, "original_bytes_read": 0, "writes_to_source_state": 0,
               "qualified_new_host_years": None, "qualified_new_eed": None}
    save(out / "summary.json", summary)
    return summary
