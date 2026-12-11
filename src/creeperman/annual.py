"""Resumable exact-host/year metadata collection from a locally reconciled frame."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

from .cdx import Collector, ENDPOINT, FIELDS, annual_params
from .core import ALL, bit, canonical, jsonl, timestamp_year, url_host
from .locking import collector_lock
from .store import publish_new_file


class Unfinished(Exception):
    """A reason the index scope could not be completed."""


def read_frame(path):
    rows, seen = [], set()
    for line, row in jsonl(path):
        h, year = row["hostname"], row["year"]
        annual_params(h, year)
        scope = row.get("membership_scope", "all_core_years")
        if scope not in ("all_core_years", "target_year"):
            raise ValueError(f"line {line}: unsupported membership scope")
        # A retained-index screen can prove absence in the requested year
        # without reading the five other baseline columns.
        for key in ("baseline_mask", "local_qualified_mask"):
            mask = row[key]
            if scope == "target_year" and mask != 0:
                raise ValueError(f"line {line}: target-year absence must have a zero mask")
            if type(mask) is not int or not 0 <= mask <= ALL or mask & bit(year):
                raise ValueError(f"line {line}: invalid mask or already accepted hostname-year")
        if not isinstance(row.get("source_locator"), str) or not row["source_locator"].strip():
            raise ValueError(f"line {line}: supply the independently observed exact-host record location")
        if (h, year) in seen:
            raise ValueError(f"line {line}: duplicate hostname-year")
        seen.add((h, year))
        rows.append(row)
    if not rows:
        raise ValueError("empty annual validation frame")
    return rows


def page_count(body):
    value = json.loads(body)
    if type(value) is not int or value < 0:
        raise ValueError("expected a non-negative CDX page count")
    return value


def prioritize_availability(rows):
    """Prefer a matching nearest snapshot while retaining every candidate."""
    def matching_snapshot(row):
        availability = row.get("availability")
        if not isinstance(availability, dict):
            return False
        snapshots = availability.get("archived_snapshots")
        closest = snapshots.get("closest") if isinstance(snapshots, dict) else availability.get("closest", availability)
        if not isinstance(closest, dict) or str(closest.get("status")) != "200":
            return False
        timestamp = closest.get("timestamp")
        replay = closest.get("url")
        if not isinstance(timestamp, str) or not re.fullmatch(r"\d{14}", timestamp):
            return False
        if not isinstance(replay, str):
            return False
        match = re.fullmatch(r"https?://web\.archive\.org/web/(\d{14})(?:id_)?/(https?://.+)", replay, re.I)
        if not match or match.group(1) != timestamp or timestamp[:4] != str(row["year"]):
            return False
        try:
            return url_host(match.group(2)) == row["hostname"]
        except (ValueError, TypeError):
            return False

    return sorted(rows, key=lambda row: not matching_snapshot(row))


def _witness_preference(record):
    """Prioritize the existing HTML profile without discarding other records.

    The whole response stays in the ledger. This ranking only chooses a
    representative for pending review; it grants no annual eligibility.
    """
    status, mime = record["statuscode"], record["mimetype"]
    if status == "200" and mime == "text/html":
        return 0
    if status == "200" and mime.split(";", 1)[0].strip().lower() in ("text/html", "application/xhtml+xml"):
        return 1
    return 2


def read_page(body, hostname, year, expect_empty=False):
    data = json.loads(body)
    if data == []:
        return 0, None
    if not isinstance(data, list) or not data or data[0] != FIELDS:
        raise ValueError("unexpected CDX field names")
    if expect_empty and len(data) > 1:
        raise ValueError("zero page count inconsistent with returned rows")
    first = None
    for ordinal, values in enumerate(data[1:], 1):
        if not isinstance(values, list) or len(values) != len(FIELDS) or not all(isinstance(v, str) for v in values):
            raise ValueError("malformed CDX row")
        row = dict(zip(FIELDS, values))
        if url_host(row["original"]) != hostname or timestamp_year(row["timestamp"]) != year:
            raise ValueError("capture outside exact-host/year scope")
        if first is None or _witness_preference(row) < _witness_preference(first):
            first = {**row, "row_ordinal": ordinal}
    return len(data) - 1, first


class Requests:
    """SQLite holds query URLs, raw responses and durable pre-request reservations."""

    def __init__(self, db, collector, frame_id, budget, retry_failed):
        self.db, self.collector = db, collector
        self.frame_id, self.budget, self.retry_failed = frame_id, budget, retry_failed
        self.sent = 0
        db.execute("""CREATE TABLE IF NOT EXISTS annual_attempt (
            id INTEGER PRIMARY KEY, frame TEXT NOT NULL, url TEXT NOT NULL, started TEXT NOT NULL,
            requests INTEGER, meta TEXT, body BLOB, sha256 TEXT)""")
        db.execute("CREATE INDEX IF NOT EXISTS annual_lookup ON annual_attempt(frame,url,id)")
        self.used = db.execute("SELECT COALESCE(SUM(COALESCE(requests,1)),0) FROM annual_attempt WHERE frame=?",
                               (frame_id,)).fetchone()[0]

    @staticmethod
    def decode(meta, body, parser):
        if meta.get("truncated"):
            raise Unfinished("truncated_response")
        if meta["state"] != "received" or meta.get("http_status") != 200 or body is None:
            raise Unfinished(meta["state"] + (f"_{meta['http_status']}" if "http_status" in meta else ""))
        try:
            return parser(body)
        except (ValueError, TypeError, RecursionError) as exc:
            raise Unfinished(f"invalid_response: {exc}") from exc

    def get(self, params, parser, ids):
        url = ENDPOINT + "?" + urlencode(params, doseq=True)
        cache_urls = request_urls(params)
        placeholders = ",".join("?" for _ in cache_urls)
        previous = self.db.execute(f"""SELECT id,requests,meta,body,sha256 FROM annual_attempt
            WHERE frame=? AND url IN ({placeholders}) ORDER BY id DESC LIMIT 1""",
            (self.frame_id, *cache_urls)).fetchone()
        if previous:
            index, requests, metadata, body, digest = previous
            if metadata is None:
                ids.append(index)
                if not self.retry_failed:
                    raise Unfinished("ambiguous_previous_attempt")
                # The old reservation still consumes a request. An explicit
                # retry takes a new slot after the budget check below.
            else:
                if body is not None and hashlib.sha256(body).hexdigest() != digest:
                    raise ValueError("cached CDX body fingerprint mismatch")
                try:
                    value = self.decode(json.loads(metadata), body, parser)
                except Unfinished:
                    if requests and not self.retry_failed:
                        ids.append(index)
                        raise
                else:
                    ids.append(index)
                    return value
        if self.used >= self.budget:
            raise Unfinished("request_budget_exhausted")
        with self.db:
            index = self.db.execute("INSERT INTO annual_attempt(frame,url,started) VALUES(?,?,?)",
                                    (self.frame_id, url, datetime.now(timezone.utc).isoformat())).lastrowid
        ids.append(index)
        meta, body = self.collector.request(params)
        digest = hashlib.sha256(body).hexdigest() if body is not None else None
        with self.db:
            self.db.execute("UPDATE annual_attempt SET requests=?,meta=?,body=?,sha256=? WHERE id=?",
                            (meta["requests"], json.dumps(meta), body, digest, index))
        self.used += meta["requests"]
        self.sent += meta["requests"]
        return self.decode(meta, body, parser)


def request_urls(params, *, allow_legacy_original_filter=False, allow_legacy_response_filters=False):
    """Stored templates; narrower historical scopes are export-only.

    Live Requests.get must use the default exact current URL identity so an
    old 200/HTML empty page cannot complete an all-response query. Offline
    export may still validate a positive witness from those retained bytes.
    """
    templates = [params]
    if allow_legacy_response_filters:
        # Preserve the old parameter ordering as well as its exact values.
        filters = []
        for value in params["filter"]:
            filters.append(value)
            if value.startswith("original:"):
                filters.extend(("statuscode:200", "mimetype:text/html"))
        templates.append({**params, "filter": filters})
    if allow_legacy_original_filter:
        for template in list(templates):
            legacy = {**template, "filter": [
                value.replace(r"\.?(?::[0-9]+)?", r"(?::[0-9]+)?")
                if value.startswith("original:") else value for value in template["filter"]]}
            if legacy != template:
                templates.append(legacy)
    urls = []
    for template in templates:
        urls.append(ENDPOINT + "?" + urlencode(template, doseq=True))
        if template.get("gzip") == "false":
            without_gzip = {k: v for k, v in template.items() if k != "gzip"}
            urls.append(ENDPOINT + "?" + urlencode(without_gzip, doseq=True))
    return urls


def collect_year(requests, row, result):
    hostname, year = row["hostname"], row["year"]
    params = annual_params(hostname, year)
    ids = result["request_ids"]
    count_params = {k: v for k, v in params.items() if k not in ("fl", "output")}
    pages = requests.get({**count_params, "showNumPages": "true"}, page_count, ids)
    result["reported_pages"] = pages
    for page in range(max(1, pages)):
        # Double-check scalar zero using the unpaged, uncapped exact-host filter.
        query = {**params, "page": page} if pages else {k: v for k, v in params.items() if k != "pageSize"}
        count, witness = requests.get(query, lambda b: read_page(b, hostname, year, expect_empty=not pages), ids)
        result["completed_pages"] += 1
        result["rows_seen"] += count
        if witness and ("first_witness" not in result
                        or _witness_preference(witness) < _witness_preference(result["first_witness"])):
            result["first_witness"] = {**witness, "request_id": ids[-1]}
    result["query_scope_complete"] = True
    result["state"] = "potential_witness" if result["rows_seen"] else "completed_no_filtered_match"


def run(input_path, state, max_requests, interval, agent, allow_online, retry_failed=False, *,
        prioritize_nearest=False):
    if type(max_requests) is not int or max_requests < 1:
        raise ValueError("a positive cumulative physical request budget is required")
    rows = read_frame(input_path)
    if prioritize_nearest:
        rows = prioritize_availability(rows)
    frame_data = canonical(["annual-exact-v1", rows])
    frame_id = hashlib.sha256(frame_data).hexdigest()
    report = {"frame_sha256": frame_id, "targets": len(rows), "budget": max_requests,
              "requests_this_run": 0, "complete_targets": 0, "qualification": "not_evaluated"}
    if not allow_online:
        return {**report, "state": "preflight_only"}
    results, stop = [], None
    with collector_lock(state):
        collector = Collector(state, interval, agent)
        with closing(sqlite3.connect(state)) as db:
            with db:
                db.execute("CREATE TABLE IF NOT EXISTS annual_frame(id TEXT PRIMARY KEY, frame_json BLOB NOT NULL)")
                db.execute("INSERT OR IGNORE INTO annual_frame VALUES(?,?)", (frame_id, frame_data))
            requests = Requests(db, collector, frame_id, max_requests, retry_failed)
            for row in rows:
                result = {"hostname": row["hostname"], "year": row["year"], "source_locator": row["source_locator"],
                          "state": "not_started", "query_scope_complete": False, "completed_pages": 0,
                          "rows_seen": 0, "request_ids": []}
                results.append(result)
                if stop:
                    continue
                try:
                    collect_year(requests, row, result)
                except Unfinished as exc:
                    stop = str(exc)
                    result.update(state="index_unfinished", reason=stop)
    return {**report, "state": "incomplete" if stop else "complete", "stop_reason": stop,
            "requests_this_run": requests.sent, "lifetime_requests_including_ambiguous": requests.used,
            "response_ledger": str(state), "response_table": "annual_attempt",
            "complete_targets": sum(r["query_scope_complete"] for r in results), "results": results}


def export_review(report_path, state_path, store, out, authority):
    """Export retained annual witnesses to pending review, without a collector.

    Re-run only the existing page parsers against the report's stored request
    chain. A usable witness from an unfinished year remains usable. Completion
    is checked from that chain, independently of the report's boolean claim.
    """
    report_path, state_path, out = map(Path, (report_path, state_path, out))
    if out.exists():
        raise FileExistsError(out)
    if not isinstance(authority, str) or not authority.strip():
        raise ValueError("review authority is required")
    raw_report = report_path.read_bytes()
    report = json.loads(raw_report)
    frame_id = report["frame_sha256"]
    exported = complete = 0
    out.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(state_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")  # Read one consistent snapshot; never update the acquisition ledger.
        bound = db.execute("SELECT frame_json FROM annual_frame WHERE id=?", (frame_id,)).fetchone()
        if not bound or hashlib.sha256(bound[0]).hexdigest() != frame_id:
            raise ValueError("annual frame fingerprint mismatch")
        version, frame_rows = json.loads(bound[0])
        if version != "annual-exact-v1":
            raise ValueError("unsupported annual frame")
        targets = {}
        for row in frame_rows:
            key = row["hostname"], row["year"]
            annual_params(*key)
            if key in targets:
                raise ValueError("duplicate annual frame target")
            targets[key] = row
        results = report.get("results")
        if (not isinstance(results, list) or report.get("targets") != len(targets)
                or len(results) != len(targets)):
            raise ValueError("annual report target inventory mismatch")
        seen = set()
        with TemporaryDirectory(prefix=".annual-review-", dir=out.parent) as temporary:
            temporary = Path(temporary)
            pending = temporary / "pending.jsonl"
            with pending.open("wb") as output:
                for result in results:
                    key = result["hostname"], result["year"]
                    if (key not in targets or key in seen or
                            result.get("source_locator") != targets[key].get("source_locator")):
                        raise ValueError("annual report target/source mismatch")
                    seen.add(key)
                    witness = result.get("first_witness")
                    if witness is None:
                        continue
                    ids = result.get("request_ids")
                    if (not isinstance(ids, list) or any(type(i) is not int or i < 1 for i in ids)
                            or witness.get("request_id") not in ids):
                        raise ValueError("annual witness request is not in the retained chain")
                    stored = {}
                    for request_id in ids:
                        attempt = db.execute("""SELECT frame,url,meta,body,sha256 FROM annual_attempt
                            WHERE id=?""", (request_id,)).fetchone()
                        if not attempt or attempt[0] != frame_id:
                            raise ValueError("annual request/frame mismatch")
                        _, url, metadata, body, digest = attempt
                        if body is not None and hashlib.sha256(body).hexdigest() != digest:
                            raise ValueError("annual response fingerprint mismatch")
                        meta = json.loads(metadata) if metadata is not None else {"state":"ambiguous_previous_attempt"}
                        stored[request_id] = (url, meta, body)

                    class RetainedRequests:
                        legacy_original_filter = False
                        legacy_response_filters = False

                        def get(self, params, parser, consumed):
                            urls = request_urls(params)
                            matches = [i for i, a in stored.items() if a[0] in urls]
                            if not matches:
                                legacy_urls = request_urls(params, allow_legacy_original_filter=True)
                                matches = [i for i, a in stored.items() if a[0] in legacy_urls]
                                if matches:
                                    self.legacy_original_filter = True
                            if not matches:
                                legacy_urls = request_urls(params, allow_legacy_response_filters=True)
                                matches = [i for i, a in stored.items() if a[0] in legacy_urls]
                                if matches:
                                    self.legacy_response_filters = True
                            if not matches:
                                legacy_urls = request_urls(params, allow_legacy_original_filter=True,
                                                           allow_legacy_response_filters=True)
                                matches = [i for i, a in stored.items() if a[0] in legacy_urls]
                                if matches:
                                    self.legacy_original_filter = self.legacy_response_filters = True
                            if not matches:
                                raise Unfinished("missing_stored_request")
                            request_id = max(matches)
                            consumed.append(request_id)
                            _, meta, body = stored[request_id]
                            return Requests.decode(meta, body, parser)

                    checked = {"request_ids":[], "completed_pages":0, "rows_seen":0,
                               "query_scope_complete":False}
                    retained = RetainedRequests()
                    incomplete_reason = None
                    try:
                        collect_year(retained, targets[key], checked)
                    except Unfinished as exc:
                        incomplete_reason = str(exc)
                    if retained.legacy_original_filter:
                        # The old filter can prove a retained positive witness,
                        # but cannot complete the newly broadened URL scope.
                        checked["query_scope_complete"] = False
                        incomplete_reason = incomplete_reason or "legacy_original_filter"
                    if retained.legacy_response_filters:
                        checked["query_scope_complete"] = False
                        incomplete_reason = incomplete_reason or "legacy_response_filters"
                    if checked.get("first_witness") != witness:
                        raise ValueError("annual first witness does not match its stored response row")
                    request_id = witness["request_id"]
                    url, _, body = stored[request_id]
                    carrier = temporary / "response"
                    carrier.write_bytes(body)
                    source_ref = store.put(carrier)
                    record = {k:witness[k] for k in FIELDS}
                    output.write(canonical({
                        "authority":authority, "hostname":key[0], "year":key[1],
                        "original_url":record["original"], "timestamp":record["timestamp"],
                        "provider":"ia", "source_ref":source_ref, "source_sha256":source_ref["sha256"],
                        "response_ref":source_ref, "index_record":record,
                        "record_locator":{"kind":"cdx_json_row", "row_ordinal":witness["row_ordinal"],
                                          "frame_sha256":frame_id, "request_id":request_id},
                        "query_url":url, "independent_source_locator":targets[key]["source_locator"],
                        "date_semantics":"archive_capture_timestamp",
                        "capture_status":record["statuscode"], "capture_mimetype":record["mimetype"],
                        "archive_digest":record["digest"],
                        "query_scope_complete":checked["query_scope_complete"],
                        "query_scope_basis":"retained_annual_request_chain",
                        "legacy_original_filter":retained.legacy_original_filter,
                        "legacy_response_filters":retained.legacy_response_filters,
                        "reported_query_scope_complete":result.get("query_scope_complete"),
                        "query_incomplete_reason":incomplete_reason,
                        "review_evidence_type":"original_archive_record",
                        "review_requirements":["archive_source_and_original_index_record",
                                               "exact_hostname_capture_year_and_website_record"],
                        "validation_status":"pending_review",
                    }))
                    exported += 1
                    complete += int(checked["query_scope_complete"])
            if report_path.read_bytes() != raw_report:
                raise ValueError("annual report changed during export")
            publish_new_file(pending, out)
    return {"schema":"annual-review-export-v1", "frame_sha256":frame_id, "authority":authority,
            "report_sha256":hashlib.sha256(raw_report).hexdigest(), "pending_records":exported,
            "complete_annual_scopes_among_exported":complete, "network_requests":0}
