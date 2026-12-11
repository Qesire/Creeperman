"""Audit retained CDX responses offline, without qualifying records or issuing requests.

Read consistent rollback-journal snapshots of a capture-evidence state directory
or annual-cdx SQLite ledger. WAL-mode files and WAL sidecars are refused before
opening SQLite: supply an independent consistent snapshot incorporating all
committed WAL data, with only that snapshot switched to journal_mode=DELETE.
The source is never checkpointed by this tool. Select
explicit attempt IDs, a UTC/offset-bearing time window, or --all-attempts. Only
hash-verified original response bodies contribute CDX counts; filtered witness
lists are never a substitute. Counts describe retained rows, not unseen rows
discarded by the archive's query filters or missing pagination.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sqlite3
from urllib.parse import parse_qs, urlsplit

from .cdx import FIELDS, MAX_RESPONSE
from .core import canonical, host, timestamp_year, url_host
from .local_pack import _FILENAME as PACK_FILENAME
from .sources import parse_cdxj_line
from .store import Store


class SnapshotRequired(ValueError):
    """The source cannot be read without risking sidecar writes or missing WAL."""


def _instant(value):
    if isinstance(value, (int, float)) or isinstance(value, str) and value.replace(".", "", 1).isdigit():
        result = float(value)
    else:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("selection times require UTC or an explicit timezone offset")
        result = parsed.timestamp()
    if not math.isfinite(result):
        raise ValueError("selection time must be finite")
    return result


def _readonly(path):
    path = Path(path).resolve(strict=True)
    with path.open("rb") as source:
        header = source.read(20)
    if (header[18:19] == b"\x02" or header[19:20] == b"\x02"
            or Path(str(path) + "-wal").exists() or Path(str(path) + "-shm").exists()):
        raise SnapshotRequired(
            f"WAL input requires a consistent SQLite snapshot: {path}. Supply an independently created "
            "snapshot incorporating all committed WAL data, then set journal_mode=DELETE on that snapshot only. "
            "This audit will not open the WAL source through SQLite, checkpoint it, or ignore its WAL with immutable=1.")
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def _stored_body(root, ref, limit):
    """Reuse Store references/layout, without its mkdir or pack recovery writes."""
    Store.check_ref(ref)
    if ref["bytes"] > limit:
        raise ValueError("body_exceeds_audit_limit")
    root = Path(root)
    packed = root / PACK_FILENAME
    body = None
    if packed.is_file():
        with closing(_readonly(packed)) as db:
            row = db.execute("SELECT length(body), CASE WHEN length(body)=? THEN body END FROM objects WHERE sha=?",
                             (ref["bytes"], ref["sha256"])).fetchone()
            if row is not None:
                if row[0] != ref["bytes"] or not isinstance(row[1], bytes):
                    raise ValueError("body_size_mismatch")
                body = row[1]
    if body is None:
        with (root / "objects" / ref["sha256"]).open("rb") as source:
            body = source.read(ref["bytes"] + 1)
    if len(body) != ref["bytes"]:
        raise ValueError("body_size_mismatch")
    if hashlib.sha256(body).hexdigest() != ref["sha256"]:
        raise ValueError("body_digest_mismatch")
    return body


def _query(url):
    params = parse_qs(urlsplit(url).query, keep_blank_values=True)
    filters = params.get("filter", [])
    narrowing = [item for item in filters if any(
        marker in item.lower() for marker in ("statuscode:", "status:", "mimetype:", "mime:"))]
    return {"filters": filters, "status_mime_prefiltered": bool(narrowing),
            "status_mime_filters": narrowing, "match_type": params.get("matchType", [None])[-1],
            "limit": params.get("limit", [None])[-1], "collapse": params.get("collapse", []),
            "from": params.get("from", [None])[-1], "to": params.get("to", [None])[-1],
            "page_count_request": params.get("showNumPages", [""])[-1].lower() == "true",
            "index_request": "url" in params and "cdx" in urlsplit(url).path.lower(),
            "queried_url": params.get("url", [None])[-1],
            "server_filtered_out_rows": None, "unreturned_status_distribution": "unknown",
            "complete_query_scope": "not_established_by_this_audit"}


def _annual_target(query):
    """Annual query URLs bind one host/year; no year is inferred from returned rows."""
    try:
        original = query["queried_url"]
        hostname = url_host(original if "://" in original else "http://" + original)
        start, end = query["from"], query["to"]
        year = timestamp_year(start)
        if timestamp_year(end) != year:
            raise ValueError("multi-year query")
        return {"hostname": hostname, "year": year, "basis": "retained_annual_request_url"}
    except (ValueError, TypeError, AttributeError):
        return {"hostname": None, "year": None, "basis": "unresolved_request_scope"}


def _records(body):
    """Read CDX JSON and native JSONL/CDXJ without applying witness filters."""
    text = body.decode("utf-8-sig")
    if not text.strip():
        raise ValueError("empty_response_body")
    if text.lstrip().startswith("["):
        data = json.loads(text)
        if data == []:
            return [], "cdx_json", False
        if (not isinstance(data, list) or not data or not isinstance(data[0], list)
                or not all(isinstance(key, str) for key in data[0])
                or len(set(data[0])) != len(data[0]) or not set(FIELDS[:4]).issubset(data[0])):
            raise ValueError("invalid_cdx_header")
        header, values = data[0], data[1:]
        resumed = (len(values) >= 2 and values[-2] == [] and isinstance(values[-1], list)
                   and len(values[-1]) == 1 and isinstance(values[-1][0], str))
        if resumed:
            values = values[:-2]
        if any(not isinstance(row, list) or len(row) != len(header) for row in values):
            raise ValueError("malformed_cdx_row")
        return [dict(zip(header, row)) for row in values], "cdx_json", resumed
    rows = []
    for ordinal, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        if line.lstrip().startswith("{"):
            value = json.loads(line)
            rows.append({"timestamp": value["timestamp"], "original": value.get("url", value.get("original")),
                         "statuscode": value.get("status", value.get("statuscode")),
                         "mimetype": value.get("mime", value.get("mimetype"))})
        else:
            value = parse_cdxj_line(line, ordinal)
            rows.append({"timestamp": value["capture_timestamp"], "original": value["original_url"],
                         "statuscode": value["capture_status"], "mimetype": value["capture_mimetype"]})
    return rows, "cdx_jsonl_or_cdxj", False


def _frequencies(counter):
    return [{"status": status, "mimetype": mime, "rows": count}
            for (status, mime), count in sorted(counter.items())]


def _inspect(row, kind, store, limit):
    query = _query(row["url"])
    target = ({"hostname": row["host"], "year": row["year"], "basis": "capture_attempt_target"}
              if kind == "capture" else _annual_target(query))
    result = {"attempt_id": row["id"], "started": row["started"], "request_url": row["url"],
              "target": target, "query": query, "response_kind": "unexamined", "retained_rows": None,
              "origin_status_mime": [], "target_matches": {}, "local_200_html": {
                  "row_matches": 0, "row_excluded": 0, "reason_counts": {}, "unblocked_row_matches": 0},
              "empty_cdx_response": None, "retained_quality_flags": [], "blockers": []}
    try:
        meta = json.loads(row["receipt"] if kind == "capture" else row["meta"])
        if not isinstance(meta, dict):
            raise ValueError("receipt must be an object")
    except (ValueError, TypeError):
        result.update(body_verification="receipt_unavailable")
        result["blockers"].append("receipt_unavailable")
        return result
    result["transport"] = {"http_status": meta.get("http_status"), "receipt_state": meta.get("state"),
                           "truncated": meta.get("truncated"), "requests": meta.get("requests")}
    flags = meta.get("quality_flags")
    result["retained_quality_flags"] = flags if isinstance(flags, list) and all(isinstance(f, str) for f in flags) else []
    if meta.get("truncated"):
        result["blockers"].append("truncated_response")
    if meta.get("http_status") != 200:
        result["blockers"].append("transport_non_200_or_unknown")
    try:
        if kind == "capture":
            ref = meta.get("response_ref")
            if not isinstance(ref, dict):
                raise FileNotFoundError("original response reference missing")
            result["body_sha256"] = ref.get("sha256")
            body = _stored_body(store, ref, limit)
        else:
            body, digest = row["body"], row["sha256"]
            result["body_sha256"] = digest
            if body is None:
                raise FileNotFoundError("original body missing")
            if not isinstance(body, bytes):
                raise ValueError("invalid_body_type")
            if len(body) > limit:
                raise ValueError("body_exceeds_audit_limit")
            if hashlib.sha256(body).hexdigest() != digest:
                raise ValueError("body_digest_mismatch")
        result.update(body_verification="verified", body_bytes=len(body))
    except FileNotFoundError:
        result["body_verification"] = "missing_original"
        result["blockers"].append("missing_original")
        return result
    except SnapshotRequired as exc:
        result["body_verification"] = "snapshot_required"
        result["blockers"].append("consistent_sqlite_snapshot_required")
        result["snapshot_requirement"] = str(exc)
        return result
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as exc:
        result["body_verification"] = "verification_failed"
        result["blockers"].append(str(exc))
        return result
    if meta.get("http_status") != 200:
        result["response_kind"] = "non_success_transport_body_not_cdx"
        return result
    if not query["index_request"]:
        result["response_kind"] = "non_index_request"
        return result
    try:
        if query["page_count_request"]:
            value = json.loads(body)
            if type(value) is not int or value < 0:
                raise ValueError("invalid_page_count")
            result.update(response_kind="page_count", reported_pages=value)
            return result
        records, response_kind, resumed = _records(body)
        result.update(response_kind=response_kind, retained_rows=len(records),
                      retained_body_has_zero_rows=not records,
                      empty_cdx_response=(not records) if not meta.get("truncated") else None,
                      resume_key_present=resumed)
    except (ValueError, TypeError, KeyError, AttributeError, UnicodeError) as exc:
        result["blockers"].append("unparseable_index_body")
        result["parse_error"] = str(exc)
        return result
    counts, matching, rejected = Counter(), Counter(), Counter()
    passing = excluded = 0
    for record in records:
        status, mime = record.get("statuscode"), record.get("mimetype")
        counts[(str(status), str(mime))] += 1
        reasons = []
        if target["hostname"] is None or target["year"] is None:
            reasons.append("unresolved_target_scope")
        else:
            try:
                if url_host(record["original"]) != host(target["hostname"]):
                    reasons.append("exact_host_mismatch")
            except (ValueError, TypeError, AttributeError, KeyError):
                reasons.append("invalid_original_url")
            try:
                if timestamp_year(record["timestamp"]) != target["year"]:
                    reasons.append("target_year_mismatch")
            except (ValueError, TypeError, AttributeError, KeyError):
                reasons.append("invalid_capture_timestamp")
        matching["match" if not reasons else "+".join(reasons)] += 1
        if type(status) not in (str, int) or not isinstance(mime, str):
            reasons.append("invalid_status_or_mime_type")
        if str(status) != "200":
            reasons.append("status_not_200")
        if mime != "text/html":
            reasons.append("mime_not_text_html")
        if reasons:
            excluded += 1
            rejected.update(reasons)
        else:
            passing += 1
    result["origin_status_mime"] = _frequencies(counts)
    result["target_matches"] = dict(matching)
    result["local_200_html"] = {"row_matches": passing, "row_excluded": excluded,
        "reason_counts": dict(rejected), "unblocked_row_matches": passing if not result["blockers"] else 0}
    return result


def audit(state, *, attempt_ids=(), started_after=None, started_before=None, all_attempts=False,
          kind="auto", store=None, max_response_bytes=MAX_RESPONSE):
    ids = list(attempt_ids)
    if any(type(value) is not int or value <= 0 for value in ids):
        raise ValueError("attempt IDs must be positive integers")
    ids = sorted(set(ids))
    after = _instant(started_after) if started_after is not None else None
    before = _instant(started_before) if started_before is not None else None
    if not ids and after is None and before is None and not all_attempts:
        raise ValueError("select attempt IDs or a time window, or explicitly request all_attempts")
    if after is not None and before is not None and after >= before:
        raise ValueError("selection window must have started_after < started_before")
    if type(max_response_bytes) is not int or max_response_bytes < 1:
        raise ValueError("max_response_bytes must be positive")
    state = Path(state).resolve(strict=True)
    path = state / "capture-evidence.sqlite" if state.is_dir() else state
    store = str(store) if store is not None else str(path.parent / "store")
    if "://" in store:
        raise ValueError("only a local retained object store is supported; no network access")
    with closing(_readonly(path)) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if kind == "auto":
            choices = [name for name, table in (("capture", "attempts"), ("annual", "annual_attempt")) if table in tables]
            if len(choices) != 1:
                raise ValueError("ledger type ambiguous or unsupported; specify capture or annual")
            kind = choices[0]
        if kind not in ("capture", "annual"):
            raise ValueError("unsupported ledger kind")
        table = "attempts" if kind == "capture" else "annual_attempt"
        conditions, values = [], []
        if ids:
            conditions.append("id IN (" + ",".join("?" for _ in ids) + ")")
            values.extend(ids)
        for bound, operator in ((after, ">="), (before, "<")):
            if bound is not None and kind == "capture":
                conditions.append("started " + operator + " ?")
                values.append(bound)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        # SQLite julianday rounds sub-millisecond timestamps. Read annual
        # metadata first and compare exact parsed instants before loading BLOBs.
        columns = "*" if kind == "capture" else "id,started"
        attempts = []
        for row in db.execute("SELECT " + columns + " FROM " + table + where + " ORDER BY id", values):
            if kind == "annual":
                started = _instant(row["started"])
                if after is not None and started < after or before is not None and started >= before:
                    continue
                row = db.execute("SELECT * FROM annual_attempt WHERE id=?", (row["id"],)).fetchone()
            attempts.append(_inspect(row, kind, store, max_response_bytes))
    statuses, transport, blocked, body_states, reasons, flags, matching = (Counter() for _ in range(7))
    for row in attempts:
        transport[str(row.get("transport", {}).get("http_status"))] += 1
        blocked.update(row["blockers"])
        body_states[row["body_verification"]] += 1
        reasons.update(row["local_200_html"]["reason_counts"])
        matching.update(row["target_matches"])
        flags.update(row["retained_quality_flags"])
        for group in row["origin_status_mime"]:
            statuses[(group["status"], group["mimetype"])] += group["rows"]
    return {"schema": "cdx-filter-audit-v1", "ledger_kind": kind, "source_database": str(path),
        "sqlite_access": "read-only rollback-journal snapshot; WAL inputs refused before opening SQLite connections",
        "selection": {"attempt_ids": ids, "started_after_utc": datetime.fromtimestamp(after, timezone.utc).isoformat() if after is not None else None,
            "started_before_utc": datetime.fromtimestamp(before, timezone.utc).isoformat() if before is not None else None,
            "all_attempts": all_attempts, "selected_attempts": len(attempts),
            "unselected_requested_ids": sorted(set(ids) - {row["attempt_id"] for row in attempts})},
        "summary": {"api_transport_status_counts": dict(transport), "body_verification_counts": dict(body_states),
            "origin_status_mime": _frequencies(statuses), "blocker_counts": dict(blocked),
            "target_matches": dict(matching), "local_200_html_reason_counts": dict(reasons),
            "retained_quality_flag_counts": dict(flags),
            "empty_cdx_responses": sum(row["empty_cdx_response"] is True for row in attempts),
            "server_status_mime_filtered_attempts": sum(row["query"]["status_mime_prefiltered"] for row in attempts)},
        "attempts": attempts, "network_requests": 0, "qualified_new_eed": None,
        "unreturned_status_distribution": "unknown", "server_filtered_out_rows": None,
        "profile_comparison": "exact target plus literal 200/text-html row fields only; not end-to-end parser eligibility",
        "reason_counts_overlap": True, "quality_flag_basis": "retained receipt labels; not recomputed from bodies",
        "scope": "retained response rows only; no website qualification, completeness assertion, or settlement"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True,
                        help="consistent snapshot of a capture state directory or SQLite ledger; WAL mode is refused")
    parser.add_argument("--kind", choices=("auto", "capture", "annual"), default="auto")
    parser.add_argument("--store", type=Path, help="local response-object store; defaults to store beside the SQLite file")
    parser.add_argument("--attempt-id", type=int, nargs="+", action="append", default=[])
    parser.add_argument("--started-after", help="inclusive Unix timestamp or ISO datetime with timezone")
    parser.add_argument("--started-before", help="exclusive Unix timestamp or ISO datetime with timezone")
    parser.add_argument("--all-attempts", action="store_true", help="explicitly audit the entire ledger")
    parser.add_argument("--max-response-bytes", type=int, default=MAX_RESPONSE)
    parser.add_argument("--out", type=Path, help="new report file; stdout when omitted")
    args = parser.parse_args(argv)
    try:
        result = audit(args.state, kind=args.kind, store=args.store,
            attempt_ids=[value for group in args.attempt_id for value in group], started_after=args.started_after,
            started_before=args.started_before, all_attempts=args.all_attempts, max_response_bytes=args.max_response_bytes)
    except SnapshotRequired as exc:
        parser.error(str(exc))
    if args.out is not None:
        with args.out.open("xb") as output:
            output.write(canonical(result))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
