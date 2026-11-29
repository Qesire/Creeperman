"""Typed time claims shared by discovery adapters and the RSI program task.

This module interprets dates; it never qualifies a website or awards EED.
Source authenticity, exact target identity, response/content qualification and
the competition's directory rules remain the responsibility of the verifier.
The standalone ``transform(record)`` interface is deliberately stdlib-only.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from functools import lru_cache
import json
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

SCHEMA = "temporal-claims-v1"
KINDS = frozenset(("warc", "webkb", "replay", "directory", "reference"))
# Field names deliberately distinguish the origin response from the connection
# used to recover it, and the current observation from a reused payload.
FIELDS = (
    ("warc_date", "record_creation", "warc"),
    ("http_date", "origin_response_message", "http"),
    ("last_modified", "origin_content_modified", "http"),
    ("memento_datetime", "returned_archival_state", "http"),
    ("requested_timestamp", "requested_archival_state", "cdx"),
    ("cdx_timestamp", "indexed_capture", "cdx"),
    ("generated_at", "publisher_edition", "edition"),
    ("referred_payload_date", "reused_payload_observation", "warc"),
    ("retrieved_at", "recovery_connection", "iso"),
)
ASCTIME = re.compile(r"[A-Z][a-z]{2} [A-Z][a-z]{2} {1,2}[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2} [0-9]{4}\Z")


def header_value(headers, name):
    """Preserve repeated headers instead of silently choosing a date."""
    values = [value for key, value in headers if key.lower() == name.lower()]
    return values[0] if len(values) == 1 else (values or None)


@lru_cache(maxsize=8192)
def _date(raw: str, syntax: str):
    """Return normalized value, actual precision and calendar year, or fail.

    RFC 1945's asctime HTTP-date has implicit GMT. Other timezone-free
    timestamps are unresolved. A publication year/month/day stays at its
    stated precision; it is never turned into an invented midnight capture.
    """
    if syntax in ("edition", "warc") and re.fullmatch(r"[0-9]{4}(?:-[0-9]{2}(?:-[0-9]{2})?)?", raw):
        pattern = {4: "%Y", 7: "%Y-%m", 10: "%Y-%m-%d"}[len(raw)]
        dt = datetime.strptime(raw, pattern)
        return raw, {4: "year", 7: "month", 10: "day"}[len(raw)], dt.year
    if syntax == "cdx":
        if not re.fullmatch(r"[0-9]{14}", raw):
            raise ValueError("capture timestamp must have fourteen digits")
        dt = datetime.strptime(raw, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    elif syntax == "http":
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None and ASCTIME.fullmatch(raw):
            dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("timestamp has no timezone")
    dt = dt.astimezone(timezone.utc)
    if syntax in ("iso", "warc", "edition"):
        fraction = re.search(r"[T ][0-9]{2}:[0-9]{2}:[0-9]{2}\.([0-9]+)", raw)
        if fraction:
            digits = fraction.group(1)
            if len(digits) > 9:
                raise ValueError("timestamp precision exceeds WARC's nine decimal digits")
            return (dt.strftime("%Y-%m-%dT%H:%M:%S") + "." + digits + "Z",
                    "fractional_second_" + str(len(digits)), dt.year)
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(?:Z|[+-][0-9]{2}:[0-9]{2})", raw):
            return dt.strftime("%Y-%m-%dT%H:%MZ"), "minute", dt.year
    value = dt.isoformat().replace("+00:00", "Z")
    return value, "microsecond" if dt.microsecond else "second", dt.year


def transform(record: dict) -> dict:
    """Interpret a source record without inheriting dates across subjects.

    ``observation_year`` is the selected event/edition year, NOT a verified
    website-year. ``clue_year`` retains collection/reference context. Each raw
    field and its meaning survives even when it cannot support that selection.
    """
    if (not isinstance(record, dict) or not isinstance(record.get("source_kind"), str)
            or record["source_kind"] not in KINDS):
        raise ValueError("unknown temporal source kind")
    kind = record["source_kind"]
    original = record.get("original_url")
    issues = set()
    try:
        parsed_url = urlsplit(original)
        hostname = parsed_url.hostname
        if parsed_url.scheme not in ("http", "https") or not hostname:
            raise ValueError("missing original URL")
    except (ValueError, TypeError, AttributeError):
        hostname = None
        issues.add("original_identity_unresolved")
    claims = []
    valid = {}
    for field, semantics, syntax in FIELDS:
        raw = record.get(field)
        if raw is None:
            continue
        claim = {"field": field, "raw": raw, "semantics": semantics,
                 "normalized": None, "precision": None, "year": None,
                 "status": "invalid"}
        try:
            if not isinstance(raw, str) or not raw.strip():
                raise ValueError("date must be a nonempty raw string")
            value, precision, year = _date(raw.strip(), syntax)
            claim.update(normalized=value, precision=precision, year=year, status="parsed")
            valid[field] = claim
        except (ValueError, TypeError, OverflowError, AttributeError):
            issues.add("invalid_" + field)
        claims.append(claim)
    for field, semantics in (("collection_year", "collection_context"),
                             ("source_observed_year", "reference_carrier_context")):
        raw = record.get(field)
        if raw is None:
            continue
        ok = type(raw) is int and 1 <= raw <= 9999
        claim = {"field": field, "raw": raw, "semantics": semantics,
                 "normalized": str(raw) if ok else None,
                 "precision": "year" if ok else None,
                 "year": raw if ok else None, "status": "parsed" if ok else "invalid"}
        claims.append(claim)
        if ok:
            valid[field] = claim
        else:
            issues.add("invalid_" + field)

    basis = None
    clue_year = None
    role = "unresolved"
    if kind == "warc":
        if record.get("record_type") in ("response", "revisit"):
            if "warc_date" in valid:
                basis, role = "warc_date", "capture_observation"
        else:
            role = "container_event"
            issues.add("record_type_does_not_bind_target_capture")
    elif kind == "webkb":
        if "collection_year" in valid:
            clue_year = valid["collection_year"]["year"]
            role = "collection_context"
        if "http_date" in valid:
            basis, role = "http_date", "response_message"
    elif kind == "replay":
        if "memento_datetime" in valid:
            basis, role = "memento_datetime", "capture_observation"
            actual = valid[basis]["normalized"]
            for field in ("requested_timestamp", "cdx_timestamp"):
                if field in valid and valid[field]["normalized"] != actual:
                    issues.add(field + "_differs_from_returned_capture")
        elif "cdx_timestamp" in valid:
            clue_year = valid["cdx_timestamp"]["year"]
    elif kind == "directory":
        if "generated_at" in valid:
            basis, role = "generated_at", "directory_edition"
        if "collection_year" in valid:
            clue_year = valid["collection_year"]["year"]
    else:
        role = "reference_context"
        if "source_observed_year" in valid:
            clue_year = valid["source_observed_year"]["year"]

    # A useful date with no original identity is still preserved as a claim,
    # but cannot bind a subject's year.
    if hostname is None:
        basis = None
        role = "unresolved"
    if record.get("header_complete") is False:
        issues.add("incomplete_header")
        basis = None
        role = "unresolved"
    year = valid[basis]["year"] if basis else None
    return {"schema": SCHEMA, "subject_url": original, "subject_hostname": hostname,
            "observation_year": year, "clue_year": clue_year,
            "basis": basis, "role": role, "claims": claims,
            "issues": sorted(issues), "qualification": "not_evaluated"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="raw temporal envelopes as JSONL")
    parser.add_argument("output", type=Path, help="typed claims as JSONL; must not exist")
    args = parser.parse_args(argv)
    count = 0
    with args.input.open(encoding="utf-8") as source, args.output.open("x", encoding="utf-8") as out:
        for line in source:
            if not line.strip():
                continue
            row = json.loads(line)
            result = transform(row)
            # Locators and original object digests are copied, never invented.
            for key in ("locator", "source_sha256", "source_profile"):
                if key in row:
                    result[key] = row[key]
            out.write(json.dumps(result, sort_keys=True, ensure_ascii=False) + "\n")
            count += 1
    print(json.dumps({"records": count, "schema": SCHEMA,
                      "scope": "time interpretation only; no website qualification or EED"}), file=sys.stderr)


if __name__ == "__main__":
    main()
