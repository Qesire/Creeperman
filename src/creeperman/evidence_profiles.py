"""Shared deterministic predicates for explicitly named evidence profiles.

These predicates evaluate observed facts. Source authority and retained-record
verification remain with the caller; B/A membership and scoring stay separate.
"""
from __future__ import annotations

import re

from .core import timestamp_year, url_host

CAPTURE_AUTO_PROFILE = "capture_auto_v1"
CAPTURE_INDEX_PROFILE = "capture_index_v1"


def capture_predicates(record, *, profile=CAPTURE_INDEX_PROFILE, statuses=None, mimetypes=None):
    """Check exact subject/year and web-response facts without granting trust.

    The strict auto profile intentionally requires an unparameterized HTML
    MIME value and a CDX digest. Explicit index rules may approve other MIME
    values/statuses; every entry point uses this same implementation.
    """
    if profile not in (CAPTURE_INDEX_PROFILE, CAPTURE_AUTO_PROFILE):
        raise ValueError("unknown capture predicate profile")
    strict = profile == CAPTURE_AUTO_PROFILE
    checks = []

    def check(name, state, reason=None):
        checks.append({"predicate": name, "state": state, **({"reason": reason} if reason else {})})

    hostname = record.get("hostname")
    year = record.get("observed_year") if record.get("observed_year") is not None else record.get("year")
    original = record.get("original_url")
    if not original:
        check("exact_subject", "missing", "original_url_required")
    else:
        try:
            matched = url_host(original) == hostname
        except (ValueError, TypeError, AttributeError):
            matched = False
        check("exact_subject", "satisfied" if matched else "conflict", None if matched else "exact_hostname_mismatch")
    stamp = record.get("capture_timestamp") or record.get("timestamp")
    if (record.get("year") is not None and record.get("observed_year") is not None
            and (type(record["year"]) is not int or type(record["observed_year"]) is not int
                 or record["year"] != record["observed_year"])):
        check("capture_year", "conflict", "capture_year_fields_conflict")
    elif not stamp or year is None:
        check("capture_year", "missing", "capture_timestamp_or_year_required")
    else:
        try:
            matched = type(year) is int and timestamp_year(stamp) == year
            if record.get("timestamp") and record.get("capture_timestamp"):
                matched = matched and timestamp_year(record["timestamp"]) == year
        except (ValueError, TypeError, AttributeError):
            matched = False
        check("capture_year", "satisfied" if matched else "conflict", None if matched else "capture_year_mismatch")
    raw_status = record.get("capture_status")
    if raw_status is None:
        check("web_status", "missing", "capture_status_required")
    else:
        # Never truncate a fractional status or coerce bool to an integer.
        if type(raw_status) is int:
            status = raw_status
        elif isinstance(raw_status, str) and re.fullmatch(r"[0-9]{3}", raw_status.strip()):
            status = int(raw_status)
        elif type(raw_status) is float and raw_status.is_integer():
            status = int(raw_status)
        else:
            status = None
        matched = str(raw_status) == "200" if strict else status in (statuses if statuses is not None else [200])
        check("web_status", "satisfied" if matched else "not_applicable", None if matched else "status_outside_profile")
    raw_mime = record.get("capture_mimetype")
    if not isinstance(raw_mime, str) or not raw_mime.strip():
        check("web_mimetype", "missing", "capture_mimetype_required")
    else:
        mime = raw_mime.split(";", 1)[0].strip().lower()
        matched = raw_mime == "text/html" if strict else mime in (
            mimetypes if mimetypes is not None else ["text/html", "application/xhtml+xml"])
        check("web_mimetype", "satisfied" if matched else "not_applicable", None if matched else "mimetype_outside_profile")
    if strict:
        index = record.get("index_record")
        digest = index.get("digest") if isinstance(index, dict) else None
        check("index_digest", "satisfied" if isinstance(digest, str) and re.fullmatch(r"[A-Z2-7]{32}", digest)
              else "missing", None if isinstance(digest, str) and re.fullmatch(r"[A-Z2-7]{32}", digest)
              else "verified_index_digest_required")
    states = {item["state"] for item in checks}
    status = next((value for value in ("conflict", "missing", "not_applicable") if value in states), "satisfied")
    return {"profile_id": profile, "status": status, "predicates": checks,
            "missing_facts": [item["reason"] for item in checks if item["state"] == "missing"],
            "conflicts": [item["reason"] for item in checks if item["state"] == "conflict"]}
