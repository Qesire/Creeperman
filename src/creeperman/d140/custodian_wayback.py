"""Authenticated Internet Archive per-URL Wayback capture statements."""
from __future__ import annotations

import re
from urllib.parse import parse_qsl, urlsplit

from ..core import YEARS, timestamp_year, url_host
from . import custodian_ia_cdx, custodian_rules
from .common import decode, require

VERSION = "d140.ia-wayback.closest.v1"
_LOCATOR = "json:/archived_snapshots/closest"
_REPLAY = re.compile(r"https?://web[.]archive[.]org/web/([0-9]{14})/(https?://[^\s]+)")


def binding(source):
    parsed = urlsplit(source)
    require((parsed.scheme, parsed.netloc, parsed.path) == ("https", "archive.org", "/wayback/available")
            and not parsed.fragment and not any(c.isspace() for c in source), "unrecognized IA availability URL")
    pairs = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
    query = dict(pairs)
    require(len(query) == len(pairs) and set(query) == {"url", "timestamp"}
            and re.fullmatch(r"[0-9]{4,14}", query["timestamp"]),
            "different IA availability query")
    raw = query["url"]
    require(not any(c.isspace() for c in raw) and "@" not in urlsplit(raw).netloc, "invalid availability target")
    return url_host(raw), query


def _request(source, response):
    root, query = binding(source)
    require(response.get("url") == query["url"] and response.get("timestamp") == query["timestamp"],
            "different IA availability query")
    return root


def decisions(data, *, task, context, receipt, location, reviewer):
    """A resolved replay URL and its native timestamp bind the exact original.

    A request date, collection window, or HTTP success of the API cannot
    substitute for the target's timestamped snapshot with its own status.
    """
    custodian_rules._bound_data(data, task)
    require(task["format"] == "json" and receipt.get("http") == 200
            and receipt.get("url") == task["source_url"] and receipt.get("bytes") == len(data)
            and receipt.get("sha256") == task["input"]["sha256"], "wrong snapshot acquisition")
    payload = decode(data)
    subject = _request(task["source_url"], payload)
    group = payload.get("archived_snapshots")
    require(isinstance(group, dict), "missing archived snapshots")
    closest = group.get("closest")
    if not closest:
        return
    require(isinstance(closest, dict) and closest.get("available") is True
            and closest.get("status") == "200" and isinstance(closest.get("url"), str),
            "missing successful Wayback capture")
    replay = _REPLAY.fullmatch(closest["url"])
    require(replay and replay[1] == closest.get("timestamp"), "snapshot timestamp and URL differ")
    stamp, original = replay.groups()
    year, hostname = timestamp_year(stamp), url_host(original)
    require("@" not in urlsplit(original).netloc and custodian_ia_cdx._subject(subject, "exact", hostname),
            "foreign capture subject")
    if year not in YEARS:
        return
    semantics = "wayback_closest_capture_timestamp"
    rule = dict(profile="custodian_record", id=VERSION, reviewer=reviewer, record_kind=VERSION,
                reason="Wayback closest snapshot with explicit HTTP status, original web URL and matching capture UTC",
                source_url=task["source_url"], input_sha256=receipt["sha256"], statuses=["200"],
                date_locator=_LOCATOR + "/timestamp", year_semantics=semantics, date_semantics=semantics)
    row = dict(hostname=hostname, kind=VERSION, observed_year=year, original_url=original,
               capture_timestamp=stamp, capture_status=closest["status"], record_locator=_LOCATOR,
               date_semantics=semantics, year_evidence_for_target=True, source_sha256=receipt["sha256"],
               field_provenance={"snapshot_url": closest["url"], "timestamp": _LOCATOR + "/timestamp",
                                 "subject": _LOCATOR + "/url", "status": _LOCATOR + "/status"})
    result = custodian_rules._review(task, row, 1, context, [rule], location, receipt,
                                     projection={**task, "format": "observations"})
    if result:
        yield result
