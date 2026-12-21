"""Replay retained public IA CDX rows using each returned original hostname."""
from __future__ import annotations

import json
import re
from urllib.parse import parse_qsl, urlsplit

from ..core import YEARS, timestamp_year, url_host
from ..evidence_profiles import CAPTURE_AUTO_PROFILE, capture_predicates
from . import custodian_rules
from .common import require

VERSION = "d140.ia-cdx.original.v1"
_REQUIRED = {"timestamp", "original", "statuscode", "mimetype", "digest", "length"}
_OPTIONAL = {"urlkey", "offset", "filename", "redirect", "robotflags"}
_KEYS = {"url", "from", "to", "output", "fl", "limit", "filter", "matchType", "collapse", "page", "pageSize"}


def _binding(url):
    parsed = urlsplit(url)
    require((parsed.scheme, parsed.netloc, parsed.path) == ("https", "web.archive.org", "/cdx/search/cdx")
            and not parsed.fragment and not any(c.isspace() for c in url), "unrecognized IA CDX URL")
    fields = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
    query = {}
    for k, v in fields:
        require(k in _KEYS and v and (k not in query or k in {"filter", "collapse"}), "foreign CDX query field")
        query[k] = v
    require(query.get("output") == "json" and query.get("url"), "expected JSON CDX query")
    for key in ("from", "to"):
        require(re.fullmatch(r"[0-9]{4,14}", query.get(key, "")), "missing CDX year bounds")
    start, end = int(query["from"][:4]), int(query["to"][:4])
    require(start <= end and any(start <= y <= end for y in YEARS), "outside core CDX years")
    target = query["url"].removesuffix("*")
    if "://" not in target:
        target = "http://" + target
    link = urlsplit(target)
    require(not any(c.isspace() for c in target) and "@" not in link.netloc, "invalid CDX target")
    domain = link.netloc.startswith("*.")
    if domain:
        target = link._replace(netloc=link.netloc[2:]).geturl()
    root = url_host(target)
    mode = query.get("matchType", "domain" if domain else "exact")
    require(mode in {"domain", "prefix", "host", "exact"}, "unknown CDX search mode")
    return root, mode, query


def _subject(root, mode, actual):
    # The CDX search may coalesce bare and www. Only the returned URL certifies a key.
    if actual == root or actual == "www." + root or root == "www." + actual:
        return True
    return mode == "domain" and actual.endswith("." + root)


def decisions(data, *, task, context, receipt, location, reviewer):
    """Use explicit capture rows. A query target is not a captured hostname."""
    custodian_rules._bound_data(data, task)
    require(task["format"] == "cdx" and receipt.get("http") == 200
            and receipt.get("url") == task["source_url"] and receipt.get("bytes") == len(data)
            and receipt.get("sha256") == task["input"]["sha256"], "wrong CDX acquisition")
    root, mode, query = _binding(task["source_url"])
    rows = json.loads(data.decode("utf-8"))
    require(isinstance(rows, list) and rows and isinstance(rows[0], list), "missing CDX field names")
    names = rows[0]
    require(all(isinstance(name, str) for name in names)
            and len(set(names)) == len(names) and _REQUIRED <= set(names) <= _REQUIRED | _OPTIONAL
            and ("fl" not in query or query["fl"].split(",") == names), "invalid CDX header")
    rule = dict(profile="capture_index", id=VERSION, reviewer=reviewer,
                reason="Public IA CDX row with timestamp, exact returned web URL, HTTP 200 HTML and digest",
                source_url=task["source_url"], input_sha256=receipt["sha256"], statuses=[200],
                mimetypes=["text/html"], date_locator="CDX JSON row.timestamp", date_semantics="archive_capture_timestamp")
    seen = set()
    for ordinal, values in enumerate(rows[1:], 1):
        require(isinstance(values, list) and len(values) == len(names)
                and all(isinstance(v, str) for v in values), "incomplete CDX JSON row")
        fields = dict(zip(names, values, strict=True))
        raw, timestamp = fields["original"], fields["timestamp"]
        if (not re.fullmatch(r"[0-9]{14}", timestamp) or not re.fullmatch(r"[0-9]{1,20}", fields["length"])
                or not int(fields["length"]) or any(c.isspace() for c in raw)):
            continue
        try:
            subject = urlsplit(raw)
            if subject.scheme not in {"http", "https"} or "@" in subject.netloc:
                continue
            hostname = url_host(raw)
            year = timestamp_year(timestamp)
        except (ValueError, TypeError):
            continue
        key = hostname, year
        if (key in seen or year not in YEARS or not _subject(root, mode, hostname)
                or timestamp[:len(query["from"])] < query["from"] or timestamp[:len(query["to"])] > query["to"]):
            continue
        record = dict(hostname=hostname, kind="capture_index_hint", observed_year=year,
                      original_url=raw, index_format="cdx", capture_timestamp=timestamp,
                      capture_mimetype=fields["mimetype"], capture_status=fields["statuscode"],
                      index_record=fields, year_evidence_for_target=True,
                      archive_filename=fields.get("filename"), source_sha256=receipt["sha256"],
                      date_semantics="archive_capture_timestamp", record_locator="cdx-json:/" + str(ordinal),
                      position=["json_array", ordinal])
        if capture_predicates(record, profile=CAPTURE_AUTO_PROFILE)["status"] != "satisfied":
            continue
        decision = custodian_rules.retained_decision(
            task=task, record=record, line=ordinal, context=context, rules=[rule], location=location, receipt=receipt)
        if decision:
            seen.add(key)
            yield decision
