"""Exact returned URLs in retained all-response Internet Archive CDX pages."""
from __future__ import annotations

import json
import re
from urllib.parse import parse_qsl, urlencode, urlsplit

from ..core import YEARS, timestamp_year, url_host
from . import annual_awards, custodian_ia_cdx, custodian_rules
from .common import require

VERSION = "d140.ia-cdx.response.v1"
_REQUIRED = {"timestamp", "original", "statuscode", "mimetype", "digest"}


def binding(source):
    # Legacy CDX requests sometimes requested a cursor and omitted length.
    # Normalize the transport flag solely for validating common query fields.
    # Keep the authenticated URL, bytes, row ordinals and header unchanged.
    parts = urlsplit(source)
    require(not any(c.isspace() for c in source), "invalid CDX URL")
    pairs = parse_qsl(parts.query, keep_blank_values=True, strict_parsing=True)
    cursor = [v for k, v in pairs if k == "showResumeKey"]
    require(cursor in ([], ["true"], ["false"]), "invalid CDX cursor mode")
    normalized = parts._replace(query=urlencode([(k, v) for k, v in pairs if k != "showResumeKey"]))
    return (*custodian_ia_cdx._binding(normalized.geturl()), cursor)


def _table(data, source):
    root, mode, query, cursor = binding(source)
    rows = json.loads(data.decode("utf-8"))
    require(isinstance(rows, list) and rows and isinstance(rows[0], list), "missing CDX header")
    names = rows[0]
    require(all(isinstance(v, str) for v in names) and len(set(names)) == len(names)
            and _REQUIRED <= set(names) <= custodian_ia_cdx._REQUIRED | custodian_ia_cdx._OPTIONAL
            and ("fl" not in query or names == query["fl"].split(",")), "different CDX response columns")
    if len(rows) >= 3 and rows[-2] == []:
        key = rows[-1]
        require(cursor == ["true"] and isinstance(key, list) and len(key) == 1
                and isinstance(key[0], str) and key[0], "invalid CDX cursor")
        del rows[-2:]
    return root, mode, query, names, rows


def _observations(data, source):
    root, mode, query, names, rows = _table(data, source)
    # A retained page establishes only its positive observations. A cursor or
    # a capped search cannot certify a negative or completion of a whole year.
    best = {}
    for ordinal, values in enumerate(rows[1:], 1):
        require(isinstance(values, list) and len(values) == len(names)
                and all(isinstance(v, str) for v in values), "invalid CDX response row")
        fields = dict(zip(names, values, strict=True))
        original, stamp = fields["original"], fields["timestamp"]
        try:
            if any(c.isspace() for c in original) or "@" in urlsplit(original).netloc:
                continue
            hostname, year = url_host(original), timestamp_year(stamp)
        except (ValueError, TypeError):
            continue
        if (year not in YEARS or not custodian_ia_cdx._subject(root, mode, hostname)
                or stamp[:len(query["from"])] < query["from"] or stamp[:len(query["to"])] > query["to"]):
            continue
        length = fields.get("length", "")
        if (length not in ("", "-") and not re.fullmatch(r"[0-9]{1,20}", length)
                or fields["digest"] not in {"", "-"} and not re.fullmatch(r"[A-Z2-7]{32}", fields["digest"])):
            continue
        rank = annual_awards._rank({**fields, "length": length})
        key = hostname, year
        if rank is not None and (key not in best or best[key][0] > rank):
            best[key] = rank, ordinal, fields
    return best


def decisions(data, *, task, context, receipt, location, reviewer):
    """Preserve the historical HTTP outcome. Never follow or credit a redirect target."""
    custodian_rules._bound_data(data, task)
    require(task["format"] == "cdx" and receipt.get("http") == 200
            and receipt.get("url") == task["source_url"] and receipt.get("bytes") == len(data)
            and receipt.get("sha256") == task["input"]["sha256"], "wrong CDX acquisition")
    for (hostname, year), (rank, ordinal, fields) in _observations(data, task["source_url"]).items():
        semantics = "archive_capture_timestamp"
        locator = "cdx-json:/" + str(ordinal)
        outcome = fields["statuscode"]
        rule = dict(profile="custodian_record", id=VERSION, reviewer=reviewer, record_kind=VERSION,
                    reason="IA CDX record on the exact original URL and year. Native response outcome preserved.",
                    source_url=task["source_url"], input_sha256=receipt["sha256"],
                    statuses=[outcome], date_locator=locator + "/timestamp",
                    year_semantics=semantics, date_semantics=semantics)
        row = dict(hostname=hostname, kind=VERSION, observed_year=year, original_url=fields["original"],
                   capture_timestamp=fields["timestamp"], capture_status=outcome,
                   capture_mimetype=fields["mimetype"], record_locator=locator,
                   index_format="cdx", position=["json_array", ordinal], date_semantics=semantics,
                   year_evidence_for_target=True, source_sha256=receipt["sha256"],
                   field_provenance={"index_record": fields, "ordinal": ordinal, "response_rank": rank})
        result = custodian_rules._review(task, row, ordinal, context, [rule], location, receipt,
                                         projection={**task, "format": "observations"})
        if result:
            yield result
