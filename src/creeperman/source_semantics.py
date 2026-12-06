"""Publisher temporal claims used for acquisition, never record qualification.

DataCite separates Collected, Coverage and Issued; DCAT/schema.org temporal
coverage applies to the described dataset or distribution. Keep those roles
and their locators instead of turning a metadata year into an observation date.
ISO date endpoints use Python's calendar validation. Unparsed or conflicting
claims remain visible and do not close an unexamined source.
"""
from __future__ import annotations

from datetime import date, datetime
import html
import re

SCHEMA = "source-acquisition-semantics-v2"
CORE_START, CORE_END = 1996, 2001
TARGET_ROLES = frozenset(("capture", "collected", "content_coverage", "edition"))
_TARGET_ROLES = TARGET_ROLES
_TYPES = {
    "collected": "collected", "coverage": "content_coverage", "issued": "publication",
    "available": "publication", "created": "created", "updated": "modified",
    "accepted": "catalog_registered", "submitted": "catalog_submitted",
    "copyrighted": "copyright", "valid": "validity", "withdrawn": "withdrawn", "edition": "edition",
}
_YEAR = r"(?:[12][0-9]{3})"
_YEARS = re.compile(r"(?<![0-9])(" + _YEAR + r")(?![0-9])")
_RANGE = re.compile(
    r"(?<![0-9])(" + _YEAR + r")\s*(?:[-–—/]|to|through|until)\s*(" + _YEAR + r")(?![0-9])",
    re.I)
_BETWEEN_RANGE = re.compile(r"\bbetween\s+(" + _YEAR + r")\s+and\s+(" + _YEAR + r")(?![0-9])", re.I)
_ENUMERATED_YEAR = re.compile(r"^\s*(?:,\s*(?:(?:and|or)\s+)?|(?:and|or)\s+|&\s*)" + _YEAR + r"\b", re.I)
_ROLE_CUES = (
    ("reference", re.compile(r"\b(?:references?|cites?|citations?|discuss(?:es|ing)?|about)\b", re.I)),
    ("publication", re.compile(r"\b(?:publish(?:ed|ing)?|publication|releas(?:ed|e)|issued|"
                               r"upload(?:ed|ing)?|deposit(?:ed|ing)?|digitis(?:ed|ation)|digitiz(?:ed|ation))\b", re.I)),
    ("carrier_or_member", re.compile(r"\b(?:scan(?:ned|ning)?|sav(?:ed|ing)|cop(?:ied|ying))\b", re.I)),
    ("modified", re.compile(r"\b(?:modif(?:ied|ication)|updat(?:ed|ing|e))\b", re.I)),
    ("created", re.compile(r"\b(?:creat(?:ed|ion)|packag(?:ed|ing))\b", re.I)),
    ("collected", re.compile(r"\b(?:collected|collecting|collection dates?)\b", re.I)),
    ("capture", re.compile(r"\b(?:captur(?:ed|es?|ing)|crawl(?:ed|s|ing)?|harvest(?:ed|s|ing)?|archived (?:websites?|pages)|snapshots?|measurements?|reachability|probes?|sampled)\b", re.I)),
    ("content_coverage", re.compile(r"\b(?:temporal coverage|coverage|covers?|covering|spans?)\b", re.I)),
)
_ARCHIVAL = re.compile(
    r"\b(?:web[ -](?:archives?|crawls?|collections?|director(?:y|ies))|archived websites?|"
    r"internet director(?:y|ies)|WARC|CDXJ?|archive collection|archival collection)\b",
    re.I)
_CARRIER = re.compile(r"\b(?:edition|volume|CD[- ]?ROM|ISO|internet directory|web directory|yellow pages)\b", re.I)
_EDITION_BEFORE = re.compile(r"\b(?:edition|volume)\s*(?:(?:from|of)\s*)?$", re.I)
_EDITION_AFTER = re.compile(r"^\s*(?:edition|volume)\b", re.I)
_NEGATED = re.compile(r"\b(?:not|never|without|no)\b", re.I)
_PARTIAL = re.compile(r"\b(?:some|examples?|for instance|such as|subset|samples?|among|selected records?|selected captures?)\b", re.I)
_UNKNOWN_COVERAGE = re.compile(
    r"\b(?:capture dates?|captures?|crawl dates?|crawls?|collection dates?|coverage)\b.{0,60}"
    r"\b(?:unknown|undated|unavailable|not known|not specified)\b|"
    r"\b(?:unknown|undated)\b.{0,60}\b(?:captures?|crawls?|collection dates?|coverage)\b", re.I)


def _endpoint(value):
    """Return a calendar-valid ISO endpoint's year, or None for an open bound."""
    if isinstance(value, dict):
        value = value.get("@value", value.get("value"))
    if value is None or str(value).strip() in ("", ".."):
        return None
    value = str(value).strip()
    if re.fullmatch(r"[0-9]{4}", value):
        return date(int(value), 1, 1).year
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}", value):
        return date(int(value[:4]), int(value[5:]), 1).year
    return (datetime.fromisoformat(value.replace("Z", "+00:00")).year
            if "T" in value or " " in value else date.fromisoformat(value).year)


def _interval(value):
    if isinstance(value, dict):
        start = value.get("startDate", value.get("dcat:startDate"))
        end = value.get("endDate", value.get("dcat:endDate"))
        if start is None and end is None:
            nested = value.get("@value", value.get("value"))
            return _interval(nested) if nested is not None else (None, None, False)
        pair = start, end
    elif isinstance(value, (str, int)) and not isinstance(value, bool):
        raw = str(value).strip()
        if "/" in raw:
            parts = raw.split("/")
            if len(parts) != 2:
                return None, None, False
            pair = parts
        else:
            span = _RANGE.fullmatch(raw)
            pair = span.groups() if span else (raw, raw)
    else:
        return None, None, False
    try:
        start, end = map(_endpoint, pair)
    except (ValueError, TypeError, OverflowError):
        return None, None, False
    return start, end, (start is not None or end is not None) and not (
        start is not None and end is not None and start > end)


def _scope(record):
    explicit = record.get("temporal_scope")
    if explicit in ("collection", "edition", "file", "member", "record"):
        return explicit
    if record.get("kind") == "collection_record":
        return "collection"
    if record.get("kind") in ("file_descriptor", "file_locator_hint"):
        return "file"
    return "edition"


def _assertion(record, field, value, role, *, method, parsed=None):
    start, end, valid = _interval(value) if parsed is None else parsed
    base = str(record.get("metadata_locator") or record.get("source_locator") or record.get("identity") or record.get("url") or "")
    return {
        "time_role": role, "applies_to": _scope(record),
        "subject": str(record.get("identity") or record.get("url") or ""),
        "subject_url": str(record.get("url") or record.get("source_url") or ""),
        "source_field": field, "source_locator": (base + ":" if base else "") + field,
        "raw_value": value, "start_year": start, "end_year": end,
        "extraction_method": method,
        "verification_state": "publisher_claim" if valid else "unresolved",
    }


def _text_assertions(record, field, text):
    text = html.unescape(re.sub(r"<[^<>]*>", " ", str(text)))
    for clause in re.finditer(r"[^.!?;\n]+", text):
        content = clause[0]
        if _UNKNOWN_COVERAGE.search(content):
            yield _assertion(record, f"{field}[{clause.start()}:{clause.end()}]", content.strip(),
                             "content_coverage", method="contextual_text", parsed=(None, None, False))
        occupied = []
        matches = [(m.start(1), m.end(2), (int(m[1]), int(m[2]), int(m[1]) <= int(m[2])))
                   for pattern in (_RANGE, _BETWEEN_RANGE) for m in pattern.finditer(content)]
        occupied.extend((start, end) for start, end, _ in matches)
        matches += [(m.start(), m.end(), (int(m[1]), int(m[1]), True))
                    for m in _YEARS.finditer(content)
                    if not any(start <= m.start() < end for start, end in occupied)]
        for start, end, parsed in sorted(matches):
            # The nearest cue, not an earlier publication verb in the sentence.
            before = content[max(0, start - 100):start]
            cues = [(m.end(), role, m.start()) for role, pattern in _ROLE_CUES for m in pattern.finditer(before)]
            if cues:
                _, role, cue_start = max(cues, key=lambda item: item[0])
                # "Uploaded in 2026, edition 1998" names two different events.
                # An immediately attached edition year is stronger than an
                # earlier carrier/publication verb, but a reference remains a
                # reference even when it names an edition explicitly.
                edition = _EDITION_BEFORE.search(before)
                if (role in ("publication", "carrier_or_member", "modified", "created")
                        and (edition or _EDITION_AFTER.match(content[end:]))):
                    role, cue_start = "edition", edition.start() if edition else max(0, len(before) - 50)
                ambiguous = bool(_NEGATED.search(before[max(0, cue_start - 50):]))
            elif _ARCHIVAL.search(content) and end - start > 4:
                role, ambiguous = "content_coverage", bool(_NEGATED.search(content[:start]))
            elif _CARRIER.search(content):
                role, ambiguous = "edition", bool(_NEGATED.search(content[:start]))
            else:
                continue
            if role in _TARGET_ROLES and _PARTIAL.search(content[:end]):
                # Dates of examples/subsets do not establish the exhaustive
                # interval of a collection. Keep the publisher's words, while
                # preventing a partial example from closing a whole source.
                ambiguous = True
            if role in _TARGET_ROLES and start == end - 4:
                if (re.search(r"\b(?:from|since)\s*$", before, re.I)
                        and not _ENUMERATED_YEAR.match(content[end:])):
                    parsed = parsed[0], None, parsed[2]
                elif re.search(r"\b(?:until|before|through)\s*$", before, re.I):
                    parsed = None, parsed[1], parsed[2]
            if ambiguous:
                parsed = parsed[0], parsed[1], False
            yield _assertion(record, f"{field}[{clause.start()+start}:{clause.start()+end}]",
                             content.strip(), role, method="contextual_text", parsed=parsed)


def _metadata_text(value, field):
    if isinstance(value, str):
        yield field, value
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _metadata_text(item, f"{field}[{index}]")
    elif isinstance(value, dict):
        for key in ("title", "description", "@value"):
            if key in value:
                yield from _metadata_text(value[key], field + "." + key)
                break


def _own_assertions(record):
    dates = record.get("date_fields") or record.get("dateFields") or []
    if isinstance(dates, dict):
        dates = [dates]
    if isinstance(dates, list):
        for index, entry in enumerate(dates):
            if not isinstance(entry, dict):
                continue
            # Zenodo exposes intervals as start/end/type, while DataCite
            # uses date/dateType. Preserve the native object and its locator;
            # publication, validity and file handling dates remain non-target.
            native = "dateType" not in entry and "date" not in entry and any(
                key in entry for key in ("start", "end", "type"))
            kind = str(entry.get("type" if native else "dateType") or "").casefold()
            role = _TYPES.get(kind, "unknown")
            item = (_assertion(record, f"date_fields[{index}]", entry, role,
                               method="structured_metadata", parsed=_interval({
                                   "startDate": entry.get("start"), "endDate": entry.get("end")}))
                    if native else _assertion(record, f"date_fields[{index}].date", entry.get("date"), role,
                                               method="structured_metadata"))
            information = entry.get("description" if native else "dateInformation")
            if information:
                item["date_information"] = str(information)
            yield item
    for field in ("temporalCoverage", "dcterms:temporal", "temporal_coverage"):
        if field in record and record[field] is not None:
            values = record[field] if isinstance(record[field], list) else [record[field]]
            for index, value in enumerate(values):
                yield _assertion(record, f"{field}[{index}]", value, "content_coverage",
                                 method="structured_metadata")
    if any(key in record for key in ("startDate", "endDate", "dcat:startDate", "dcat:endDate")):
        value = {key: record[key] for key in ("startDate", "endDate", "dcat:startDate", "dcat:endDate") if key in record}
        yield _assertion(record, "temporal_bounds", value, "content_coverage", method="structured_metadata")
    for field, role in (("metadata_date", "publication"), ("datePublished", "publication"),
                        ("publicationYear", "publication"), ("metadata_modified", "modified"),
                        ("metadata_mtime", "carrier_or_member")):
        if record.get(field) is not None:
            yield _assertion(record, field, record[field], role, method="structured_metadata")
    for field in ("title", "description", "item_context"):
        raw_field = "title_fields" if field == "title" and record.get("title_fields") else field
        for locator, text in _metadata_text(record.get(raw_field), raw_field):
            # Provider file adapters often duplicate a basename as the title.
            # Its digits describe a name, not a separately asserted capture or
            # edition date. Keep the filename for identity/parser selection.
            if (field == "title" and record.get("kind") == "file_descriptor"
                    and isinstance(record.get("file_name"), str)
                    and text.strip() == record["file_name"].strip()):
                continue
            yield from _text_assertions(record, locator, text)


def _relation(assertion):
    if assertion["verification_state"] != "publisher_claim":
        return "unknown"
    start, end = assertion["start_year"], assertion["end_year"]
    if start is not None and start > CORE_END:
        return "after"
    if end is not None and end < CORE_START:
        return "before"
    if start is not None and end is not None:
        return "overlap"
    return "unknown"


def catalog_binding(record, catalog):
    """Bind a catalog's range only to one of its actual described files.

    A file descriptor emitted by a provider's file list carries its record ID.
    Typed dataset downloads carry that same ID and their explicit relation.
    A cited URL, ordinary HTML link or different record never inherits a date.
    """
    if (not isinstance(catalog, dict) or record.get("kind") != "file_descriptor"
            or catalog.get("kind") not in ("collection_record", "dataset_record", "scholarly_record")
            or not record.get("record_id") or record["record_id"] != catalog.get("identity")
            or record.get("metadata_relation") not in (None, "distribution_download", "collection_member", "archive_member")
            or record.get("provider") and catalog.get("provider") and record["provider"] != catalog["provider"]):
        return None
    return {"subject": str(catalog.get("identity") or catalog.get("url") or ""),
            "subject_url": str(catalog.get("url") or ""),
            "target_subject": str(record.get("identity") or record.get("url") or ""),
            "target_url": str(record.get("url") or ""),
            "record_id": record["record_id"],
            "relation": record.get("metadata_relation") or "catalog_file"}


def describe(record, *, catalog=None):
    """Normalize claims and acquisition relevance for this object.

    A file's own capture/coverage claims take precedence over a parent series'
    broad range. Inherited claims retain their subject/scope and do not become
    file records or evidence. The summary is a publisher-based scheduling hint;
    neither overlap nor core_years means an observed or qualified key.
    """
    assertions = list(_own_assertions(record))
    own_relevant = [item for item in assertions if item["time_role"] in _TARGET_ROLES]
    inherited = []
    binding = catalog_binding(record, catalog) if catalog and catalog is not record else None
    if binding:
        inherited = [{**item, "inherited_from_catalog": True} for item in _own_assertions(catalog)]
        assertions.extend(inherited)
    relevant = own_relevant or [item for item in inherited if item["time_role"] in _TARGET_ROLES]
    relations = {_relation(item) for item in relevant}
    outside = relations.intersection(("before", "after"))
    if "overlap" in relations and outside:
        state = "conflict"
    elif "unknown" in relations or not relevant:
        state = "unknown"
    elif relations == {"overlap"}:
        state = "overlap"
    elif outside:
        state = "outside"
    else:
        state = "unknown"
    core = sorted({year for item in relevant if _relation(item) == "overlap"
                   for year in range(max(CORE_START, item["start_year"]),
                                     min(CORE_END, item["end_year"]) + 1)})
    reason = {
        "outside": "declared_period_excludes_core_years",
        "overlap": "declared_period_intersects_core_years",
        "unknown": "coverage_not_resolved",
        "conflict": "mixed_core_year_coverage_claims",
    }[state]
    return {
        "schema": SCHEMA, "assertions": assertions, "state": state,
        "subject": str(record.get("identity") or record.get("url") or ""),
        "subject_url": str(record.get("url") or record.get("source_url") or ""),
        "catalog_binding": binding,
        "core_years": core, "relations": sorted(relations), "reasons": [reason],
        "selection_basis": "object" if own_relevant else "catalog" if relevant else "none",
        "qualification": "not_evaluated", "historical_year_verified": False,
    }


def outside_reason(semantics):
    if semantics["state"] != "outside":
        return None
    relation = "post-2001" if semantics["relations"] == ["after"] else "outside 1996–2001"
    return "Declared source coverage is " + relation + "; identify a core-year version"
