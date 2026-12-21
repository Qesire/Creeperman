"""One acquisition gate for target-bound source originals.

This evaluates publisher claims and explicit operator scope, not website-year
qualification. Parsing remains responsible for actual records and the review
stage for evidence acceptance. A retained historical-purpose witness can permit
budgeted content inspection without asserting a capture year or full scope.
"""
from __future__ import annotations

import re

from . import source_semantics
from .source_precheck import locator_key

SCHEMA = "source-relevance-v1"
_FILE_KINDS = frozenset(("archive_index", "source_file", "archive_derivative"))
_PAGE_KINDS = frozenset(("collection_listing", "directory_page", "catalog_record", "archive_derivative_catalog"))
_MEMBERSHIP = frozenset(("catalog_file", "distribution_download", "collection_member", "archive_member"))
_SHA = re.compile(r"[0-9a-f]{64}")
_PURPOSE = re.compile(r"\b(?:internet|web|www|world wide web)[ -]*(?:director(?:y|ies)|yellow pages|archives?|crawls?|collections?|corpus|corpora|surveys?)\b|\b(?:archived|captured|collected)\s+(?:web\s*pages?|websites?)\b", re.I)
_HISTORICAL = re.compile(r"\b(?:historical|historic|legacy|retrospective|early\s+(?:web|internet)|nineteen.nineties|1990s)\b", re.I)
_NON_SOURCE = re.compile(r"\b(?:toolkit|tutorial|how.to|software\s+(?:library|package)|crawler\s+(?:code|software))\b", re.I)
_RESEARCH_PURPOSE = re.compile(r"\bhistoric(?:al)?\s+(?:websites?|web|internet)\s+(?:originals?|sources?|records?|captures?|data)\b", re.I)


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _witness(value):
    return (isinstance(value, dict)
            and all(_text(value.get(key)) for key in ("parent", "resource_id", "locator", "source_url"))
            and locator_key(value["source_url"]) is not None
            and isinstance(value.get("source_sha256"), str)
            and _SHA.fullmatch(value["source_sha256"]) is not None)


def historical_prior(record, *, catalog=None, witness=None, research_binding=None):
    """Describe exploration value from actual retained metadata, not task flags.

    A filename, family, or publication year alone cannot supply purpose. Parent
    text contributes only through the same catalog-file binding used for dates.
    This result is supplied by intake, never read from an arbitrary task field.
    """
    if not _witness(witness) or not isinstance(record, dict):
        return None
    url = locator_key(record.get("url"))
    if not url or record.get("kind") not in ("file_descriptor", "file_locator_hint"):
        return None
    binding = source_semantics.catalog_binding(record, catalog) if catalog else None
    objects = [record, catalog] if binding else [record]
    texts = []
    from .source_bulk_inventory import exploratory_carrier, publication_year
    contemporary_year = publication_year(catalog) if binding and exploratory_carrier(record, catalog) else None
    if contemporary_year is not None:
        texts.append({"subject": catalog["identity"], "field": "metadata_date",
                      "text": "bound contemporary carrier: " + str(catalog.get("metadata_date"))})
    if binding and catalog.get("catalog_record_complete") is True:
        from .source_formats import declared_parser
        from .source_inventory import ia_web_guide
        if (record.get("file_role") == "original" and declared_parser(record.get("format")) == "iso9660"
                and ia_web_guide(catalog)):
            texts.append({"subject": catalog["identity"], "field": "title", "text": catalog["title"][:2048]})
    for obj in objects:
        for field in ("title", "description", "item_context"):
            for locator, value in source_semantics._metadata_text(obj.get(field), field):
                if field == "title" and value.strip() == str(obj.get("file_name") or "").strip():
                    continue
                if _PURPOSE.search(value) and not _NON_SOURCE.search(value):
                    texts.append({"subject": obj.get("identity") or obj.get("url"),
                                  "field": locator, "text": value[:2048]})
    researched_purpose = None
    if isinstance(research_binding, dict):
        objective = str(research_binding.get("objective") or "")
        years = (research_binding.get("target_scope") or {}).get("years")
        target_bound = locator_key(research_binding.get("target")) in {
            url, locator_key(witness.get("source_url")), locator_key((catalog or {}).get("url")) if binding else None}
        if (research_binding.get("status") == "open" and research_binding.get("id")
                and research_binding.get("kind") in ("page_inventory", "catalog_detail", "optical_inventory")
                and target_bound and research_binding.get("scope") and research_binding.get("citations")
                and isinstance(years, list) and any(type(year) is int and 1996 <= year <= 2001 for year in years)
                and (_RESEARCH_PURPOSE.search(objective) or _PURPOSE.search(objective))
                and not _NON_SOURCE.search(objective)):
            researched_purpose = {"subject": research_binding["id"], "field": "retained_research_operation.objective",
                                  "text": objective[:2048]}
            texts.append(researched_purpose)
    if not texts:
        return None
    semantics = source_semantics.describe(record, catalog=catalog if binding else None)
    publication = [claim for claim in semantics["assertions"]
                   if claim["time_role"] in ("publication", "copyright", "created")
                   and claim["verification_state"] == "publisher_claim"
                   and claim["start_year"] is not None and claim["end_year"] is not None
                   and claim["start_year"] <= source_semantics.CORE_END
                   and claim["end_year"] >= source_semantics.CORE_START]
    # An explicitly located sample/open interval is useful for deciding to
    # read the original even though it does not establish its whole coverage.
    # A negated mention or a mere reference is not such a historical hint.
    period_hints = [claim for claim in semantics["assertions"]
                    if claim["time_role"] in source_semantics.TARGET_ROLES
                    and not (claim["time_role"] == "edition" and claim.get("inherited_from_catalog")
                             and capture_index(record))
                    and claim.get("source_locator")
                    and any(type(claim.get(endpoint)) is int and 1996 <= claim[endpoint] <= 2001
                            for endpoint in ("start_year", "end_year"))
                    and not source_semantics._NEGATED.search(str(claim.get("raw_value") or ""))]
    historic = any(_HISTORICAL.search(item["text"]) for item in texts
                   if item["field"] != "retained_research_operation.objective")
    if not historic and not publication and not researched_purpose and not period_hints:
        return None
    return {"kind": "retained_historical_original", "source_url": url,
            "metadata_witness": witness, "purpose": texts, "catalog_binding": binding,
            "historical_basis": "explicit_historical_purpose" if historic else
                                "researched_source_operation" if researched_purpose else
                                "located_partial_period_hint" if period_hints else "publication_context",
            "publication_locators": [claim["source_locator"] for claim in publication],
            "period_hint_locators": [claim["source_locator"] for claim in period_hints],
            "research_binding": research_binding,
            **({"carrier_publication_year": contemporary_year} if contemporary_year is not None else {}),
            "qualification": "not_evaluated"}


def capture_index(task):
    """Capture timestamps and edition imprints belong to different objects."""
    from .source_formats import declared_parser
    return any(declared_parser(task.get(k)) in ("cdx", "cdxj") for k in ("format", "declared_format"))


def _profile(value, url, *, index=False):
    if (not isinstance(value, dict) or value.get("schema") != source_semantics.SCHEMA
            or locator_key(value.get("subject_url")) != url or not _text(value.get("subject"))
            or not isinstance(value.get("assertions"), list)):
        return None
    binding = value.get("catalog_binding")
    if binding is not None and (not isinstance(binding, dict)
            or binding.get("relation") not in _MEMBERSHIP
            or locator_key(binding.get("target_url")) != url
            or binding.get("target_subject") != value["subject"]
            or not _text(binding.get("subject")) or binding.get("record_id") != binding["subject"]):
        return None
    own, inherited = [], []
    for claim in value["assertions"]:
        if (not isinstance(claim, dict) or not _text(claim.get("source_locator"))
                or not _text(claim.get("source_field")) or not _text(claim.get("time_role"))
                or claim.get("extraction_method") not in ("structured_metadata", "contextual_text")
                or claim.get("verification_state") not in ("publisher_claim", "unresolved")
                or claim.get("applies_to") not in ("collection", "edition", "file", "member", "record")):
            return None
        start, end = claim.get("start_year"), claim.get("end_year")
        if (any(year is not None and (type(year) is not int or not 1 <= year <= 9999) for year in (start, end))
                or start is not None and end is not None and start > end
                   and claim["verification_state"] == "publisher_claim"):
            return None
        if claim.get("inherited_from_catalog"):
            if (binding is None or claim.get("subject") != binding["subject"]
                    or claim.get("subject_url") != binding.get("subject_url")):
                return None
            group = inherited
        else:
            if claim.get("subject") != value["subject"] or locator_key(claim.get("subject_url")) != url:
                return None
            group = own
        if claim["time_role"] in source_semantics.TARGET_ROLES:
            if index and claim["time_role"] == "edition" and claim.get("inherited_from_catalog"):
                continue
            group.append(claim)
    claims = own or inherited
    relations = {source_semantics._relation(claim) for claim in claims}
    outside = relations.intersection(("before", "after"))
    if "overlap" in relations and outside:
        state = "conflict"
    elif not claims or "unknown" in relations:
        state = "unknown"
    elif relations == {"overlap"}:
        state = "overlap"
    else:
        state = "outside" if outside else "unknown"
    years = sorted({year for claim in claims if source_semantics._relation(claim) == "overlap"
                    for year in range(max(source_semantics.CORE_START, claim["start_year"]),
                                      min(source_semantics.CORE_END, claim["end_year"]) + 1)})
    return {"state": state, "target_years": years, "assertions": claims, "relations": sorted(relations),
            "selection_basis": "object" if own else "catalog" if inherited else "none"}


def _summarize(value, url, *, index=False):
    if not isinstance(value, dict) or value.get("schema") != source_semantics.SCHEMA:
        return None
    if "witnesses" in value:
        if (locator_key(value.get("subject_url")) != url or not isinstance(value["witnesses"], list)
                or not value["witnesses"] or any(isinstance(item, dict) and "witnesses" in item for item in value["witnesses"])):
            return None
        profiles = [_profile(item, url, index=index) for item in value["witnesses"]]
    else:
        profiles = [_profile(value, url, index=index)]
    if any(profile is None for profile in profiles):
        return None
    # A file's own date claims supersede broader catalog claims, even when an
    # own claim is unresolved. Across independent witnesses, silence about dates
    # does not contradict a positive claim; an explicit contrary range does.
    own = [profile for profile in profiles if profile["selection_basis"] == "object"]
    selected = own or profiles
    states = {profile["state"] for profile in selected}
    resolved = states - {"unknown"}
    if "conflict" in states or {"outside", "overlap"} <= states:
        state = "conflict"
    elif resolved:
        state = next(iter(resolved))
    else:
        state = "unknown"
    contributing = [profile for profile in selected if profile["state"] != "unknown"] or selected
    return {"state": state,
            "relations": sorted({relation for profile in contributing for relation in profile["relations"]}),
            "target_years": sorted({year for profile in selected if profile["state"] == "overlap"
                                     for year in profile["target_years"]}),
            "selection_basis": "object" if own else "catalog" if any(
                profile["selection_basis"] == "catalog" for profile in selected) else "none",
            "assertion_locators": sorted({claim["source_locator"] for profile in selected
                                           for claim in profile["assertions"]})}


def combine(semantics_list):
    """Keep independent witness bindings and summarize them without picking one.

    All witnesses must refer to the same original URL. Stored summaries are
    diagnostic only; evaluate() always derives the decision from assertions.
    """
    witnesses = []
    for semantics in semantics_list:
        if isinstance(semantics, dict) and isinstance(semantics.get("witnesses"), list):
            witnesses.extend(semantics["witnesses"])
        else:
            witnesses.append(semantics)
    urls = {locator_key(value.get("subject_url")) for value in witnesses if isinstance(value, dict)}
    url = next(iter(urls)) if len(urls) == 1 and None not in urls else None
    result = {"schema": source_semantics.SCHEMA, "subject": url or "", "subject_url": url or "",
              "witnesses": witnesses, "qualification": "not_evaluated", "historical_year_verified": False}
    summary = _summarize(result, url) if url else None
    result.update(state=summary["state"] if summary else "unknown",
                  relations=summary["relations"] if summary else [],
                  core_years=summary["target_years"] if summary else [],
                  selection_basis=summary["selection_basis"] if summary else "none")
    return result


def evaluate(task, *, semantics=None, historical_prior=None):
    """Decide whether this bound original may consume acquisition resources.

    A direct/manual task declares source_role='original' and carries semantics
    from describe() for its exact source URL and metadata locator. A catalog
    candidate instead has a file candidate kind plus a retained metadata witness.
    Neither an archive extension, a family label nor summary years suffice.
    """
    task = task if isinstance(task, dict) else {}
    role, kind = task.get("source_role"), task.get("candidate_kind")
    original = role == "original" or (role is None and kind in _FILE_KINDS
                                       and _witness(task.get("metadata_witness") or task.get("witness")))
    discovery = role in ("finding_aid", "catalog", "discovery") or kind in _PAGE_KINDS
    url = locator_key(task.get("url") or task.get("source_url"))
    value = task.get("source_semantics") if semantics is None else semantics
    index = capture_index(task)
    summary = _summarize(value, url, index=index) if url else None
    basis = {"source_role": role or ("candidate_original" if original else "unresolved"),
             "selection_basis": summary["selection_basis"] if summary else "none",
             "assertion_locators": summary["assertion_locators"] if summary else []}
    result = {"schema": SCHEMA, "allowed": False, "action": "defer", "reason": "source_scope_missing",
              "target_years": summary["target_years"] if summary else [], "basis": basis}
    if (task.get("url") is not None and task.get("source_url") is not None
            and locator_key(task["url"]) != locator_key(task["source_url"])):
        result["reason"] = "source_scope_unbound"
    elif summary and summary["state"] == "outside":
        result["reason"] = "outside_target_years"
    elif summary and summary["state"] == "conflict":
        result["reason"] = "conflicting_target_scope"
    elif discovery:
        result.update(action="discover", reason="finding_aid_not_original")
    elif not original:
        result["reason"] = "original_purpose_unresolved"
    elif summary is None:
        result["reason"] = "source_scope_missing" if value is None else "source_scope_unbound"
    elif summary["state"] != "overlap":
        result["reason"] = "target_coverage_unknown"
        if (isinstance(historical_prior, dict)
                and historical_prior.get("kind") == "retained_historical_original"
                and locator_key(historical_prior.get("source_url")) == url
                and _witness(historical_prior.get("metadata_witness"))):
            # An IA book may list a CDX of a much later web crawl as
            # an "original". An imprint alone is not a reason to acquire
            # that sidecar, even for inspection. Recheck sealed feeds here
            # as well as freshly projected catalog entries.
            if index and historical_prior.get("historical_basis") == "publication_context":
                result["reason"] = "capture_index_requires_independent_scope"
                return result
            from .source_inspection import policy
            result.update(allowed=True, action="inspect", reason="historical_original_requires_inspection",
                          target_years=[], inspection=policy(), historical_prior=historical_prior)
    else:
        result.update(allowed=True, action="consume", reason="target_original")
    return result
