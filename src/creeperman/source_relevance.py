"""One acquisition gate for target-bound source originals.

This evaluates publisher claims and explicit operator scope, not website-year
qualification. Parsing remains responsible for actual records and the review
stage for evidence acceptance. No database, HTTP request or learned rank can
turn missing temporal scope into an original-download permission here.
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


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _witness(value):
    return (isinstance(value, dict)
            and all(_text(value.get(key)) for key in ("parent", "resource_id", "locator", "source_url"))
            and locator_key(value["source_url"]) is not None
            and isinstance(value.get("source_sha256"), str)
            and _SHA.fullmatch(value["source_sha256"]) is not None)


def _profile(value, url):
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


def _summarize(value, url):
    if not isinstance(value, dict) or value.get("schema") != source_semantics.SCHEMA:
        return None
    if "witnesses" in value:
        if (locator_key(value.get("subject_url")) != url or not isinstance(value["witnesses"], list)
                or not value["witnesses"] or any(isinstance(item, dict) and "witnesses" in item for item in value["witnesses"])):
            return None
        profiles = [_profile(item, url) for item in value["witnesses"]]
    else:
        profiles = [_profile(value, url)]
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


def evaluate(task, *, semantics=None):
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
    summary = _summarize(value, url) if url else None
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
    else:
        result.update(allowed=True, action="consume", reason="target_original")
    return result
