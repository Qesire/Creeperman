"""Review-only routes for newly acquired historical directory pages.

Match the immutable original to its native parser rows. These recipes are
not releases. They cannot overwrite an existing Scout rule or award a year.
"""
from __future__ import annotations

from collections import Counter
import hashlib

from .. import source_review
from . import historical_indexes as indexes, labour_directory, ncsa_directory, oxford_directory
from . import scout_subjects, webwatch_directory
from .common import require

PARSERS = {
    "ncsa": ncsa_directory,
    "oxford": oxford_directory,
    "labour": labour_directory,
    "webwatch": webwatch_directory,
    **{key: scout_subjects for key in indexes.SUBJECTS},
}
ROUTES = {
    oxford_directory.RECIPE: ("A5", "review", "cti-month-and-selected-website"),
    labour_directory.RECIPE: ("A5", "review", "labour-award-week-and-printed-address"),
    ncsa_directory.RECIPE: ("A5", "review", "mosaic-day-and-displayed-website"),
    webwatch_directory.RECIPE: ("B3", "review", "crawl-date-and-linked-from-column"),
    scout_subjects.RECIPE: ("A5", "review", "subject-masthead-and-listed-website"),
}


def identify(url):
    for key, parser in PARSERS.items():
        if url == indexes.ROOTS[key] or (key in indexes.SUBJECTS and url == indexes.ROOTS[key]+"?page=1"):
            return "metadata_only", (parser.RECIPE,)
        if indexes.route(key, url):
            return "review_required", (parser.RECIPE,)
    return None


def proposals(task, body, records):
    """Take one original and the complete verified evidence stream for that object.

    The caller must check custody and segment completeness before passing
    records. Return only unique, position-bound, undated HTML observations.
    """
    key, url = task["origin_family"], task["source_url"]
    require(key in PARSERS and task["contract"] == f"directory-{key}-v1"
            and task["format"] == "html" and indexes.route(key, url), "wrong directory scope")
    require(isinstance(body, bytes) and task["input"] == {
        "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}, "unbound original")
    found = Counter()
    for row in records:
        observation = row["record"]
        if row["record_type"] != "observation" or observation.get("kind") != "html_reference":
            continue
        require(observation["source_original_url"] == url and observation["source_id"] == task["source_id"]
                and observation["origin_family"] == key, "foreign HTML reference")
        if (not observation["year_evidence_for_target"] and observation["observed_year"] is None
                and (observation.get("extraction") or {}).get("status", "accepted") == "accepted"):
            found[source_review._directory_entry_key(observation)] += 1
    rows = PARSERS[key].entries(url, body)
    counts = Counter(source_review._entry_selector_key(d["selector"]) for d in rows)
    return [r for r in rows if (selector := source_review._entry_selector_key(r["selector"]))
            and counts[selector] == found[selector] == 1]
