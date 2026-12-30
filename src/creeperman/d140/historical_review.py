"""Review-only routes for newly acquired historical directory pages.

Match the immutable original to its native parser rows. These recipes are
not releases. They cannot overwrite an existing Scout rule or award a year.
"""
from __future__ import annotations

from collections import Counter
import hashlib

from .. import source_review
from . import historical_indexes as indexes, labour_directory, ncsa_directory, oxford_directory
from . import adminet_directory, arsvi_directory, birzeit_directory, edu_sites, education_catalog, watch_periods, watch_review
from . import botany_directory, dlib_directory, issue_catalogs, scout_subjects, webby_directory, webwatch_directory
from . import djs_directory, sparrow_directory, philweb_directory
from .common import require

PARSERS = {
    "philweb": philweb_directory,
    "sparrow": sparrow_directory,
    "adminet": adminet_directory,
    "arsvi": arsvi_directory,
    "education": education_catalog,
    "watchday": watch_review,
    "edusites": edu_sites,
    "birzeit": birzeit_directory,
    "botany": botany_directory,
    "djsmap": djs_directory,
    **{k: webby_directory for k in indexes.WEBBY},
    **{k: dlib_directory for k in indexes.DLIB},
    "ncsa": ncsa_directory,
    "oxford": oxford_directory,
    "labour": labour_directory,
    "webwatch": webwatch_directory,
    **{key: scout_subjects for key in indexes.SUBJECTS},
}
ROUTES = {
    philweb_directory.RECIPE: ("A5", "review", "philweb-annual-winner-and-printed-address"),
    sparrow_directory.RECIPE: ("A5", "review", "sparrow-dated-daily-award"),
    adminet_directory.RECIPE: ("A5", "review", "adminet-dated-list-and-named-site"),
    arsvi_directory.RECIPE: ("A5", "review", "arsvi-volume-registration-and-address"),
    edu_sites.RECIPE: ("A5", "review", "dated-great-sites-article-and-printed-url"),
    watch_review.RECIPE: ("A5", "review", "watch-day-masthead-and-featured-address"),
    education_catalog.RECIPE: ("A5", "review", "monthly-editorial-site-review"),
    birzeit_directory.RECIPE: ("A5", "review", "birzeit-category-and-entry-date"),
    botany_directory.RECIPE: ("A5", "review", "daily-botanical-selection-and-issue"),
    djs_directory.RECIPE: ("A5", "review", "djs-week-and-selected-website"),
    dlib_directory.RECIPE: ("A5", "review", "pointers-table-and-dated-masthead"),
    webby_directory.RECIPE: ("A5", "review", "award-list-and-visible-address"),
    oxford_directory.RECIPE: ("A5", "review", "cti-month-and-selected-website"),
    labour_directory.RECIPE: ("A5", "review", "labour-award-week-and-printed-address"),
    ncsa_directory.RECIPE: ("A5", "review", "mosaic-day-and-displayed-website"),
    webwatch_directory.RECIPE: ("B3", "review", "crawl-date-and-linked-from-column"),
    scout_subjects.RECIPE: ("A5", "review", "subject-masthead-and-listed-website"),
}


def identify(url):
    for page, root in issue_catalogs.CATALOGS.items():
        if url == root:
            parser = webby_directory if page == "webby" else dlib_directory
            return "metadata_only", (parser.RECIPE,)
    if url in issue_catalogs.PAGES.values():
        parser = webby_directory if url.startswith(issue_catalogs.PRESS) else dlib_directory
        return "metadata_only", (parser.RECIPE,)
    for key, parser in PARSERS.items():
        if key=="editionlist":
            if parser.issue(url):
                return "review_required",(parser.RECIPE,)
            continue
        if key in ("djsmap", "philweb"):
            if url == parser.ROOT:
                return "metadata_only", (parser.RECIPE,)
            if parser.issue(url):
                return "review_required", (parser.RECIPE,)
            continue
        if key == "edusites":
            if url in edu_sites.PAGES.values() or url in edu_sites.CATALOGS.values():
                return "metadata_only", (parser.RECIPE,)
            if parser.issue(url):
                return "review_required", (parser.RECIPE,)
            continue
        if key == "watchday":
            if url == watch_periods.CATALOGS["watchreviews"] or any(
                    url == page and watch_periods.family(k) == key for k, page in watch_periods.PAGES.items()):
                return "metadata_only", (parser.RECIPE,)
            if parser.issue(url):
                return "review_required", (parser.RECIPE,)
            continue
        if key == "education":
            if (url in education_catalog.INDEXES.values() or url == education_catalog.LEGACY
                    or url in education_catalog.CATALOGS.values() or url in education_catalog.PAGES.values()):
                return "metadata_only", (parser.RECIPE,)
            if education_catalog.issue(url):
                return "review_required", (parser.RECIPE,)
            continue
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
            and task["format"] == "html" and
            (PARSERS[key].issue(url) if key in ("education", "watchday", "edusites", "djsmap", "philweb","editionlist")
             else indexes.route(key, url)),
            "wrong directory scope")
    require(isinstance(body, bytes) and task["input"] == {
        "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}, "unbound original")
    found = Counter()
    for row in records:
        if row["record_type"] != "observation":
            continue
        observation = row["record"]
        if key in indexes.WEBBY or key == "philweb":
            if observation.get("kind") != "text_url" or observation.get("reference_role") != "visible_text":
                continue
        elif key=="editionlist" and observation.get("kind") in ("text_url","literal_www"):
            if (observation.get("reference_role")!="visible_text" or
                    (observation.get("extraction") or {}).get("channel")!="html_visible_text"):
                continue
        elif observation.get("kind") != "html_reference":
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
