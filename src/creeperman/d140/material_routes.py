"""Match observed inputs to review paths. No URL synthesis, acquisition or awards.

A match names the next check, not a website, a target year, a baseline miss
or an authorization. Keep ambiguous CDX response profiles on a single input.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
from functools import lru_cache
import json
from pathlib import Path
import re
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from ..core import YEARS
from . import historical_review, lsm_directory, periodical_lists, publisher_discovery as publisher, retained_directory
from .common import decode, require


def _edition(url):
    if url.startswith(publisher.PRINT + "/"):
        path = url[len(publisher.PRINT):]
        if publisher._DETAILS.fullmatch(path):
            return "pastinter-v1"
        if path.startswith("/search?"):
            parsed = urlsplit(url)
            pairs = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
            params = dict(pairs)
            term, language = params.get("search_text"), params.get("selected_language")
            if (term and term.strip() and not parsed.fragment
                    and re.fullmatch(r"[1-9][0-9]*", params.get("page", "1"))
                    and (language is None or language in publisher._LANGS)):
                publisher._scope(pairs, term, language)
                return "pastinter-v1"
    elif url.startswith(publisher.SCOUT):
        if publisher._date(url).year in YEARS:
            return "scout-v1"
    elif url.startswith(lsm_directory.ARCHIVE):
        if re.fullmatch(r"LSM\.[0-9]{4}-[0-9]{2}-[0-9]{2}\.gz", url[len(lsm_directory.ARCHIVE):]):
            date.fromisoformat(url[-13:-3])
            return lsm_directory.SITE_RECIPE
    elif url.startswith("https://archive.org/download/powerplaymagazine-"):
        m = re.fullmatch(r"https://archive\.org/download/powerplaymagazine-[a-zA-Z0-9_.-]+/([^/]+_djvu\.txt)", url)
        if m:
            name = unquote(m[1])
            if not re.search(r"[/\\\x00-\x1f]", name) and quote(name, safe="") == m[1]:
                return periodical_lists.RECIPE
    elif url.startswith("https://web.archive.org/web/"):
        retained_directory.replay_key(url)
        return retained_directory.VERSION


def edition(url, trial):
    """Split already published edition credits only when trial and origin agree."""
    from .directory_bot import RECIPES
    try:
        recipe = _edition(url) if isinstance(url, str) else None
    except ValueError:
        return None
    if recipe:
        expected = {periodical_lists.RECIPE: "T2", retained_directory.VERSION: "T6"}
        if (expected[recipe] if recipe in expected else RECIPES[recipe][1]) == trial:
            return recipe


# The direction describes the search opportunity, not the accounting trial.
# Multiple directions can lead to the same specialist. Unmapped directions
# stay visible: enabling a scanner does not add a new review recipe.
ROUTES = {
    **historical_review.ROUTES,
    "pastinter-v1": ("A4", "edition", "catalogue-title-date-and-site"),
    "scout-v1": ("A5", "edition", "dated-issue-listing"),
    lsm_directory.SITE_RECIPE: ("R", "edition", "named-site-and-entered-date"),
    periodical_lists.RECIPE: ("A4", "edition", "masthead-scored-column-ocr-and-parser-row"),
    retained_directory.VERSION: ("A7", "review", "index-replay-headers-and-category-entry"),
    "published-directories": ("A6", "certified", "edition-index-and-directory-field"),
    "consultants": ("A2", "certified", "howto-dateline-and-website-field"),
    "archive95": ("R", "certified", "netcontrol-original-and-entry-archived"),
    "boardwatch": ("A2", "certified", "isp-listing-and-dated-issue"),
    "pandora": ("A3", "custodian", "title-instance-url-and-date"),
    "arquivo": ("R", "custodian", "version-url-timestamp-and-capture-provenance"),
    "webkb": ("R", "custodian", "archived-page-url-and-original-date"),
    "jisc": ("B3", "graph", "crawl-year-and-graph-endpoint"),
    "drum": ("B3", "certified", "volume-member-offset-and-edge-date"),
    "ia-cdx": ("R", "capture", "original-timestamp-and-html-200"),
    "ia-cdx-response": ("R", "capture", "original-timestamp-and-response"),
    "ia-wayback": ("R", "capture", "closest-replay-url-status-and-timestamp"),
}


@lru_cache(maxsize=1)
def fixed():
    """Use the same immutable edition pins as the local extractors."""
    from ..source_review import adopted_review_rules
    from .custodian_awards import DIRECTORIES

    result = {}

    def add(url, recipe, size, hashes):
        require(url not in result, "ambiguous fixed edition")
        result[url] = (recipe, size, hashes)

    for name, module in DIRECTORIES.items():
        if hasattr(module, "EDITIONS"):
            for item in module.EDITIONS:
                add(item.url, name, item.size, {"sha256": item.sha256})
        else:
            add(module.URL, name, module.SIZE, {"sha256": module.BODY})
    for rule in adopted_review_rules({}):
        ref = rule["edition_binding"]
        add(ref["source_url"], rule["id"], ref["bytes"], ref["checksums"])
    return result


def coverage():
    from .portfolio import DIRECTIONS
    grouped = {rank: {} for rank in DIRECTIONS}
    for name, (rank, handler, needs) in ROUTES.items():
        grouped[rank][name] = dict(handler=handler, needs=needs)
    for name, _, _ in fixed().values():
        if name not in ROUTES:
            grouped["A6"][name] = dict(handler="retained-review", needs="completed-parser-and-edition-scope")
    return grouped


def _profiles(url):
    """Delegate authority, recovery and query validation to the review code."""
    from . import custodian_ia_cdx, custodian_ia_response, custodian_rules, custodian_wayback, drum_graph

    p = custodian_rules._authority(url)
    if p.hostname == "web.archive.org" and p.path == "/cdx/search/cdx":
        _, _, query, cursor = custodian_ia_response.binding(url)
        # No header has been read yet. One response can be reviewed under
        # either profile. A cursor or missing length excludes strict IA HTML.
        if "fl" in query:
            fields = query["fl"].split(",")
            if (len(set(fields)) != len(fields) or not custodian_ia_response._REQUIRED <= set(fields)
                    <= custodian_ia_cdx._REQUIRED | custodian_ia_cdx._OPTIONAL):
                return ()
            if "length" not in fields:
                return ("ia-cdx-response",)
        if cursor:
            return ("ia-cdx-response",)
        custodian_ia_cdx._binding(url)
        return ("ia-cdx", "ia-cdx-response")
    if p.hostname == "archive.org" and p.path == "/wayback/available":
        custodian_wayback.binding(url)
        return ("ia-wayback",)
    if p.hostname == "raw.githubusercontent.com":
        custodian_rules.arquivo_source(url)
        return ("arquivo",)
    if p.hostname == "web.archive.org":
        original, _ = custodian_rules._recovery(url)
        p = custodian_rules._authority(original)
    if p.hostname in custodian_rules._NLA:
        custodian_rules._catalogue(url, None)
        return ("pandora",)
    if p.hostname == "conservancy.umn.edu":
        drum_graph._source(url)
        return ("drum",)
    if p.hostname == "www.cs.cmu.edu":
        custodian_rules.webkb_source(url)
        return ("webkb",)
    if p.hostname in ("britishlibrary.github.io", "data.bl.uk", "www.webarchive.org.uk"):
        custodian_rules.jisc_source(url)
        return ("jisc",)
    return ()


def _pin(row, size, hashes):
    """Compare all supplied, comparable claims. Never treat a pin as custody."""
    supplied = row.get("input", {})
    checksums = row.get("checksums", {})
    if not isinstance(supplied, dict) or not isinstance(checksums, dict):
        return "conflict"
    lengths = [obj[k] for obj, k in ((row, "expected_bytes"), (row, "bytes"), (supplied, "bytes")) if k in obj]
    if any(type(v) is not int or v != size for v in lengths):
        return "conflict"
    complete = bool(lengths)
    for name, value in hashes.items():
        values = [obj[name] for obj in (row, checksums, supplied) if name in obj]
        if any(v != value for v in values):
            return "conflict"
        if not values:
            complete = False
    return "pin_match" if complete else "pin_required"


def identify(row):
    """Read one candidate or task header. Do not export URLs or free text."""
    url = row.get("source_url", row.get("url"))
    if not isinstance(url, str) or not url or row.get("url", url) != url:
        return "invalid", ()
    if len(url) > 8192 or re.search(r"[\s\\\x00-\x1f\x7f]", url):
        return "invalid", ()
    if proposal := historical_review.identify(url):
        return proposal
    if url in fixed():
        name, size, hashes = fixed()[url]
        return _pin(row, size, hashes), (name,)
    if re.fullmatch(r"https://archive\.org/metadata/powerplaymagazine-[a-zA-Z0-9_.-]+", url):
        return "metadata_only", (periodical_lists.RECIPE,)
    if url.startswith(publisher.PRINT + "/books") and re.fullmatch(
            r"/books(?:/[0-9]{10,13})?", url[len(publisher.PRINT):]):
        return "metadata_only", ("pastinter-v1",)
    if publisher._INDEX.fullmatch(url):
        return "metadata_only", ("scout-v1",)
    if url in ("https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/",
               "https://britishlibrary.github.io/data.bl.uk/ukwa.ds.2/host-linkage/",
               "https://data.bl.uk/ukwa.ds.2/host-linkage/"):
        return "metadata_only", ("jisc",)
    try:
        # Raw IA wrappers may also contain a custodian's original, such as
        # an NLA title. Validate that origin separately from DMOZ/Yahoo.
        if url.startswith("https://web.archive.org/web/"):
            try:
                retained_directory.replay_key(url)
            except ValueError:
                pass
            else:
                return "review_required", (retained_directory.VERSION,)
        else:
            recipe = _edition(url)
            if recipe:
                return "review_required", (recipe,)
        profiles = _profiles(url)
        if profiles:
            return "review_required", profiles
    except ValueError:
        pass
    return "unmapped", ()


# These are possible row predicates in source_review._qualification, never
# approvals. A format alone cannot supply a site witness or a scoped rule.
FORMAT_CHECKS = {
    "cdx": "capture_index", "cdxj": "capture_index", "webkb-tar": "native_page",
    "dmoz-rdf": "dated_directory", "jisc": "dated_graph", "observations": "custodian_record",
    "pdf": "dated_pdf_directory", "iso9660": "dated_media_directory",
    "archive-tar": "archive_derivative", "archive-zip": "archive_derivative",
    "archive-parquet": "archive_derivative", "archive-auk": "archive_derivative",
    "periodical": "reviewed_directory", "html": "reviewed_directory", "text": "reviewed_directory",
}


def audit(rows, *, matches=False):
    """Count each input row once. Do not multiply rows by possible recipes."""
    totals, groups, checks = Counter(), Counter(), Counter()
    matched = []
    for ordinal, row in enumerate(rows, 1):
        state, recipes = identify(row)
        if state == "unmapped" and isinstance(row.get("format"), str) and row["format"] in FORMAT_CHECKS:
            checks[FORMAT_CHECKS[row["format"]]] += 1
        if recipes and matches:
            matched.append(dict(row=ordinal, state=state, recipes=list(recipes)))
        totals[state] += 1
        groups[state, recipes] += 1
    report = dict(rows=sum(totals.values()), states=dict(totals), unmapped_checks=dict(checks),
                  groups=[dict(state=s, recipes=list(r), count=n) for (s, r), n in sorted(groups.items())])
    if matches:
        report["matches"] = matched
    return report


def main(argv=None):
    from . import portal

    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--queue", type=Path, help="private candidate/task JSONL")
    inputs.add_argument("--frontier", type=Path, help="read-only Frontier, active task headers")
    inputs.add_argument("--catalog", type=Path, help="read-only catalog, pending candidate URLs")
    parser.add_argument("--matches", action="store_true", help="include 1-based JSONL record numbers for matches")
    args = parser.parse_args(argv)
    if args.matches and not args.queue:
        parser.error("--matches requires --queue")
    report = dict(discovery_only=True, directions=coverage())
    if args.queue:
        with args.queue.open("rb") as stream:
            report["queue"] = audit((decode(line) for line in stream if line.strip()), matches=args.matches)
    elif args.frontier:
        with portal.readonly(args.frontier) as db:
            rows = db.execute("SELECT description FROM tasks WHERE state IN ('READY','LEASED','DEFERRED')")
            report["queue"] = audit(decode(row[0]) for row in rows)
    elif args.catalog:
        with portal.readonly(args.catalog) as db:
            rows = db.execute("SELECT url FROM source_candidates WHERE state='pending'")
            report["queue"] = audit({"url": row[0]} for row in rows)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
