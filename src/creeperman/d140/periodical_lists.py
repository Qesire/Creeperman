"""Controller-only review of editorial website tables in periodical OCR.

The current recognizer is specific to Power Play's rated website column.
Other magazine references stay in discovery until their layout is verified.
The caller retains the IA metadata, body and authenticated D140 observation.
"""
from __future__ import annotations

import hashlib
import json
import re
import zlib
from collections import Counter
from functools import lru_cache
from urllib.parse import quote

from ..core import YEARS, url_host
from . import ocr, periodical_dates
from .common import digest, require

RECIPE = "powerplay-rated-sites-v1"
_HEADER = re.compile(rb"(?im)^[ \t]*So werten wir die Websites[ \t]*:")
_SITE = re.compile(rb"(?im)^[ \t]*(https?://[^\x00-\x20<>]+)[ \t]*\r?\n"
                   rb"(?:[ \t]*\r?\n)*[ \t]*Besonderes:[^\r\n]*")
_SCORE = re.compile(rb"(?is)\bI?nha[li][tl]\s*[:;].{0,36}\bAuf\s*bau\b.{0,36}\bAktualit")
_NAME = re.compile(rb"(?m)^[ \t]*([A-Z0-9][a-zA-Z0-9'./&-]*(?: +[a-zA-Z0-9'./&-]+){0,4})[ \t]*\r?$")
_MASTHEAD = re.compile(rb"(?im)^\s*(?:Power Play|Spezial)\s+\d{1,2}\s*/\s*(\d{2}|\d{4})\s*$")
_CROSS_YEAR = re.compile(r"(?<!\d)((?:19|20)\d\d)\s*[/–-]\s*((?:19|20)\d\d)(?!\d)")
_CROSS_YEAR_BYTES = re.compile(rb"(?<!\d)((?:19|20)\d\d)[ \t]*[/-][ \t]*((?:19|20)\d\d)(?!\d)")
_FOREIGN = re.compile(rb"(?i)\b(?:advertisement|anzeige|werbung|sponsored|paid listing)\b")
_TOPIC = re.compile(r"(?i)\b(?:(?:web|internet|isp|online|website|net)\s*(?:directories|directory|"
                    r"yellow pages|guide|listings?|guidebook|reviews?)|guide to (?:the )?web)\b"
                    r"|网址簿|网站目录|网址导航|网络黄页|网址速查")
_REVIEW = "Internet Archive metadata.date matched to the retained Power Play issue and catalogue"


@lru_cache(maxsize=1)
def _labels():
    return ocr.load_labels()[1]


def _brand(text):
    return re.sub(r"[^a-z0-9]", "", text.lower())


def _fields(body):
    """Expose only URL fields contiguous with formal website-rating columns."""
    header = _HEADER.search(body)
    if not header:
        return
    start = header.end()
    for site in _SITE.finditer(body, start):
        prior, start = start, site.end()
        # Do not borrow ratings from the following entry or an unrelated article.
        tail = body[start:start + 210].split(b"http", 1)[0]
        rating = _SCORE.search(tail)
        if not rating:
            continue
        try:
            href = site[1].decode("ascii")
            host = url_host(href)
        except (UnicodeError, ValueError):
            continue
        nearby = max(prior, site.start() - 2000)
        titles = list(_NAME.finditer(body, nearby, site.start()))
        # OCR often substitutes 't' for 'f' or joins 'rn' as 'm'.  A brand
        # mismatch calls for a source-image check; never rewrite the website.
        labels = {_brand(t) for t in host.split(".")[:-1] if t != "www"}
        titles = [t for t in titles if _brand(t[1].decode()) in labels]
        heading = titles[-1] if titles else None
        if _FOREIGN.search(body[heading.start() if heading else nearby:site.start()]):
            continue
        end = start + rating.end()
        yield dict(hostname=host, original_url=href, byte_offset=site.start(1),
                   column=header.start(), heading=heading.start(1) if heading else None,
                   listing=heading[1].decode() if heading else None, rating=start + rating.start(), end=end,
                   field_sha256=hashlib.sha256(body[site.start(1):end]).hexdigest())


def _reviewed_field(body, field, source_file):
    start = field["heading"] if field["heading"] is not None else field["byte_offset"]
    newline = body.find(b"\n", field["end"])
    end = len(body) if newline < 0 else newline + 1
    try:
        context = body[start:end].decode("utf-8")
    except UnicodeError:
        return None
    return dict(entry_relation="reviewed_website", entry_context=context,
                entry_context_locator=f"{source_file}:byte:{start}-{end}")


def _date(edition, metadata, body):
    year, stamp = edition.get("year"), metadata.get("date")
    if type(year) is not int or year not in YEARS:
        return None, "missing_catalogue_year", [], None
    title = metadata["title"]
    title_pairs = {tuple(map(int, pair)) for pair in _CROSS_YEAR.findall(title)}
    printed = [(tuple(map(int, m.groups())), m.span()) for m in _CROSS_YEAR_BYTES.finditer(body)]
    body_pairs = {pair for pair, _ in printed}
    years, span = [year], None
    if title_pairs or body_pairs:
        if len(title_pairs) != 1 or len(body_pairs) != 1 or title_pairs != body_pairs:
            return None, "conflicting_issue_year", [], None
        pair = next(iter(title_pairs))
        if pair != (year, year + 1) or pair[1] not in YEARS:
            return None, "conflicting_issue_year", [], None
        years, span = list(pair), next(where for actual, where in printed if actual == pair)
    title_years = set(re.findall(r"(?<!\d)(?:19|20)\d\d(?!\d)", title))
    masthead = {m[1].decode() for m in _MASTHEAD.finditer(body)}
    witnessed = {str(value) for value in years}
    if title_years - witnessed or masthead - witnessed - {str(value)[2:] for value in years}:
        return None, "conflicting_issue_year", [], None
    if not periodical_dates.match(edition, stamp):
        return None, "unresolved_issue_date", [], None
    basis = f"{_REVIEW}, {stamp}, {title}"
    if span is not None:
        basis += f", printed issue years {years[0]}/{years[1]}"
    return year, basis, years, span


def target(record, index, prior=()):
    """Identify a missing-context request without fetching or touching the queue.

    Used on the retained observation stream. D139 records carry only a context
    hash, not the words that distinguish a directory from a passing mention.
    """
    row = record.get("ocr", record)
    y, h, ref = row.get("year"), row.get("hostname"), row.get("literal_url")
    if type(y) is not int or y not in YEARS or not h or not ref or row.get("repair"):
        return
    known = str(row.get("edition", "")).startswith("powerplaymagazine-")
    if not known and not _TOPIC.search(str(row.get("publication", ""))):
        return
    try:
        if url_host(ref) != h:
            return
    except (ValueError, UnicodeError):
        return
    if h.rsplit(".", 1)[-1].encode("ascii") not in _labels() or (y, h) in prior or index.contains(y, h):
        return
    return dict(recipe=RECIPE if known else None, edition=row["edition"], metadata_sha256=digest(row["date_sha256"]),
                input_sha256=digest(row["sha256"]), source_url=row["source_url"],
                hostname=h, byte_offset=row["byte_offset"], original_url=ref,
                publication_year=y, needs="retained_metadata_and_ocr" if known else "review_new_layout")


def inspect(edition, metadata_bytes, body, source_file, *, index=None, prior=(), records=()):
    """Match a trusted, previously ingested issue to its structured OCR fields.

    records is the existing D140 observation stream for this original. Missing
    rows (including the D139 first-mention case) never get a synthetic selector.
    No evidence is produced for a disputed date or unresolved OCR spelling.
    """
    document = json.loads(metadata_bytes)
    md = document["metadata"]
    item = md["identifier"]
    collections = md.get("collection", [])
    if isinstance(collections, str):
        collections = [collections]
    require(edition["id"] == item and re.fullmatch(r"powerplaymagazine-[a-zA-Z0-9_.-]+", item)
            and re.match(r"(?i)^Power Play(?: Magazine)?\b", md.get("title", ""))
            and "powerplaymagazine" in collections and not document.get("is_dark")
            and not {"inlibrary", "printdisabled", "sim_microfilm"}.intersection(collections)
            and all(str(a.get("access-restricted-item", False)).lower() in ("false", "0", "none")
                    for a in (md, document)), "not a reviewed Power Play issue")
    files = [f for f in document["files"] if f.get("name") == source_file]
    require(len(files) == 1 and re.fullmatch(r"[^/\\\x00-\x1f]+_djvu\.txt", source_file)
            and str(files[0].get("private", False)).lower() in ("false", "0", "none")
            and str(files[0]["size"]) == str(len(body))
            and hashlib.sha1(body, usedforsecurity=False).hexdigest() == files[0]["sha1"],
            "wrong OCR derivative")
    sha = hashlib.sha256(body).hexdigest()
    meta_sha = hashlib.sha256(metadata_bytes).hexdigest()
    url = "https://archive.org/download/" + item + "/" + quote(source_file, safe="")
    year, basis, years, year_span = _date(edition, md, body)
    retained = {}
    for r in records:
        o = r.get("ocr", {})
        if (r.get("kind") == "periodical_reference" and o.get("edition") == item
                and o.get("source_url") == url and o.get("sha256") == sha and o.get("date_sha256") == meta_sha
                and o.get("year") == year and o.get("field_date") == md["date"]
                and o.get("hostname") == r.get("hostname") and o.get("literal_url") == r.get("original_url")
                and not o.get("repair")):
            key = o["byte_offset"], r["hostname"], r["original_url"], r["locator"]
            retained.setdefault(key, []).append(o)
    result = dict(recipe=RECIPE, source_url=url, input_sha256=sha, metadata_sha256=meta_sha,
                  year=year, date_basis=basis, fields=0, known=0, entries=[], gaps=[])
    if year_span is not None:
        result.update(issue_years=years,
                      issue_year_locator=f"{source_file}:byte:{year_span[0]}-{year_span[1]}")
    for field in _fields(body):
        result["fields"] += 1
        host, href, offset = field["hostname"], field["original_url"], field["byte_offset"]
        if year and all((value, host) in prior or index is not None and index.contains(value, host)
                        for value in years):
            result["known"] += 1
            continue
        locator = f"{source_file}:byte:{offset}"
        review = _reviewed_field(body, field, source_file)
        missing = []
        if not year:
            missing.append(basis)
        if host.rsplit(".", 1)[-1].encode("ascii") not in _labels():
            missing.append("check_unknown_tld")
        if not field["listing"]:
            missing.append("check_heading_and_original_scan")
        if review is None:
            missing.append("check_review_context_encoding")
        matches = retained.get((offset, host, href, locator), [])
        if year and len(matches) != 1:
            missing.append("need_exact_retained_row")
        elif year and review is not None:
            expected = {k: v for k, v in dict(field, **review).items() if k != "original_url"}
            expected["literal_url"] = href
            if any(matches[0].get(k) != v for k, v in expected.items()):
                missing.append("need_exact_reviewed_occurrence")
        if missing:
            result["gaps"].append(dict(field, missing=missing))
            continue
        witness = dict(field, **review, recipe=RECIPE, source_url=url, input_sha256=sha, metadata_sha256=meta_sha,
                       edition=edition["date"], issue_id=item, publication_date=md["date"],
                       date_url="https://archive.org/metadata/" + item, date_basis=basis, publication=md["title"],
                       entry_location=f"{locator}, heading {field['heading']}, rating {field['rating']}")
        entry = dict(year=year, selector=dict(locator=locator, position=["byte", offset],
                                              hostname=host, reference=href), witness=witness)
        if year_span is not None:
            witness.update(issue_years=years, issue_year_locator=result["issue_year_locator"])
            entry["issue_years"] = years
        result["entries"].append(entry)
    return result


def spec(task, entry):
    """Describe an eligible entry to the controller, separate from policy approval."""
    w, selector, y = entry["witness"], entry["selector"], entry["year"]
    years = w.get("issue_years", [y])
    require(w["recipe"] == RECIPE and task["source_url"] == w["source_url"]
            and task["input"]["sha256"] == w["input_sha256"]
            and y in YEARS and y == int(w["edition"][:4]) and w["listing"]
            and entry.get("issue_years", [y]) == years
            and years in ([y], [y, y + 1]) and all(value in YEARS for value in years)
            and (len(years) == 1 or w.get("issue_year_locator"))
            and w["entry_relation"] == "reviewed_website" and w["entry_context"]
            and w["entry_context_locator"]
            and selector["reference"] == w["original_url"] and selector["position"] == ["byte", w["byte_offset"]]
            and selector["hostname"] == w["hostname"] == url_host(w["original_url"]),
            "periodical directory binding mismatch")
    result = dict(id=RECIPE + "-" + w["input_sha256"][:16], profile="reviewed_directory",
                  source_url=w["source_url"], input_sha256=w["input_sha256"],
                  edition_year=y, entry_relation="reviewed_website",
                  source_authority="Power Play editorial website reviews, named and individually rated sites",
                  reviewer="D140/" + RECIPE, date_locator=w["date_url"] + " metadata.date, " + w["date_basis"]
                  + ((", " + w["issue_year_locator"]) if len(years) > 1 else ""),
                  year_semantics=("Publication year of the rated website entry, with no carry-forward."
                                  if len(years) == 1 else
                                  "Each explicitly witnessed issue year of the rated website entry; no carry-forward."),
                  reason="Exact literal address field in the magazine's rubric for named website reviews.")
    if len(years) > 1:
        result["issue_years"] = years
    return result


def retained_targets(db, index, prior=()):
    """Rank missing originals from a local D139 read-only source-ledger connection.

    Consider only known layouts or issues explicitly described as web guides.
    Group likely reprints by normalized title/year for sampling only. Never
    transfer the source identity, date or row of one copy to another.
    """
    groups, stats = {}, Counter()
    for item, metadata, n in db.execute("SELECT id,meta,n FROM issues WHERE n>0"):
        publication = str(json.loads(metadata).get("publication", ""))
        if not item.startswith("powerplaymagazine-") and not _TOPIC.search(publication):
            continue
        stats.update(issues=1, references=n)
        rows = {}
        for data, in db.execute("SELECT data FROM observations WHERE id=? ORDER BY seq", (item,)):
            row = json.loads(zlib.decompress(data))
            stats["literal"] += int(bool(row.get("literal_url")))
            gap = target(row, index, prior)
            if gap:
                require(gap["edition"] == item, "mixed issue rows")
                rows.setdefault((gap["publication_year"], gap["hostname"]), gap)
        if rows:
            key = re.sub(r"(?i)^ERIC\s+ED\d+:\s*", "", publication).strip().casefold().rstrip(".")
            row = next(iter(rows.values()))
            groups.setdefault((row["publication_year"], key), []).append(
                dict(item=item, publication=publication, gaps=list(rows.values()), count=len(rows)))
    plans = []
    for options in groups.values():
        top, *copies = sorted(options, key=lambda r: (-r["count"], r["item"]))
        plans.append(dict(top, alternative_ids=[c["item"] for c in copies]))
    return dict(stats=dict(stats), issues=sorted(plans, key=lambda r: (-r["count"], r["item"])))
