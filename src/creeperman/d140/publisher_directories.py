"""Per-entry evidence for dated, publisher-curated website lists.

This module proposes selectors.  The controller still binds the authenticated
original and parser row, verifies eligibility and applies the frozen B and live A.
No link in narrative text inherits a year simply from its page.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import date
from html.parser import HTMLParser

from ..core import YEARS, url_host
from .common import fingerprint, require

SCOUT = "https://scout.wisc.edu/report/"
PRINT = "https://dir.pastinter.net"
_SCOUT_URL = re.compile(re.escape(SCOUT) + r"(\d{4})/(\d{2})(\d{2})")
_DETAIL = re.compile(r"/url/[a-f0-9]{24}")
_BOOK = re.compile(r"/books/([0-9]{10,13})")
_MONTHS = ("January February March April May June July August September October "
           "November December").split()
_VOID = set("area base br col embed hr img input link meta param source track wbr".split())
_BOUNDARY = set("p br div hr li tr td th h1 h2 h3 h4 h5 h6 section article".split())
_SKIP = set("script style template noscript nav footer aside svg".split())
_NON_LISTING = {"error", "navigation", "pager", "deleted", "toolbar"}
_ERROR = re.compile(r"(?:HTTP\s+)?[45]\d\d(?:\s+(?:not found|forbidden|internal server error))?"
                    r"|(?:page |site )?not found|error", re.I)


def _norm(value):
    return " ".join(value.split())


@dataclass
class _Tag:
    tag: str
    attrs: dict
    pos: tuple
    start: int
    text_start: int
    line: int
    end: int = 0
    text_end: int = 0

    def has(self, token):
        return token in (self.attrs.get("class") or "").split()

    @property
    def at(self):
        return "%d:%d" % self.pos


class _Page(HTMLParser):
    """Retain source positions, field boundaries and text, without repairing HTML."""

    def __init__(self, raw):
        super().__init__(convert_charrefs=True)
        self.sha256 = hashlib.sha256(raw).hexdigest()
        self.tags, self.stack, self.parts = [], [], []
        self.lines = [[]]
        self.feed(raw.decode("utf-8"))
        self.close()
        while self.stack:
            self._pop()

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag in _BOUNDARY:
            self.lines.append([])
        hidden = (self.stack and self.stack[-1][1] is None or tag in _SKIP
                  or "hidden" in fields or fields.get("aria-hidden") == "true"
                  or fields.get("role") == "navigation"
                  or _NON_LISTING.intersection((fields.get("class") or "").lower().split())
                  or _ERROR.fullmatch(fields.get("data-status") or "")
                  or re.search(r"display\s*:\s*none\b", fields.get("style") or "", re.I)
                  or len(fields) != len(attrs))
        item = None
        if not hidden:
            item = _Tag(tag, fields, self.getpos(), len(self.tags), len(self.parts), len(self.lines) - 1)
            self.tags.append(item)
        if tag not in _VOID:
            self.stack.append((tag, item))
        elif item:
            item.end, item.text_end = len(self.tags), len(self.parts)

    def handle_data(self, data):
        if not self.stack or self.stack[-1][1] is not None:
            self.parts.append(data)
            self.lines[-1].append(data)

    def _pop(self):
        tag, item = self.stack.pop()
        if item:
            item.end, item.text_end = len(self.tags), len(self.parts)
        if tag in _BOUNDARY:
            self.lines.append([])

    def handle_endtag(self, tag):
        if tag in _VOID:
            return
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i][0] == tag:
                while len(self.stack) > i:
                    self._pop()
                return

    def text(self, tag):
        return _norm("".join(self.parts[tag.text_start:tag.text_end]))

    def within(self, tag):
        return self.tags[tag.start + 1:tag.end]

    def find(self, name, tag=None):
        return [t for t in (self.within(tag) if tag else self.tags) if t.tag == name]

    def rows(self):
        # Layout tables surround the results. Do not fuse adjacent/nested rows.
        for row in self.find("tr"):
            if not self.find("tr", row):
                yield row

    def title(self):
        tags = self.find("title")
        return self.text(tags[0]) if len(tags) == 1 else ""


def _entry(page, url, link, recipe, year, **witness):
    href = link.attrs.get("href")
    if not href or not re.match(r"(?i)https?://", href) or re.search(r"[\s<>\\]", href):
        return None
    try:
        host = url_host(href)
    except (ValueError, UnicodeError):
        return None
    if not host:
        return None
    return dict(year=year, selector=dict(locator="document", position=list(link.pos),
                                        hostname=host, reference=href),
                witness=dict(recipe=recipe, source_url=url, input_sha256=page.sha256,
                             original_url=href, hostname=host, **witness))


def _scout(page, url, match):
    try:
        edition = date(*map(int, match.groups()))
    except ValueError:
        return
    if edition.year not in YEARS:
        return
    stamp = rf"{_MONTHS[edition.month - 1]} 0?{edition.day}[.,]\s*{edition.year}"
    title = page.title()
    if not re.fullmatch(rf"The Scout Report (?:- {stamp}|-- Volume \d+, Number \d+) \| Internet Scout",
                        title, re.I):
        return
    bodies = [t for t in page.tags if t.has("field-name-body")]
    if len(bodies) != 1:
        return
    tags = page.within(bodies[0])
    # Early June 1996 issues use a plain h3 for the masthead date.
    dates = [t for t in tags if t.has("publication_date")]
    if not dates:
        dates = [t for t in tags if t.tag in ("h2", "h3")][:1]
    if len(dates) != 1 or not re.fullmatch(stamp, page.text(dates[0]), re.I):
        return
    masthead = dates[0]
    marker = heading = None
    for tag in tags:
        if tag.start <= masthead.start:
            continue
        if tag.tag in ("strong", "b"):
            if marker is None or heading is None:
                heading = tag
        if tag.tag != "a":
            continue
        name = (tag.attrs.get("name") or "").lstrip("#")
        href = tag.attrs.get("href") or ""
        if name or href.lower() in ("#contents", "#top"):
            # A title can contain the item anchor, or follow it.
            marker = tag if re.fullmatch(r"[1-9]\d*", name) else None
            if not heading or heading.end <= tag.start:
                heading = None
        if (not marker or not heading or not href or not page.text(heading)
                or _ERROR.fullmatch(page.text(heading))):
            continue
        # A website field is a standalone displayed address. Disallow a URL
        # embedded in a sentence, a bare modern navigation link or a redirect.
        if page.text(tag) != href or _norm("".join(page.lines[tag.line])) != href:
            continue
        yield _entry(page, url, tag, "scout-v1", edition.year, edition=edition.isoformat(),
                     listing=page.text(heading), issue=title, item=marker.attrs["name"],
                     entry_location=f"item {marker.at}, heading {heading.at}, a[href] {tag.at}",
                     date_basis=f"{title}, masthead {masthead.at} {page.text(masthead)} and issue path {url}")


def _book_rows(page, path):
    if path == "/books":
        if page.title() != "Books - pastinter.net directory":
            return
        for row in page.rows():
            names = page.find("b", row)
            fields = page.find("span", row)
            isbn = [page.text(t)[6:] for t in fields if page.text(t).startswith("ISBN: ")]
            stamps = [t for t in fields if page.text(t).startswith("Publication date: ")]
            if len(names) == len(isbn) == len(stamps) == 1:
                yield page.text(names[0]), isbn[0], page.text(stamps[0]).removeprefix("Publication date: "), row, stamps[0]
    elif match := _BOOK.fullmatch(path):
        fields = {}
        for row in page.rows():
            keys, vals = page.find("th", row), page.find("td", row)
            if len(keys) == len(vals) == 1:
                key = page.text(keys[0])
                if key in fields:
                    return
                fields[key] = vals[0]
        if not {"Book title", "ISBN", "Publication date"} <= fields.keys():
            return
        name = page.text(fields["Book title"])
        isbn = page.text(fields["ISBN"]).split(" ")[0]
        if match[1] == isbn and page.title() == f"Details for {name} - pastinter.net directory":
            yield name, isbn, page.text(fields["Publication date"]), fields["Book title"], fields["Publication date"]


def books(url, body):
    """Read the publisher's /books or /books/<ISBN> witness, keyed by exact title.

    ISBNs in this archive are not unique. An ambiguous title is ineligible.
    Retain these catalogue bytes alongside the entry pages for later replay.
    """
    require(url.startswith(PRINT + "/books") and isinstance(body, bytes), "unknown publisher catalogue")
    page, accepted, seen = _Page(body), {}, set()
    for name, isbn, stamp, row, field in _book_rows(page, url[len(PRINT):]):
        if name in seen:
            accepted.pop(name, None)
            continue
        seen.add(name)
        if (name and re.fullmatch(r"\d{10,13}", isbn) and re.fullmatch(r"\d{4}(?:0[1-9]|1[012])", stamp)
                and int(stamp[:4]) in YEARS):
            accepted[name] = dict(title=name, isbn=isbn, publication=stamp, catalog=url,
                                  catalog_sha256=page.sha256, title_location=row.at, date_location=field.at)
    return accepted


def _printed_rows(page, path):
    live = [a for a in page.find("a") if page.text(a) == "Visit live"]
    if (path.startswith("/search?") and page.title().startswith("Search Results for ")
            and page.title().endswith(" - pastinter.net directory")):
        for row in page.rows():
            fields = page.find("span", row)
            sites = [t for t in fields if t.has("url")]
            links = [a for a in live if row.start < a.start < row.end]
            if len(sites) != 1 or len(links) != 1 or page.text(sites[0]) != links[0].attrs.get("href"):
                continue
            names = [b for b in page.find("b", row) if sites[0].start < b.start < links[0].start]
            for i, name in enumerate(names):
                limit = names[i + 1].start if i + 1 < len(names) else links[0].start
                labels = [page.text(t) for t in fields if name.end <= t.start < limit
                          and page.text(t).startswith("Title:")]
                if len(labels) == 1 and not _ERROR.fullmatch(labels[0][6:].strip()):
                    yield page.text(name), labels[0], name, links[0]
    elif _DETAIL.fullmatch(path) and len(live) == 1:
        link = live[0]
        label = "Details for " + (link.attrs.get("href") or "")
        if not (page.title() == label + " - pastinter.net directory"
                and any(page.text(t) == label and t.start < link.start for t in page.find("h3"))):
            return
        for table in page.find("table"):
            if table.start < link.start or [page.text(t) for t in page.find("th", table)] != [
                    "Book Title", "URL Information in book"]:
                continue
            for row in page.find("tr", table):
                cells = page.find("td", row)
                if (len(cells) == 2 and page.text(cells[1]).startswith("URL Title:")
                        and not _ERROR.fullmatch(page.text(cells[1])[10:].split("URL Category:")[0].strip())):
                    yield page.text(cells[0]), page.text(cells[1]), cells[0], link


def _printed(page, url, catalog):
    selected = {}
    for title, label, field, link in _printed_rows(page, url[len(PRINT):]):
        book = catalog.get(title)
        if not book or book["title"] != title:
            continue
        stamp = book["publication"]
        if not re.fullmatch(r"\d{4}(?:0[1-9]|1[012])", stamp) or int(stamp[:4]) not in YEARS:
            continue
        year = int(stamp[:4])
        # One row may cite editions of several years. Keep the full set of
        # corroborating books but emit each selector only once per year.
        key = year, link.pos
        if key in selected:
            selected[key]["witness"]["corroborating"].append(dict(book, location=field.at))
            continue
        entry = _entry(page, url, link, "pastinter-v1", year,
                       listing=f"{title} — {label}", edition=stamp, book=book, corroborating=[],
                       entry_location=f"book {field.at}, Visit live a[href] {link.at}",
                       date_basis=f"{title}, Publication date {stamp} at {book['catalog']} {book['date_location']}")
        if entry:
            selected[key] = entry
    yield from selected.values()


def entries(url, body, *, catalog=None):
    """Return {year, selector, witness} proposals for one retained HTML body.

    To compile an operator review, group by (source URL, input SHA-256, year).
    Match each selector to exactly one actual parser row, adding line and
    row_sha256. A book catalogue must come from books(), never from the worker.
    """
    require(isinstance(body, bytes), "publisher evidence needs original bytes")
    if match := _SCOUT_URL.fullmatch(url):
        return [e for e in _scout(_Page(body), url, match) if e]
    if url.startswith(PRINT + "/") and catalog:
        return list(_printed(_Page(body), url, catalog))
    return []


def spec(task, entry):
    """Build one source/year spec. This is a recipe ID, not an independent signoff."""
    witness, year = entry["witness"], entry["year"]
    source, sha = task["source_url"], task["input"]["sha256"]
    require(source == witness["source_url"] and sha == witness["input_sha256"]
            and entry["selector"]["reference"] == witness["original_url"]
            and entry["selector"]["hostname"] == witness["hostname"] == url_host(witness["original_url"])
            and year in YEARS and year == int(witness["edition"][:4]), "publisher witness mismatch")
    recipe = witness["recipe"]
    if recipe == "scout-v1":
        require(source == SCOUT + date.fromisoformat(witness["edition"]).strftime("%Y/%m%d"),
                "Scout edition mismatch")
        authority = "Internet Scout, University of Wisconsin, The Scout Report"
        locator = witness["date_basis"]
        reason = "Explicit website address field in an individually titled, numbered Scout Report listing."
    else:
        require(recipe == "pastinter-v1" and source.startswith(PRINT + "/")
                and witness["book"]["publication"] == witness["edition"], "unknown publisher recipe")
        authority = "Pastinter Internet directory books, exact named print editions transcribed by Pastinter"
        locator = "Publication date of each exact title, identified by catalogue URL, SHA-256 and field in witness"
        reason = "Explicit website field in a named Internet directory, matched to its dated publisher catalogue."
    return dict(id=f"{recipe}-{fingerprint([source, sha, year])[:20]}", profile="reviewed_directory",
                source_url=source, input_sha256=sha, edition_year=year, entry_relation="listed_website_entry",
                source_authority=authority, reviewer=f"D140/publisher-directory/{recipe}", date_locator=locator,
                year_semantics="Calendar year of this dated website listing. No creation date or carry-forward.",
                reason=reason)
