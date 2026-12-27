"""Per-winner review evidence for two Webby Awards press releases.

The release dateline timestamps the publisher's list. The retrospective
1997 wording in the first release does not assign any site a second year.
"""
from __future__ import annotations

from collections import Counter
import re

from ..extract import References
from ..source_review import directory_entry_selector
from .common import require
from .issue_catalogs import PRESS, WEBBY
from .publisher_directories import _ERROR, _Page, _norm

RECIPE = "webby-winners-v1"
URLS = {year: PRESS+slug+"/" for year, slug, _ in WEBBY.values()}
_DATES = {1998: ("1998-03-06", "San Francisco (March 6, 1998)"),
          2000: ("2000-05-11", "SAN FRANCISCO, CA (May 11, 2000)")}
_MARKERS = {
    1998: ("*** List of 1998 Webby Award Winners ***", "*** List of 1998 People’s Voice Awards Winners ***",
           "About The Webby Awards®"),
    2000: ("Webby Awards 2000 Winners", "People’s Voice Winners", "About the Webby Awards"),
}
_CATEGORIES = {
    1998: set("ARTS COMMUNITY EDUCATION FILM GAMES HEALTH HOME LIVING MONEY/BUSINESS MUSIC NEWS POLITICS/LAW "
              "PRINT/ZINES RADIO SCIENCE SPORTS TRAVEL TV WEIRD".split()),
    2000: set("Activism Arts Broadband Commerce Community Education Fashion Film Finance Games Health Humor Kids "
              "Living Music News Radio Science Services Sports Travel Television TV Weird".split())
          | {"Personal Web Site", "Personal Web Sites", "Politics and Law", "Politics & Law",
             "Print and Zines", "Print & Zines", "Technical Achievement"},
}


class _Visible(References):
    """Keep only plain paragraphs, keyed by the native scanner's text offsets."""

    def __init__(self, body):
        super().__init__()
        self.rows = {}
        self.current = None
        self.feed(body.decode("utf-8"))
        self.close()
        self.printed = {row["position"][1]: row for row in self.drain_literals()
                        if row.get("kind") == "text_url" and row["extraction"]["status"] == "accepted"}

    def handle_starttag(self, tag, attrs):
        if tag == "p":
            self.current = self.getpos()
            self.rows[self.current] = []
        elif self.current and (tag != "br" or attrs):
            self.rows.pop(self.current)
            self.current = None
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag == "p":
            self.current = None
        super().handle_endtag(tag)

    def handle_data(self, data):
        if self.current and data.strip() and not self.hidden_depth:
            self.rows[self.current].append((self.visible_offset, data))
        super().handle_data(data)


def _bold(page, paragraph):
    tags = page.within(paragraph)
    if len(tags) == 1 and tags[0].tag == "b" and page.text(tags[0]) == page.text(paragraph):
        return page.text(tags[0])


def _sections(page, year, title):
    headers = page.find("h2")
    contents = [t for t in page.find("div") if t.has("post_content") and t.has("text-content")]
    if (page.title() != title+" | The Webby Awards" or len(contents) != 1 or len(headers) != 1
            or page.text(headers[0]) != title or headers[0].end > contents[0].start):
        return
    paras = page.find("p", contents[0])
    stamps = [p for p in paras if re.match(r"(?i)^San Francisco(?:, CA)? \(", page.text(p))]
    edition, dateline = _DATES[year]
    if len(stamps) != 1 or not page.text(stamps[0]).startswith(dateline+" – "):
        return
    if year == 1998:
        subtitles = [p for p in paras if page.text(p).startswith("OF THE BEST WEB SITES OF ")]
        if (len(subtitles) != 1 or page.text(subtitles[0]) != "OF THE BEST WEB SITES OF 1997"
                or subtitles[0].end > stamps[0].start):
            return
    bounds = []
    for i, label in enumerate(_MARKERS[year]):
        # The 2000 "About" heading shares a paragraph with explanatory text.
        matches = []
        for j, p in enumerate(paras):
            tags = page.within(p)
            if tags and tags[0].tag == "b" and page.text(tags[0]) == label and (i == 2 or _bold(page, p)):
                matches.append(j)
        if len(matches) != 1:
            return
        bounds.append(matches[0])
    if not (bounds[0] < bounds[1] < bounds[2] and stamps[0].end <= paras[bounds[0]].start):
        return
    for left, right in zip(bounds, bounds[1:]):
        yield stamps[0], edition, dateline, paras[left], paras[left+1:right]


def _winners(year, page, visible, paragraphs):
    if year == 1998:
        for label, para in zip(paragraphs, paragraphs[1:]):
            category = _bold(page, label)
            rows = visible.rows.get(para.pos)
            if category in _CATEGORIES[year] and rows and len(rows) == 1 and label.end == para.start:
                yield category, para, *rows[0]
    else:
        for para in paragraphs:
            for offset, text in visible.rows.get(para.pos, ()):
                category, sep, fields = text.partition(",")
                if sep and category.strip() in _CATEGORIES[year]:
                    yield category.strip(), para, offset+len(category)+1, fields


def entries(url, body):
    """Join explicit winner fields to printed URLs, excluding narrative mentions."""
    require(isinstance(body, bytes), "Webby releases require original bytes")
    scope = next(((year, title) for year, _, title in WEBBY.values() if url == URLS[year]), None)
    if not scope:
        return []
    year, title = scope
    page = _Page(body)
    result = []
    visible = _Visible(body)
    for stamp, edition, dateline, header, paras in _sections(page, year, title):
        rows = list(_winners(year, page, visible, paras))
        counts = Counter(r[0] for r in rows)
        for category, para, offset, fields in rows:
            marker = re.search(r"https?://", fields)
            if not marker or counts[category] != 1:
                continue
            name, href = fields[:marker.start()], fields[marker.start():].rstrip()
            if ("://" in name or (name and not (name[-1].isspace() or year == 2000 and name[-1] == ","))
                    or not href.isascii() or re.search(r"[\s<>\\\x00-\x1f\x7f]", href)):
                continue
            if year == 2000 and not name.rstrip().endswith(","):
                # The People's Voice list has one missing comma and one
                # URL-only field. Do not invent a title for the latter.
                if (page.text(header) != _MARKERS[year][1] or
                        (category, bool(_norm(name))) not in {("Activism", True), ("Print & Zines", False)}):
                    continue
            name = _norm(name).removesuffix(",").strip()
            if "," in name or _ERROR.fullmatch(name) or (not name and category != "Print & Zines"):
                continue
            item = visible.printed.get(offset + marker.start())
            if (not item or item["raw_reference"] != href or item["original_url"] != href
                    or item["extraction"]["reconstruction"]):
                continue
            selector = directory_entry_selector(dict(item, locator="document"))
            witness = dict(recipe=RECIPE, source_url=url, input_sha256=page.sha256, original_url=href,
                           hostname=selector["hostname"], edition=edition, issue=title, listing=name or href,
                           category=category, section=page.text(header), date_location=stamp.at,
                           entry_location=f"section {header.at}, p {para.at}, visible character {item['position'][1]}",
                           date_basis=f"{title}, dateline p {stamp.at} {dateline}, {page.text(header)}")
            if year == 1998:
                witness["retrospective"] = "OF THE BEST WEB SITES OF 1997"
            result.append(dict(year=year, selector=selector, witness=witness))
    return result
