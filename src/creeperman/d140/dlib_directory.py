"""Review the dated two-column Pointers directory in D-Lib Magazine.

The issue dates the editorial selection. Dates in conference and book
titles describe those works and do not establish another year for a site.
"""
from __future__ import annotations

import hashlib
import re

from .common import require
from .issue_catalogs import ARCHIVE, DLIB, ISSUES, PAGES
from .ncsa_directory import _match
from .publisher_directories import _entry, _ERROR, _norm, _Page

RECIPE = "dlib-pointers-v1"
ROOT = ARCHIVE+"dlib/"
_ISSUES = {PAGES[k].replace("contents.html", "clips.html"): (DLIB[family], number, month)
           for k, (family, number, month) in ISSUES.items()}


class _ClipsPage(_Page):
    def handle_endtag(self, tag):
        # February 2000 closes FONT twice in its first row. A stray
        # formatting end tag must not close the surrounding table.
        if tag in ("font", "p", "a", "b", "i", "em", "strong"):
            for name, _ in reversed(self.stack):
                if name == tag:
                    break
                if name in ("table", "tr", "td"):
                    return
        super().handle_endtag(tag)


def _directory(page, date):
    if page.title() != f"D-Lib ({date}) -- Clips and Pointers":
        return None
    headers = page.find("h3")
    if (not headers or page.text(headers[0]) != f"D-Lib Magazine {date}"
            or any(page.text(h).startswith("D-Lib Magazine ") for h in headers[1:])):
        return None
    markers = [a for a in page.find("a") if (a.attrs.get("name") or "").lower() == "pointers"]
    if len(markers) != 1 or "href" in markers[0].attrs:
        return None
    headings = [t for t in headers if page.text(t).casefold() == "pointers in this column"]
    if len(headings) != 1 or markers[0] not in page.within(headings[0]):
        return None
    heading, = headings
    # A blank paragraph before the table is usual. Stop at the next
    # unrelated section rather than searching the rest of the page.
    i = heading.end
    while i < len(page.tags) and page.tags[i].tag in ("p", "br"):
        i += 1
    if i == len(page.tags) or page.tags[i].tag != "table":
        return None
    table = page.tags[i]
    if (_norm("".join(page.parts[heading.text_end:table.text_start]))
            or page.find("table", table) or page.find("h3", table)):
        return None
    return headers[0], heading, table


def entries(url, body):
    require(isinstance(body, bytes), "D-Lib directory needs original bytes")
    if url not in _ISSUES:
        return []
    year, month, label = _ISSUES[url]
    period = f"{label} {year}"
    try:
        page = _ClipsPage(body)
    except UnicodeDecodeError:
        page = _ClipsPage(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    directory = _directory(page, period)
    if not directory:
        return []
    masthead, heading, table = directory
    result = []
    for row in page.find("tr", table):
        cells = page.find("td", row)
        if (len(cells) != 2 or cells[0].end > cells[1].start
                or page.find("tr", row) or page.find("a", cells[0])):
            continue
        listing = page.text(cells[0])
        if not listing or _ERROR.fullmatch(listing):
            continue
        for link, address, match in _addresses(page, cells[1]):
            item = _entry(page, url, link, RECIPE, year, edition=f"{year}-{month:02d}", issue=page.title(),
                          period=period, listing=listing, displayed_url=address, url_match=match,
                          section=page.text(heading), date_location=masthead.at,
                          date_basis=f"{page.title()}, h3 {masthead.at} {page.text(masthead)}",
                          entry_location=f"pointers {heading.at}, table {table.at}, tr {row.at}, a[href] {link.at}")
            if item:
                result.append(item)
    return result


def _addresses(page, cell):
    links = page.find("a", cell)
    if not 1 <= len(links) <= 2:
        return []
    if len(links) == 2:
        # February 1998 prints two conference sites, each on its own line.
        if [t.tag for t in page.tags[links[0].end:links[1].start]] != ["br"]:
            return []
    result = []
    cursor = cell.text_start
    for link in links:
        address = page.text(link)
        href = link.attrs.get("href") or ""
        if (not address or _norm("".join(page.parts[cursor:link.text_start]))
                or not href or not href.isascii() or len(href) > 16384 or re.search(r"[\x00-\x1f\x7f]", href)
                or re.match(r"https?://[^/?#]*@", href, re.I)):
            return []
        match = _match(href, address)
        if not match:
            return []
        result.append((link, address, match))
        cursor = link.text_end
    return [] if _norm("".join(page.parts[cursor:cell.text_end])) else result
