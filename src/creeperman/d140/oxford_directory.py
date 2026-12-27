"""Review Oxford CTI's signed selections, separate from navigation and general links."""
from __future__ import annotations

from datetime import date
import hashlib
import re

from ..core import HOST
from .common import require
from .historical_indexes import MONTHS, route
from .publisher_directories import _entry, _ERROR, _norm, _Page

RECIPE = "oxford-cti-v1"
_TITLE = "CTI Textual Studies - Web Sites of The Month"
_SPECIAL = "Web Sites of the Month December 1999 - The Millennium and Apocalyptic Visions"
_MONTHS = ("may", "june", "july", "aug", "sept", "oct", "nov", "dec")
_MIRRORS = ("European Site:", "US mirror site:", "Australian (primary) site:")


def _issue(page, month, slug):
    name = MONTHS[month-1]
    if page.title() not in (_TITLE, f"{_TITLE} - {name} 1999", f"{_TITLE} - {name} '99"):
        return None
    tables = page.find("table")
    if len(tables) != 2 or tables[0].end > tables[1].start:
        return None
    headings = [td for td in page.find("td") if page.text(td).startswith("Web Sites of the Month")]
    special = month == 12 and len(headings) == 1 and page.text(headings[0]) == _SPECIAL
    if (len(headings) != 1 or headings[0] not in page.find("td", tables[0])
            or (not special and page.text(headings[0]) != f"Web Sites of the Month {name} 1999")):
        return None
    # The maintenance date can be later than the issue. Require consistency
    # within 1999, never use it to date the listed sites.
    notes = [t for t in page.find("p") if "This page last modified:" in page.text(t)]
    if len(notes) != 1 or notes[0].start < tables[1].end:
        return None
    stamp = re.search(r"This page last modified: *([0-9]{1,2}) (\w+) 1999 The URL of this page is "
                      rf"http://info\.ox\.ac\.uk/ctitext/news/{slug}(?:\.html?)?$", page.text(notes[0]))
    if not stamp or stamp[2] not in MONTHS:
        return None
    try:
        revised = date(1999, MONTHS.index(stamp[2])+1, int(stamp[1]))
    except ValueError:
        return None
    if revised.month >= month:
        return headings[0], tables[1], special
    return None


def _links(page, cell, special):
    images = page.find("img", cell)
    headings = [t for t in page.find("font", cell) if t.attrs.get("size") == "+1"]
    links = page.find("a", cell)
    if special:
        # December uses bold titles and an independently bolded final URL.
        # Only the URL after the signed review is a selection. An inline
        # reference inside the review never becomes a second selection.
        bold = page.find("b", cell)
        if (len(bold) != 2 or len(links) not in (1, 2)
                or page.find("a", bold[-1]) != [links[-1]]
                or page.text(bold[-1]) != page.text(links[-1])
                or bold[0].end > links[0].start):
            return
        headings, links = bold[:1], links[-1:]
    if (len(images) != 1 or images[0].attrs.get("src") != "../at.gif"
            or images[0].attrs.get("alt", "site of the month") != "site of the month"
            or len(headings) != 1 or len(links) not in (1, 3) or page.find("td", cell)):
        return
    heading = headings[0]
    listing = page.text(heading)
    if (not listing or _ERROR.fullmatch(listing) or not page.text(cell).startswith(listing)
            or not images[0].start < heading.start < heading.end <= links[0].start
            or _norm("".join(page.parts[links[-1].text_end:cell.text_end]))):
        return
    # A signed review ends in a printed address or a labelled set of mirrors.
    labels = _MIRRORS if len(links) == 3 else ("",)
    review = _norm("".join(page.parts[heading.text_end:links[0].text_start]))
    signature = re.search(r"\((SS|MF|FC|KW)\) *"+re.escape(labels[0])+r"$", review)
    if (not signature or not review[:signature.start()].strip()
            or re.search(r"\b(?:new|corrected|updated|revised) (?:URL|address)\b", review, re.I)):
        return
    for a, b, label in zip(links, links[1:], labels[1:]):
        if _norm("".join(page.parts[a.text_end:b.text_start])) != label:
            return
    for link, label in zip(links, labels):
        href = link.attrs.get("href") or ""
        if (not href or href != page.text(link) or not href.isascii()
                or re.match(r"https?://[^/?#]*@", href, re.I) or any(ord(c) < 32 for c in href)):
            continue
        yield link, listing, signature[1], label


def entries(url, body):
    require(isinstance(body, bytes), "CTI directory needs original bytes")
    match = route("oxford", url)
    if not match:
        return []
    slug = match[1].split(".")[0]
    month = _MONTHS.index(slug)+5
    try:
        page = _Page(body)
    except UnicodeDecodeError:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    issue = _issue(page, month, slug)
    if not issue:
        return []
    heading, table, special = issue
    result = []
    for cell in page.find("td", table):
        for link, listing, author, label in _links(page, cell, special):
            entry = _entry(page, url, link, RECIPE, 1999, edition=f"1999-{month:02d}",
                           issue=page.title(), listing=listing, reviewer=author, address_label=label,
                           displayed_url=page.text(link), date_location=heading.at,
                           entry_location=f"td {cell.at}, a[href] {link.at}",
                           date_basis=f"{page.title()}, td {heading.at} {page.text(heading)}")
            # If the title itself names a different host, leave the case
            # for human review even if the link text repeats the address.
            if entry and (not HOST.fullmatch(listing.lower()) or listing.lower() == entry["selector"]["hostname"]):
                result.append(entry)
    return result
