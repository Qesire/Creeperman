"""Identify the daily selection in an Oklahoma botanical links review.

Only the link carrying the printed date can be the reviewed site's address.
Keep the listing and issue coordinates for independent custodian review.
"""
from __future__ import annotations

from collections import Counter
from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page

RECIPE = "botany-day-v1"
ROOT = "https://www.ou.edu/cas/botany-micro/bot-linx/"
_ISSUE = re.compile(re.escape(ROOT) + r"([a-z]{3})(9[6-9]|0[01])\.shtml")
_MONTH = {name[:3].lower(): i for i, name in enumerate(_MONTHS, 1)}
_SERIES = "Scott's Botanical Links"


def _day(stamp, month, year):
    match = re.fullmatch(rf"{_MONTHS[month-1]} ([0-9]{{1,2}}), {year}", stamp)
    if match:
        try:
            return date(year, month, int(match[1]))
        except ValueError:
            return None


def entries(url, body):
    require(isinstance(body, bytes), "botanical directory needs original bytes")
    match = _ISSUE.fullmatch(url)
    if not match or match[1] not in _MONTH:
        return []
    month = _MONTH[match[1]]
    year = int(("19" if match[2].startswith("9") else "20") + match[2])
    try:
        page = _Page(body)
    except UnicodeDecodeError:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    header = _header(page, month, year)
    if not header:
        return []
    dated = [(a, _day(page.text(a), month, year)) for a in page.find("a") if a.start > header.start]
    counts = Counter(day for _, day in dated)
    results = []
    for link, day in dated:
        if not day or counts[day] != 1:
            continue
        href = link.attrs.get("href") or ""
        if (not href or not href.isascii() or len(href) > 16384 or re.search(r"[\x00-\x1f\x7f]", href)
                or re.match(r"https?://[^/?#]*@", href, re.I) or href.startswith(ROOT)):
            continue
        listing = _listing(page, link)
        if not listing or _ERROR.fullmatch(listing):
            continue
        item = _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(),
                      issue=page.title(), listing=listing, date_location=link.at,
                      entry_location=f"a[href] {link.at}",
                      date_basis=f"{page.text(header)} {header.at}, a {link.at} {page.text(link)}")
        if item:
            results.append(item)
    return results


def _header(page, month, year):
    issue = f"{_MONTHS[month-1]} {year}"
    title = _SERIES+"--"+issue
    headings = page.find("h1")
    if page.title() == title and len(headings) == 1 and page.text(headings[0]) == title:
        return headings[0]


def _listing(page, link):
    # In this vintage HTML, DT and DD are usually closed by the next
    # field. Delimit the text using tag offsets rather than the DOM tree.
    if not link.start or page.tags[link.start-1].tag != "dt":
        return
    label = page.tags[link.start-1]
    if _norm("".join(page.parts[label.text_start:link.text_start])):
        return
    if link.end >= len(page.tags) or page.tags[link.end].tag != "dd":
        return
    field = page.tags[link.end]
    title = _norm("".join(page.parts[link.text_end:field.text_start]))
    if not title.startswith("- "):
        return
    end = next((t.text_start for t in page.within(field) if t.tag == "dt"), field.text_end)
    text = _norm("".join(page.parts[field.text_start:end]))
    if re.search(r".+\(\*{1,4}(?:1/2)?\)(?: *-?SR)?$", text):
        return title[2:]
