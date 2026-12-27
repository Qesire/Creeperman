"""Review individual LabourStart weekly awards. A mixed archive has no common year."""
from __future__ import annotations

from collections import Counter
from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page

RECIPE = "labour-week-v1"
URL = "https://www.labourstart.org/labour22.html"
_TITLE = "LabourStart: Labour Web Site of the Week - Previous Weeks"
_SCOPE = "This is the list of 1996-1997 winners only."


def _date(stamp):
    match = re.fullmatch(r"([1-9]|[12][0-9]|3[01]) ([A-Za-z]+) (199[67])", stamp)
    if not match or match[2] not in _MONTHS:
        return None
    try:
        day = date(int(match[3]), _MONTHS.index(match[2])+1, int(match[1]))
    except ValueError:
        return None
    # The weekly archive begins on Thursday, 14 November 1996.
    if day.weekday() == 3 and date(1996, 11, 14) <= day <= date(1997, 12, 25):
        return day


def _fields(page, section, heading):
    if heading.tag == "h4":
        # The earliest awards keep date, linked title and printed address
        # together in a single heading, separated by line breaks.
        fields = page.within(heading)
        if [tag.tag for tag in fields] != ["br", "a", "br", "br"]:
            return
        first, link, middle, last = fields
        if middle.start >= link.end or last.start != link.end:
            return
        if (_norm("".join(page.parts[first.text_end:link.text_start]))
                or _norm("".join(page.parts[link.text_end:last.text_start]))):
            return
        return page.text(link), link, _norm("".join(page.parts[last.text_end:heading.text_end]))

    # Later awards have a date, a site title and the printed URL as the
    # first link. Skip multi-winner stories and links inside the review.
    if heading.end != heading.start+1 or heading.end >= section.end:
        return
    title = page.tags[heading.end]
    if title.tag != "h3" or any(t.tag != "br" for t in page.within(title)):
        return
    if _norm("".join(page.parts[heading.text_end:title.text_start])):
        return
    start = title.end
    if [t.tag for t in page.tags[start:start+2]] == ["img", "br"]:
        start += 2
    if start >= section.end:
        return
    link = page.tags[start]
    if link.tag != "a" or page.within(link) or _norm("".join(page.parts[title.text_end:link.text_start])):
        return
    if _norm("".join(page.lines[link.line])) != page.text(link):
        return
    return page.text(title), link, page.text(link)


def entries(url, body):
    """Return only single winners with a date and a matching printed URL."""
    require(isinstance(body, bytes), "LabourStart needs original bytes")
    if url != URL:
        return []
    try:
        page = _Page(body)
    except UnicodeDecodeError:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    sections = [t for t in page.find("div") if t.has("text")]
    if page.title() != _TITLE or len(sections) != 1:
        return []
    section, = sections
    if not page.text(section).startswith(_SCOPE):
        return []
    dates = []
    for heading in page.within(section):
        if heading.tag not in ("h4", "h5"):
            continue
        stamp = _norm("".join(page.lines[heading.line]))
        if day := _date(stamp):
            dates.append((heading, stamp, day))
    counts = Counter(day for _, _, day in dates)
    rows = []
    for heading, stamp, day in dates:
        if counts[day] != 1:
            continue
        fields = _fields(page, section, heading)
        if not fields:
            continue
        listing, link, printed = fields
        if (not listing or _ERROR.fullmatch(listing) or printed != link.attrs.get("href")
                or not printed.isascii() or len(printed) > 16384 or any(ord(c) < 32 for c in printed)
                or re.match(r"https?://[^/?#]*@", printed, re.I)):
            continue
        row = _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(),
                     issue=_TITLE, listing=listing, displayed_url=printed,
                     date_location=heading.at, entry_location=f"a[href] {link.at}",
                     date_basis=f"{_TITLE}, {heading.tag} {heading.at} {stamp}")
        if row:
            rows.append(row)
    return rows
