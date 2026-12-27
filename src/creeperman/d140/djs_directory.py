"""Review a single named DJS Hotlink beside its own weekly date range."""
from __future__ import annotations

from collections import Counter
from datetime import date
import hashlib
import re

from .common import require
from .crln_archive import _JournalPage, _href
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm
from .reference_guides import ROOTS

RECIPE = "djs-hotlink-week-v1"
ROOT = ROOTS["djsmap"]
_PAGE = re.compile(r"https://www\.djsmapping\.com/hotlinks(9[6-8]|0[01])\.shtml")
_MENU = "Click here to see all the hotlinks from Previous Years:"
_WEEK = re.compile(r"Hot ?link for ([0-9]{1,2})(?: ([A-Za-z]+))?(?:,? ([0-9]{4}))?"
                   r" to ([0-9]{1,2}) ([A-Za-z]+)(?:,? ([0-9]{4}))?:?", re.I)


def issue(url):
    # The 1999 page is the discovery index. Its lookup receipt is not an original.
    match = _PAGE.fullmatch(url)
    if match:
        return int(("19" if match[1][0] == "9" else "20") + match[1])


def _week(label, year):
    match = _WEEK.fullmatch(label)
    if not match or (not match[6] and year != 1996):
        return
    if any(y and int(y) != year for y in (match[3], match[6])):
        return
    try:
        first = date(year, _MONTHS.index(match[2] or match[5])+1, int(match[1]))
        last = date(year, _MONTHS.index(match[5])+1, int(match[4]))
    except ValueError:
        return
    # The first six full weeks close on Saturday. From 18 February 1996
    # onward the boundary is the next Sunday. Skip cross-year selections.
    if first.weekday() == 6 and (last-first).days == (6 if first < date(1996, 2, 18) else 7):
        return first, last


def _section(page, year):
    headers = [p for p in page.find("p") if p.has("header1") and p.start in page.closed]
    labels = [page.text(p) for p in headers]
    title = f"Hotlinks for {year}"
    if year == 1996:
        if not labels or labels[0] != title:
            return
        labels = labels[1:]
        title = "Welcome to Mapping.com"
    if (page.single("title", None) and page.title() == title
            and labels == [_MENU, f"Hotlinks For {year} By Date", _MENU]):
        return headers[-2], headers[-1]


def entries(url, body):
    require(isinstance(body, bytes), "DJS Hotlinks needs original bytes")
    year = issue(url)
    if not year:
        return []
    page = _JournalPage(body.decode("latin1").encode())
    page.sha256 = hashlib.sha256(body).hexdigest()
    section = _section(page, year)
    if not section:
        return []
    heading, end = section
    dates = []
    for tag in page.tags[heading.end:end.start]:
        if not ((year == 1996 and tag.tag == "li")
                or (year in (1997, 1998) and tag.tag == "span" and tag.has("mainbody2")
                    and tag.start in page.closed)
                or (year >= 2000 and tag.tag == "b" and tag.start in page.closed
                    and page.tags[tag.start-1].tag == "li" and page.text(tag) == "Hotlink")):
            continue
        # A label may be followed by one break. Do not search ahead for
        # a substitute if its named link is missing or the item is a list.
        next_tag = page.tags[tag.start+1]
        label = _norm("".join(page.parts[tag.text_start:next_tag.text_start]))
        if week := _week(label, year):
            dates.append((tag, label, week, next_tag))
    counts = Counter(week for _, _, week, _ in dates)
    rows = []
    for tag, label, week, link in dates:
        if counts[week] != 1:
            continue
        if link.tag == "br":
            after = page.tags[link.end]
            if _norm("".join(page.parts[link.text_end:after.text_start])):
                continue
            link = after
        container = page.tags[tag.start-1] if tag.tag == "b" else tag
        if (link.tag != "a" or link.start not in page.closed or link.end >= min(container.end, end.start)
                or page.within(link) or page.tags[link.end].tag != "br"
                or _norm("".join(page.parts[link.text_end:page.tags[link.end].text_start]))):
            continue
        href, listing = _href(link), page.text(link)
        if (not listing or _ERROR.fullmatch(listing) or not href or not href.isascii() or len(href) > 16384
                or re.search(r"[\x00-\x1f\x7f]", href) or re.match(r"https?://[^/?#]*@", href, re.I)):
            continue
        first, last = week
        row = _entry(page, url, link, RECIPE, year, edition=first.isoformat(), through=last.isoformat(),
                     issue=page.text(heading), listing=listing, date_location=tag.at,
                     entry_location=f"a[href] {link.at}",
                     date_basis=f"{page.text(heading)} {heading.at}, {tag.tag} {tag.at} {label}")
        if row and not ("." + row["selector"]["hostname"]).endswith(".djsmapping.com"):
            rows.append(row)
    return rows
