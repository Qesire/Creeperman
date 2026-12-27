"""Suggest individual NCSA What's New listings for review on the retained 1996 mirror.

An independent custodian must still authenticate the fetched original and
match each selector to a unique native HTML observation. These proposals
neither issue a release nor change the dates in the observation stream.
"""
from __future__ import annotations

from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page

ROOT = "https://www.kitchencloset.com/realstuff/ncsa/whats_new-archive/1996/"
RECIPE = "ncsa-v1"
_ISSUE = re.compile(re.escape(ROOT) + r"whats-new-960([1-6])\.html")
_WEEK = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()


def _day(text, month):
    name = _MONTHS[month-1]
    stamp = re.fullmatch(rf"([A-Za-z]+), ([0-9]{{1,2}}) {name} 1996", text)
    if not stamp:
        return None
    try:
        day = date(1996, month, int(stamp[2]))
    except ValueError:
        return None
    return day if stamp[1] == _WEEK[day.weekday()] else None


def entries(url, body):
    """Read retained HTML bytes, preserving the parser's a[href] line and column."""
    require(isinstance(body, bytes), "NCSA directory needs original bytes")
    match = _ISSUE.fullmatch(url)
    if not match:
        return []
    month = int(match[1])
    issue = f"{_MONTHS[month-1]} 1996"
    # HTTrack preserved the old directory in Latin-1. Transcode only for
    # parsing. The evidence and all selectors refer to the original body.
    if b'content="text/html;charset=ISO-8859-1"' in body[:512]:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    else:
        page = _Page(body)
    headers = page.find("h1")
    title = page.title()
    if (len(headers) != 1 or page.text(headers[0]) != f"What's New: {issue}"
            or title not in ("What's New With NCSA Mosaic", f"What's New With NCSA Mosaic: Archives for {issue}")):
        return []
    return list(_listings(page, url, title, headers[0], month))


def _match(href, printed):
    if href == printed:
        return "exact"
    # No normalization of protocol, authority spelling, ports, subpaths,
    # queries or fragments. Only HTTP's bare authority and / share a target.
    for base, other in ((href, printed), (printed, href)):
        if re.fullmatch(r"https?://[^/?#]+", base, re.I) and other == base + "/":
            return "empty_root_slash"
    return None


def _listings(page, url, title, masthead, month):
    for dl in page.find("dl"):
        if dl.start <= masthead.end:
            continue
        heading = page.tags[dl.start-1]
        if (heading.tag != "h2" or heading.end != dl.start
                or _norm("".join(page.parts[heading.text_end:dl.text_start]))):
            continue
        stamp = page.text(heading)
        day = _day(stamp, month)
        if not day or page.find("h2", dl) or page.find("dl", dl):
            continue
        # The historical markup omits </P>. Each new P starts the
        # next entry within the same dated list.
        rows = page.find("p", dl)
        for i, row in enumerate(rows):
            stop = min(row.end, rows[i+1].start if i+1 < len(rows) else dl.end)
            tags = page.tags[row.start+1:stop]
            fields = [t.tag for t in tags]
            # Some descriptions emphasize a term or repeat the location.
            # Only the final EM on its own line can supply the address.
            if (len(fields) < 5 or fields[:3] != ["a", "strong", "br"]
                    or fields[-2:] != ["br", "em"] or set(fields[3:]) - {"br", "em"}):
                continue
            link, name, address = tags[0], tags[1], tags[-1]
            listing = page.text(name)
            href, printed = link.attrs.get("href") or "", page.text(address)
            if (not listing or _ERROR.fullmatch(listing) or page.text(link) != listing
                    or name.start >= link.end or link.end != name.end
                    or link.line != name.line or _norm("".join(page.lines[link.line])) != listing
                    or not href or not href.isascii() or len(href) > 16384
                    or re.match(r"https?://[^/?#]*@", href, re.I)
                    or any(ord(c) < 32 for c in href) or not printed
                    or _norm("".join(page.lines[address.line])) not in (printed, printed + " [PICK OF THE WEEK]")):
                continue
            # One archived entry prints the same address twice. A conflicting
            # emphasized address cannot corroborate the linked title.
            if any(t.tag == "em" and re.search(r"https?://", page.text(t), re.I)
                   and page.text(t) != printed for t in tags[3:-2]):
                continue
            match = _match(href, printed)
            if not match:
                continue
            entry = _entry(page, url, link, RECIPE, day.year,
                           edition=day.isoformat(), issue=title, listing=listing,
                           displayed_url=printed, url_match=match, date_location=heading.at,
                           entry_location=f"a[href] {link.at}, strong {name.at}, em {address.at}",
                           date_basis=f"{title}, h1 {masthead.at} {page.text(masthead)}, h2 {heading.at} {stamp}")
            if entry:
                yield entry
