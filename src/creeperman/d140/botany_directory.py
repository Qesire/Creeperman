"""Identify the daily selection in an Oklahoma botanical links review.

Only the link carrying the printed date can be the reviewed site's address.
Keep the listing and issue coordinates for independent custodian review.
"""
from __future__ import annotations

from collections import Counter
from bisect import bisect_left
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


class _IssuePage(_Page):
    def __init__(self, raw):
        self.corrections = []
        super().__init__(raw)

    def handle_comment(self, data):
        # Some editors silently changed the live href and left the original
        # address in a comment, including comments after the closing DL.
        if re.search(r"https?://|original|revis|updat|moved|relocat|old\s+url", data, re.I):
            self.corrections.append(self.getpos())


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
        page = _IssuePage(body)
    except UnicodeDecodeError:
        page = _IssuePage(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    header = _header(page, month, year)
    if not header:
        return []
    dated = [(a, _day(page.text(a), month, year)) for a in page.find("a") if a.start > header.start]
    counts = Counter(day for _, day in dated)
    results = []
    daily = [(a, day) for a, day in dated if day]
    for i, (link, day) in enumerate(daily):
        if not day or counts[day] != 1:
            continue
        c = bisect_left(page.corrections, link.pos)
        if c < len(page.corrections) and (i+1 == len(daily) or page.corrections[c] < daily[i+1][0].pos):
            continue
        href = link.attrs.get("href") or ""
        if (not href or not href.isascii() or len(href) > 16384 or re.search(r"[\x00-\x1f\x7f]", href)
                or re.match(r"https?://[^/?#]*@", href, re.I) or href.startswith(ROOT)):
            continue
        listing = _listing(page, link) or _nested_listing(page, link, day)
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
    if headings or page.title() not in {_MONTHS[month-1]+" Links", issue+" Links"}:
        return None
    # Guest editions publish the month and full year in a font heading.
    labels = [k for k in page.find("font") if page.text(k) in
              {"Leigh's Links -- "+issue, "Leigh's Links --"+issue}]
    if len(labels)!=1:
        return None
    homes = [a for a in page.find("a") if page.text(a)==_SERIES and
             a.attrs.get("href") in {ROOT, ROOT.replace("https:", "http:")}]
    if homes and labels[0].end<=homes[0].start:
        return labels[0]


def _nested_listing(page, link, day):
    # These issues have an unclosed named anchor per day. Use the two DL
    # boundaries, never the anchor's closing offset, to isolate a review.
    i, j = link.start, link.end
    if i < 5 or j != i + 1 or j + 1 >= len(page.tags):
        return
    marker, outer, label, font, heading = before = page.tags[i-5:i]
    if [tag.tag for tag in before] != ["a", "dl", "dd", "font", "strong"]:
        return
    stamp = _MONTHS[day.month-1][:3] + str(day.day)
    if ((marker.attrs.get("name") or "").lower() not in (stamp.lower(), stamp[:3].lower()+f"{day.day:02d}")
            or "href" in marker.attrs or heading.end != j or font.end != j
            or _norm("".join(page.parts[marker.text_start:link.text_start]))):
        return
    inner, description = page.tags[j:j+2]
    if (inner.tag != "dl" or description.tag != "dd" or
            not outer.end == label.end == inner.end == description.end or
            any(t.tag in ("dl", "dt", "dd") or t.tag == "a" and "name" in t.attrs
                for t in page.within(description))):
        return
    title = _norm("".join(page.parts[link.text_end:heading.text_end]))
    if not title.startswith("- ") or _norm("".join(page.parts[heading.text_end:description.text_start])):
        return
    if re.fullmatch(r".+\(\*{1,4}(?:1/2)?\)(?: *-?(?:SR|LF)| *-S)?", page.text(description)):
        return title[2:]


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
