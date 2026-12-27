"""Search witnessed Education World review listings, without dating the target.

The early archive spans several years. A month heading and the article path
must agree. Later January lists mix old awards and new reviews. A best-of link
or a different edition can never inherit the current page date.
"""
from __future__ import annotations

import hashlib
from html.parser import HTMLParser
import re
from urllib.parse import urljoin

from .common import require

RECIPE = "education-world-monthly-v1"

_HOME = "https://www.educationworld.com/awards/past/"
LEGACY = _HOME+"months/arc_r0599.shtml"
INDEXES = {key: _HOME+"months/arc_"+suffix+".shtml" for key, suffix in (
    ("eduearly", "r1996-8"), ("edu00", "r0100"), ("edu01", "r0101"))}
_NAMES = "January February March April May June July August September October November December".split()
_MONTHS = {f"{name} {year}": f"r{month:02}{year%100:02}"
           for year in (1996, 1997, 1998) for month, name in enumerate(_NAMES, 1)
           if year != 1998 or month <= 5}
_LATER = {"edu00": "r0100", "edu01": "r0101"}
_TITLES = {"eduearly": "January 1996 - May 1998", "edu00": "January, 2000", "edu01": "January, 2001"}
_ARTICLE = re.compile(re.escape(_HOME) + r"(?:(200[01])/)?(r[0-9]{4})-[0-9]{2}\.shtml")
_EARLY = frozenset(_MONTHS.values()) | {"r0599"}


def issue(url):
    """Return the archive month for approved article paths, including legacy May 1999."""
    m = _ARTICLE.fullmatch(url or "")
    if not m:
        return None
    folder, key = m.groups()
    if folder is None and key in _EARLY:
        return key
    if folder is not None and key == "r01"+folder[-2:]:
        return key
    return None


def same_issue(url, following):
    key = issue(url)
    return key is not None and key == issue(following)


class _Archive(HTMLParser):
    def __init__(self, key):
        super().__init__()
        self.key = key
        self.titles = []
        self.rows = {}
        self.month = _LATER.get(key)
        self.title = self.link = None
        self.in_item = False

    def handle_starttag(self, tag, attrs):
        if tag == "title":
            self.title = []
        if tag == "li":
            self.in_item = True
        if tag == "a":
            hrefs = [v for k, v in attrs if k == "href"]
            self.link = (self.getpos(), hrefs[0] if len(hrefs) == 1 else None, [])

    def handle_data(self, data):
        if self.title is not None:
            self.title.append(data)
        elif self.link is not None:
            self.link[-1].append(data)
        elif self.key == "eduearly":
            heading = " ".join(data.split()).replace(", ", " ")
            if re.fullmatch(r"[A-Za-z]+ [0-9]{4}", heading):
                self.month = _MONTHS.get(heading.title())

    def handle_endtag(self, tag):
        if tag == "title" and self.title is not None:
            self.titles.append(" ".join("".join(self.title).split()))
            self.title = None
        if tag == "li":
            self.in_item = False
        if tag == "a" and self.link is not None:
            pos, href, parts = self.link
            self.link = None
            label = " ".join("".join(parts).split())
            if not self.in_item or not self.month or not label or not href or re.search(r"[\x00-\x20\\#?]", href):
                return
            if href.startswith("//") or "/./" in href or "/../" in href:
                return
            try:
                url = urljoin(INDEXES[self.key], href)
            except ValueError:
                return
            if issue(url) != self.month:
                return
            suffix = int(self.month[-2:])
            year = 1900+suffix if suffix >= 96 else 2000+suffix
            self.rows.setdefault(url, dict(url=url, year=year, rank=1, href=href, position=list(pos), title=label))


def candidates(key, body):
    page = _Archive(key)
    page.feed(body.decode("utf-8", "replace"))
    page.close()
    require(page.titles == [_TITLES[key]+" | Education World"], "wrong Education World review archive")
    sha = hashlib.sha256(body).hexdigest()
    return [dict(row, index=INDEXES[key], index_sha256=sha) for row in page.rows.values()]


def entries(url, body):
    """Draft at most one review. Do not import later link updates or related URLs."""
    from .publisher_directories import _entry, _ERROR, _norm, _Page

    require(isinstance(body, bytes), "Education World review needs original bytes")
    key = issue(url)
    if not key:
        return []
    month = int(key[1:3])
    year = (1900 if int(key[3:]) >= 96 else 2000) + int(key[3:])
    day = re.compile(rf"{_NAMES[month-1]},? +{year}", re.I)
    page = _Page(body)
    centers = [t for t in page.find("center") if page.text(t).replace(" ", "") == "SITEREVIEW"]
    archive = [a for a in page.find("a") if a.attrs.get("href") == "/awards/past/months/"
               and page.text(a) == "By Date"]
    if len(centers) != 1 or len(archive) != 1 or archive[0].end > centers[0].start:
        return []
    center = centers[0]
    dates = [b for b in page.tags[archive[0].end:center.start] if b.tag == "b" and page.text(b)]
    if len(dates) != 1 or not day.fullmatch(page.text(dates[0])):
        return []
    # The review header is the first content row. Its two links are the
    # reviewed site's name and its printed address, followed by grade levels.
    header = next((t for t in page.tags[center.end:] if t.tag == "td"), None)
    if header is None:
        return []
    links = page.find("a", header)
    if len(links) < 2:
        return []
    name, link = links[:2]
    prefix = _norm("".join(page.parts[header.text_start:name.text_start]))
    if not day.fullmatch(prefix):
        return []
    listing, printed = page.text(name), page.text(link)
    href = link.attrs.get("href")
    if (not listing or _ERROR.fullmatch(listing) or not printed or href != printed
            or name.attrs.get("href") != href or name.end > link.start
            or not href.isascii() or re.search(r"[\x00-\x1f\x7f]", href)
            or re.match(r"https?://[^/?#]*@", href, re.I)
            or _norm("".join(page.parts[name.text_end:link.text_start]))
            or [t.tag for t in page.tags[name.end:link.start]] != ["br"]):
        return []
    title = page.title()
    if (not title.endswith(" | Education World")
            or title.removeprefix("Site Review: ").removesuffix(" | Education World").casefold() != listing.casefold()):
        return []
    stop = next((t.text_start for t in page.tags[link.end:header.end] if t.tag in ("table", "a")), header.text_end)
    after = _norm("".join(page.parts[link.text_end:stop]))
    if not re.match(r"Grade Level:\s*\S", after, re.I) or re.search(r"\bupdated\b", after, re.I):
        return []
    entry = _entry(page, url, link, RECIPE, year, edition=f"{year}-{month:02}", issue=title,
                   listing=listing, displayed_url=printed, date_location=dates[0].at,
                   date_basis=f"archive month {dates[0].at}, review header {header.at} {prefix}",
                   entry_location=f"site review {center.at}, site title {name.at}, displayed a[href] {link.at}")
    return [entry] if entry else []
