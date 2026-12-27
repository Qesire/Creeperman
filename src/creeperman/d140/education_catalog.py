"""Search witnessed Education World review listings, without dating the target.

The early archive spans several years. Later monthly lists can mix old
awards with new reviews. Only observed, matching review paths are admitted.
"""
from __future__ import annotations

import hashlib
from datetime import date
from html.parser import HTMLParser
import re
from urllib.parse import urljoin

from .common import require

RECIPE = "education-world-monthly-v1"

_ORIGIN = "https://www.educationworld.com"
_HOME = _ORIGIN+"/awards/past/"
LEGACY = _HOME+"months/arc_r0599.shtml"
INDEXES = {key: _HOME+"months/arc_"+suffix+".shtml" for key, suffix in (
    ("eduearly", "r1996-8"), ("edu00", "r0100"), ("edu01", "r0101"))}
_NAMES = "January February March April May June July August September October November December".split()
# An allowlist, not a queue. The other three monthly pages already have
# their own roots. A new page needs a witnessed link from the By Date index.
CATALOGS = {"edumonths": _HOME+"months/"}
_EDITIONS = {f"edu{month:02}{year%100:02}": (year, name)
             for year in range(1998, 2002) for month, name in enumerate(_NAMES, 1)
             if (year, month) >= (1998, 6) and (year, month) not in ((1999, 5), (2000, 1), (2001, 1))}
PAGES = {key: _HOME+"months/arc_r"+key[3:]+".shtml" for key in _EDITIONS}
_HREFS = {url.removeprefix(_ORIGIN): key for key, url in PAGES.items()}
_INDEX_URLS = {**INDEXES, **PAGES}
_MONTHS = {f"{name} {year}": f"r{month:02}{year%100:02}"
           for year in (1996, 1997, 1998) for month, name in enumerate(_NAMES, 1)
           if year != 1998 or month <= 5}
_LATER = {"edu00": "r0100", "edu01": "r0101"}
_TITLES = {"eduearly": "January 1996 - May 1998", "edu00": "January, 2000", "edu01": "January, 2001"}
_ARTICLE = re.compile(re.escape(_ORIGIN+"/awards/") +
                      r"(past/|past/200[01]/|2001/)(r(?:0[1-9]|1[0-2])(?:9[6-9]|0[01]))-([0-9]{2})\.shtml")
_DAILY = {"r1101": 30, "r1201": 31}


def children(key, text):
    """Bind each month to its printed label, year anchor and visible year."""
    from .publisher_directories import _Page

    require(key in CATALOGS, "unknown Education World calendar")
    page = _Page(text.encode("utf-8"))
    require(page.title() == "By Date | Education World", "wrong Education World calendar")
    anchor = year = None
    pages = set()
    for tag in page.tags:
        if tag.tag == "span" and tag.has("sidebar"):
            label = page.text(tag)
            year = int(label) if label == anchor else None
        elif tag.tag == "a":
            if "name" in tag.attrs:
                anchor = year = None
                name = tag.attrs["name"]
                if name == tag.attrs.get("id") and re.fullmatch(r"199[89]|200[01]", name or ""):
                    anchor = name
            else:
                child = _HREFS.get(tag.attrs.get("href"))
                if child and _EDITIONS[child] == (year, page.text(tag)):
                    pages.add(child)
    return pages


def issue(url):
    """Return the archive month for approved article paths, including legacy May 1999."""
    m = _ARTICLE.fullmatch(url or "")
    if not m:
        return None
    folder, key, number = m.groups()
    if key in _DAILY:
        return key if folder == "2001/" and 1 <= int(number) <= _DAILY[key] else None
    if folder == "2001/" and (key, number) == ("r1001", "30"):
        # The last linked October article already uses the new URL layout.
        return key
    if folder == "past/" and key[-2] == "9":
        return key
    if folder == "past/20"+key[-2:]+"/" and key[-2] == "0":
        return key
    return None


def same_issue(url, following):
    key = issue(url)
    return (key is not None and key == issue(following)
            and (key not in ("r1001", "r1101", "r1201") or url == following))


class _Archive(HTMLParser):
    def __init__(self, key):
        super().__init__()
        self.key = key
        self.titles = []
        self.rows = {}
        self.month = _LATER.get(key)
        self.title = self.link = None
        self.center = None
        self.editions = []
        self.in_item = False
        self.daily = None

    def handle_starttag(self, tag, attrs):
        if tag == "title":
            self.title = []
        if tag == "center" and self.key in PAGES:
            self.center = []
        if tag == "p" and self.month in _DAILY:
            self.daily = []
            self.dates = []
            self.italic = False
        if self.daily is not None and tag == "i":
            self.italic = True
        if tag == "li":
            self.in_item = True
        if tag == "a":
            hrefs = [v for k, v in attrs if k == "href"]
            self.link = (self.getpos(), hrefs[0] if len(hrefs) == 1 else None, [])

    def handle_data(self, data):
        if self.center is not None:
            self.center.append(data)
        if self.daily and self.italic:
            stamp = re.fullmatch(r"(11|12)/([0-9]{1,2})/2001", data.strip())
            if stamp:
                self.dates.append(f"r{stamp[1]}01-{int(stamp[2]):02}")
        if self.title is not None:
            self.title.append(data)
        elif self.link is not None:
            self.link[-1].append(data)
        elif self.key == "eduearly":
            heading = " ".join(data.split()).replace(", ", " ")
            if re.fullmatch(r"[A-Za-z]+ [0-9]{4}", heading):
                self.month = _MONTHS.get(heading.title())

    def handle_endtag(self, tag):
        if tag == "i" and self.daily is not None:
            self.italic = False
        if tag == "p" and self.daily is not None:
            # Late 2001 uses daily paragraphs. A reused link for a different
            # day is not a second review and must not supply the listing name.
            if len(self.daily) == 1 and len(self.dates) == 1:
                row, = self.daily
                if row["url"].endswith("/"+self.dates[0]+".shtml"):
                    self.rows.setdefault(row["url"], row)
            self.daily = None
        if tag == "center" and self.center is not None:
            edition = "".join("".join(self.center).split())
            self.center = None
            if re.fullmatch(r"[A-Z]+[0-9]{4}", edition):
                self.editions.append(edition)
                year, name = _EDITIONS[self.key]
                self.month = "r"+self.key[3:] if edition == name.upper()+str(year) else None
        if tag == "title" and self.title is not None:
            self.titles.append(" ".join("".join(self.title).split()))
            self.title = None
        if tag == "li":
            self.in_item = False
        if tag == "a" and self.link is not None:
            pos, href, parts = self.link
            self.link = None
            label = " ".join("".join(parts).split())
            if not self.in_item and self.month not in _DAILY:
                return
            if not self.month or not label or not href or re.search(r"[\x00-\x20\\#?]", href):
                return
            if href.startswith("//") or "/./" in href or "/../" in href:
                return
            try:
                url = urljoin(_INDEX_URLS[self.key], href)
            except ValueError:
                return
            if issue(url) != self.month:
                return
            suffix = int(self.month[-2:])
            year = 1900+suffix if suffix >= 96 else 2000+suffix
            row = dict(url=url, year=year, rank=1, href=href, position=list(pos), title=label)
            if self.month in _DAILY:
                if self.daily is not None:
                    self.daily.append(row)
            else:
                self.rows.setdefault(url, row)


def candidates(key, body):
    page = _Archive(key)
    page.feed(body.decode("utf-8", "replace"))
    page.close()
    if key in PAGES:
        year, name = _EDITIONS[key]
        titles = {f"{name} {year}", f"{name}, {year}"}
        # In this issue the HTML title says November. The printed masthead,
        # parent link and per-review r1299 codes all agree on December.
        if key == "edu1299":
            titles.add("November 1999")
        require(page.editions == [name.upper()+str(year)] and
                any(page.titles == [title+" | Education World"] for title in titles),
                "wrong Education World monthly issue")
    else:
        require(page.titles == [_TITLES[key]+" | Education World"], "wrong Education World review archive")
    sha = hashlib.sha256(body).hexdigest()
    return [dict(row, index=_INDEX_URLS[key], index_sha256=sha) for row in page.rows.values()]


def _same_date(archive, header, year, month):
    # A few issues print the full publication date twice. Never discard the
    # day when the two copies conflict, or when only one copy has a day.
    label = _NAMES[month-1]
    monthly = re.compile(rf"{label},? {year}", re.I)
    if monthly.fullmatch(archive):
        return bool(monthly.fullmatch(header))
    stamp = re.fullmatch(rf"{label} ([0-9]{{1,2}}), {year}", archive, re.I)
    if not stamp or archive.casefold() != header.casefold() or year not in (1999, 2000):
        return False
    try:
        date(year, month, int(stamp[1]))
    except ValueError:
        return False
    return True


def _review_layout(page, url, year, header, name, link):
    from .publisher_directories import _norm

    between = page.tags[name.end:link.start]
    tags = [t.tag for t in between]
    extra = _norm("".join(page.parts[name.text_end:link.text_start]))
    stop = next((t for t in page.tags[link.end:header.end] if t.tag in ("table", "a")), None)
    end = stop.text_start if stop else header.text_end
    after = _norm("".join(page.parts[link.text_end:end]))
    if re.search(r"\bupdated\b", extra+" "+after, re.I):
        return False
    if issue(url) in _DAILY:
        # A late-2001 review has a screenshot keyed to this article. The
        # summary and grade precede the printed address in the same cell.
        image = _ORIGIN+"/awards/images/"+url.rsplit("/", 1)[1].removesuffix(".shtml")+".gif"
        return (not after and stop is None and tags == ["br", "br", "span", "br", "br", "span"]
                and any(t.tag == "img" and t.attrs.get("src") == image for t in page.tags[header.start:name.start])
                and re.fullmatch(r"Grade Level:\s*\S.*", page.text(between[2]), re.I)
                and between[-1].end >= link.end and page.text(between[-1]) == page.text(link))
    if extra:
        return False
    if tags != ["br"]:
        if (year != 2001 or tags not in (["br", "span"], ["br", "span", "i"])
                or between[1].end < link.end or page.text(between[1]) != page.text(link)):
            return False
    if after:
        return bool(re.match(r"Grade Level:\s*\S", after, re.I))
    # Early reviews omit grade levels. The first nested table must start
    # with the rating and CONTENT field, without intervening links or text.
    if year > 1997 or stop is None or stop.tag != "table":
        return False
    first = next(iter(page.find("tr", stop)), None)
    cells = page.find("td", first) if first else []
    if len(cells) != 2 or page.text(cells[0]) or not page.find("img", cells[0]):
        return False
    labels = page.find("b", cells[1])
    return (bool(labels) and page.text(labels[0]) == "CONTENT:"
            and bool(re.match(r"CONTENT:\s*\S", page.text(cells[1]))))


def entries(url, body):
    """Draft at most one review. Do not import later link updates or related URLs."""
    from .publisher_directories import _entry, _ERROR, _norm, _Page

    require(isinstance(body, bytes), "Education World review needs original bytes")
    key = issue(url)
    if not key:
        return []
    month = int(key[1:3])
    year = (1900 if int(key[3:]) >= 96 else 2000) + int(key[3:])
    page = _Page(body)
    centers = [t for t in page.find("center") if page.text(t).replace(" ", "") == "SITEREVIEW"]
    archive = [a for a in page.find("a") if a.attrs.get("href") == "/awards/past/months/"
               and page.text(a) == "By Date"]
    if len(centers) != 1 or len(archive) != 1 or archive[0].end > centers[0].start:
        return []
    center = centers[0]
    dates = [b for b in page.tags[archive[0].end:center.start] if b.tag == "b" and page.text(b)]
    if len(dates) != 1:
        return []
    # The review header is the first content row. Its two links are the
    # reviewed site's name and its printed address.
    header = next((t for t in page.tags[center.end:] if t.tag == "td"), None)
    if header is None:
        return []
    links = page.find("a", header)
    if len(links) < 2:
        return []
    name, link = links[:2]
    prefix = _norm("".join(page.parts[header.text_start:name.text_start]))
    if not _same_date(page.text(dates[0]), prefix, year, month):
        return []
    listing, printed = page.text(name), page.text(link)
    href = link.attrs.get("href")
    if (not listing or _ERROR.fullmatch(listing) or not printed or href != printed
            or name.attrs.get("href") != href or name.end > link.start
            or not href.isascii() or re.search(r"[\x00-\x1f\x7f]", href)
            or re.match(r"https?://[^/?#]*@", href, re.I)):
        return []
    title = page.title()
    if (not title.endswith(" | Education World")
            or title.removeprefix("Site Review: ").removesuffix(" | Education World").casefold() != listing.casefold()):
        return []
    if not _review_layout(page, url, year, header, name, link):
        return []
    entry = _entry(page, url, link, RECIPE, year, edition=f"{year}-{month:02}", issue=title,
                   listing=listing, displayed_url=printed, date_location=dates[0].at,
                   date_basis=f"archive month {dates[0].at}, review header {header.at} {prefix}",
                   entry_location=f"site review {center.at}, site title {name.at}, displayed a[href] {link.at}")
    return [entry] if entry else []
