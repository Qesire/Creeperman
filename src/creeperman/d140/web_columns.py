"""Witnessed editions of Technology Guardian and the Internet per Tutti newsletter.

The archive date identifies the publication only. Site references in it
still need independent review.
"""
from collections import defaultdict
from datetime import date
import re

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage
from .publisher_directories import _MONTHS

_GUARDIAN = "https://www.theguardian.com/"
_BLOG = "https://attivissimo.blogspot.com/"
ROOTS = {"guardian": _GUARDIAN+"theguardian/technologyguardian/1999/jun/24/all",
         "attivo": _BLOG+"1998/"}
HOPS = dict.fromkeys(ROOTS, 1)
_DAY = r"([0-9]{4})/([a-z]{3})/([0-9]{2})/"
_EDITION = re.compile(re.escape(_GUARDIAN)+"theguardian/technologyguardian/"+_DAY+"all")
_STORY = re.compile(re.escape(_GUARDIAN)+"technology/"+_DAY+r"[a-z0-9-]+(?:\.[a-z0-9-]+)*")
_MONTH = re.compile(re.escape(_BLOG)+r"([0-9]{4})/(0[1-9]|1[0-2])/")
_ISSUE = re.compile(_MONTH.pattern+r"ixt-[a-z0-9][a-z0-9_-]*\.html")
_IT = "gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre".split()
_EN = {name[:3].lower(): n for n, name in enumerate(_MONTHS, 1)}
_COLUMNS = re.compile(r"\b(?:web ?watch|games ?watch|what['’]s new|tourbus|link al mese|"
                      r"sites? of the (?:week|day|month)|sites? to (?:see|visit))\b", re.I)
_WEB = re.compile(r"\b(?:web|websites?|sites?|net|internet|online|portals?|search engines?|"
                  r"links?|siti|sito|guida|geocities|in rete|motori di ricerca)\b", re.I)


class _Archive(_JournalPage):
    """The Blogger month selector is in an aside. Keep it separate from articles."""
    def handle_starttag(self, tag, attrs):
        if ("date-outer" in (dict(attrs).get("class") or "").split()
                and any(name == "_sidebar" for name, _ in self.stack)):
            attrs = [*attrs, ("hidden", "")]
        super().handle_starttag("_sidebar" if tag == "aside" else tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("_sidebar" if tag == "aside" else tag)


def _href(page, link):
    if (link and link.start in page.closed and "ping" not in link.attrs
            and not any(k.startswith("on") for k in link.attrs) and not page.find("a", link)):
        return link.attrs.get("href") or ""
    return ""


def _day(pattern, url):
    match = pattern.fullmatch(url)
    if match and int(match[1]) in YEARS:
        try:
            return date(int(match[1]), _EN[match[2]], int(match[3]))
        except (ValueError, KeyError):
            pass
    return None


def category(name, url):
    if name == "guardian" and _day(_STORY, url):
        return "technology-guardian", "uk"
    if name == "attivo" and (issue := _ISSUE.fullmatch(url)) and int(issue[1]) in YEARS:
        return "ixt", "it"
    return None


def _guardian(page, url, children):
    day = _day(_EDITION, url)
    header = page.single("div", None, "fc-container__header__title")
    stamp = header and page.single("span", header, "fc-today__sub")
    require(day and stamp and page.title() == "Technology Guardian | Technology | The Guardian"
            and page.text(stamp) == f"{day.day} {_MONTHS[day.month-1]} {day.year}",
            "wrong Technology Guardian edition")
    pager = page.single("div", None, "pagination")
    if pager:
        for link in page.find("a", pager):
            href = _href(page, link)
            neighbor = _day(_EDITION, href)
            # The "Newer" altdate redirect does not identify an actual issue.
            if not neighbor or neighbor == day:
                continue
            expected = ("prev", "Older") if neighbor < day else ("next", "Newer")
            if (link.attrs.get("rel"), page.text(link)) == expected:
                children[href] = None
    for card in page.find("div"):
        if not card.has("fc-item__content") or card.start not in page.closed or card.start < header.end:
            continue
        heading = page.single("h3", card, "fc-item__title")
        link = heading and page.single("a", heading)
        if _day(_STORY, _href(page, link)) != day or link.attrs.get("data-link-name") != "article":
            continue
        title = page.text(link)
        if title and (_COLUMNS.search(title) or _WEB.search(page.text(card))):
            yield link, title, day, 3 if _COLUMNS.search(title) else 2


def _attivo(page, url, children):
    month = _MONTH.fullmatch(url)
    require(url == ROOTS["attivo"] or (month and int(month[1]) in YEARS), "wrong IxT archive")
    edition = _IT[int(month[2])-1]+" "+month[1] if month else "1998"
    require(page.title() == "Il Disinformatico: "+edition, "wrong IxT edition")
    covered = defaultdict(set)
    for group in page.find("div"):
        if not group.has("date-outer") or group.start not in page.closed:
            continue
        header = page.single("h2", group, "date-header")
        if not header or not re.fullmatch(r"[0-9]{4}/[0-9]{2}/[0-9]{2}", page.text(header)):
            continue
        try:
            day = date.fromisoformat(page.text(header).replace("/", "-"))
        except ValueError:
            continue
        period = _BLOG+f"{day.year}/{day.month:02d}/"
        if not period.startswith(url):
            continue
        for heading in page.find("h3", group):
            if not heading.has("post-title") or heading.start < header.end or heading.start not in page.closed:
                continue
            link = page.single("a", heading)
            href = _href(page, link)
            if not href.startswith(period) or not _ISSUE.fullmatch(href):
                continue
            title = page.text(link)
            if title.startswith("[IxT] "):
                covered[period].add(href)
                yield link, title, day, 3 if _COLUMNS.search(title) else 2 if _WEB.search(title) else 1
    # The annual feed is truncated mid-month. Buy only linked months that
    # still have uncovered entries, including other years in the widget.
    archive = page.single("div", None, "BlogArchive")
    if not month and archive and archive.attrs.get("id") == "BlogArchive1":
        for link in page.find("a", archive):
            href = _href(page, link)
            target = _MONTH.fullmatch(href)
            if (not target or int(target[1]) not in YEARS or not link.has("post-count-link")
                    or page.text(link) != _IT[int(target[2])-1]):
                continue
            if link.end < archive.end:
                count = page.tags[link.end]
                total = re.fullmatch(r"\(([0-9]{1,6})\)", page.text(count)) if count.has("post-count") else None
                if total and count.start in page.closed and len(covered[href]) >= int(total[1]):
                    continue
            children[href] = None


def parse(name, url, body):
    require(name in ROOTS and isinstance(body, bytes), "wrong web column")
    page = (_Archive if name == "attivo" else _JournalPage)(body)
    require(not page.find("base") and page.single("title", None), "wrong column archive")
    children, found, conflicts = {}, {}, set()
    rows = _guardian if name == "guardian" else _attivo
    for link, title, day, rank in rows(page, url, children):
        href = link.attrs["href"]
        item = dict(index=url, index_sha256=page.sha256, position=list(link.pos), title=title,
                    url=href, href=href, year=day.year, published=day.isoformat(), rank=rank)
        prior = found.setdefault(href, item)
        if prior["title"] != title or prior["published"] != item["published"]:
            conflicts.add(href)
    return list(children), sorted((v for k, v in found.items() if k not in conflicts), key=lambda r: -r["rank"])
