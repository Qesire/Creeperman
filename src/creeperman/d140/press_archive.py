"""Discover dated Slashdot stories with potential web resource lists or release links."""
from __future__ import annotations

from datetime import date
import re

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage, _href
from .publisher_directories import _MONTHS

ROOTS = {"slashdot": "https://slashdot.org/archive.pl?keyword=&op=bytime&page=15&year=1999"}
HOPS = {"slashdot": 1}
# The sections share one service. Only the apex supplies indexes.
HOSTS = ("slashdot.org", *(s + ".slashdot.org" for s in (
    "apple", "ask", "books", "bsd", "build", "developers", "devices", "entertainment", "features",
    "games", "hardware", "it", "linux", "news", "science", "tech", "yro")))
_INDEX = re.compile(r"//slashdot\.org/archive\.pl\?op=bytime&keyword=&year=([0-9]{4})(?:&page=([1-9][0-9]*))?")
_STORY = re.compile(r"https://([a-z.]+)/story/(9[6-9]|0[01])/([0-9]{2})/([0-9]{2})/[0-9]{6,7}/[a-z0-9][a-z0-9-]*")
# Slashdot's recurring Quickies column rounds up links to multiple stories.
_GUIDES = re.compile(r"\b(?:quickie(?:s|lanche)?|(?:web|home) ?(?:sites?|pages?)|"
                     r"search engines?|directories of|(?:web|site|link|resource) (?:lists?|links?|"
                     r"resources?|guides?|directories|directory|roundups?|collections?|index(?:es)?)|"
                     r"(?:best|top|list) (?:of )?(?:[0-9]+ )?(?:web ?)?(?:sites?|links?)|"
                     r"(?:new|another|support|launches? a|opens? (?:a )?\w+) sites?|portals?|web awards?)\b", re.I)
_RESOURCES = re.compile(r"\b(?:links?|sites?|resources?|archives?|directories|directory|web|"
                        r"guide to|goes (?:live|online)|search (?:tools?|services?)|yahoo|google|altavista|"
                        r"online (?:community|guides?|collections?|library|services?)|"
                        r"license list|dns registrars|updated? [\w-]+ FAQ)\b", re.I)
_DOMAIN = re.compile(r"(?:www\.)?[a-z0-9-]{1,63}\.(?:com|org|net|edu)(?: is up and running)?[.!]?", re.I)
_RELEASE = re.compile(r"\b(?:releases?|released|launches?|launched|now available|ships|unveils|announces?)\b", re.I)
_PROJECT = re.compile(r"\b(?:projects?|software|os|linux|unix|bsd|kernel|toolkits?|browsers?|"
                      r"framework|source code|open source|beta|version|v?[0-9]+\.[0-9]+)\b", re.I)


class _Archive(_JournalPage):
    """Expose the date separators alone from the site's navigation."""

    def handle_starttag(self, tag, attrs):
        if tag == "nav":
            tag = "_day"
            if dict(attrs).get("class") != "abdb":
                attrs = [*attrs, ("hidden", None)]
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("_day" if tag == "nav" else tag)


def _story(url):
    match = _STORY.fullmatch(url)
    if not match or match[1] not in HOSTS:
        return None
    year = int(match[2]) + (1900 if match[2].startswith("9") else 2000)
    try:
        return date(year, int(match[3]), int(match[4]))
    except ValueError:
        return None


def _rank(title):
    if _DOMAIN.fullmatch(title) or _GUIDES.search(title):
        return 3
    if _RESOURCES.search(title):
        return 2
    if _RELEASE.search(title) and _PROJECT.search(title):
        return 1
    return 0


def _index(url):
    if url == ROOTS["slashdot"]:
        return 1999, 15
    match = _INDEX.fullmatch(url.removeprefix("https:"))
    require(url.startswith("https:") and match and int(match[1]) in YEARS, "wrong Slashdot index URL")
    return int(match[1]), int(match[2] or 1)


def _control(page, tag, name):
    nodes = [t for t in page.find(tag) if t.attrs.get("id") == name]
    require(len(nodes) == 1 and nodes[0].start in page.closed, "missing or ambiguous Slashdot control")
    return nodes[0]


def _neighbors(page, menu, pager, year, number):
    active = page.single("span", pager, "active")
    require(active and page.text(active) == str(number), "wrong Slashdot archive page")
    current = page.single("li", menu, "active")
    selected = current and page.single("a", current)
    match = _INDEX.fullmatch(_href(selected))
    require(match and not match[2] and int(match[1]) == year and page.text(selected) == str(year),
            "wrong Slashdot archive year")
    for link in page.find("a", pager):
        match = _INDEX.fullmatch(_href(link))
        if not match or link.start not in page.closed or int(match[1]) != year:
            continue
        target = int(match[2] or 1)
        if abs(target - number) != 1 or page.text(link) != (f"← {target}" if target < number else f"{target} →"):
            continue
        # Page one also appears in the year menu. The starting page has
        # a different parameter order. Do not buy either alias a second time.
        if (year, target) != (1999, 15):
            yield "https:" + _href(selected if target == 1 else link)
    for row in page.find("li", menu):
        link = page.single("a", row)
        match = _INDEX.fullmatch(_href(link))
        if (row.start in page.closed and match and not match[2] and page.text(link) == match[1]
                and int(match[1]) in YEARS and abs(int(match[1]) - year) == 1):
            yield "https:" + _href(link)


def _articles(page, url, heading, pager, year):
    stamp = None
    start = heading.end
    for link in page.tags[start:pager.start]:
        if link.start < start:
            continue
        if link.tag == "_day":
            start = link.end
            block = page.single("div", link, "before")
            text = block and page.single("span", block)
            stamp = (page.text(text) if text and block.has("archive_breaks") and link.start in page.closed
                     and page.text(block) == page.text(text) else None)
            continue
        if link.tag != "a" or not stamp or link.start not in page.closed or link.end >= pager.start:
            continue
        counter = page.tags[link.end]
        if (counter.tag != "span" or not counter.has("cmntcnt") or counter.start not in page.closed
                or counter.end >= pager.start or page.tags[counter.end].tag != "br"):
            continue
        # A review can carry a much older dateline in its path. Require a
        # matching printed archive day before using it to date this story.
        href = _href(link)
        target = "https:" + href
        day = _story(target)
        if not day or day.year != year or stamp != f"{_MONTHS[day.month-1]} {day.day} {day.year}":
            continue
        title = page.text(link)
        rank = _rank(title)
        if rank:
            yield dict(index=url, index_sha256=page.sha256, position=list(link.pos), href=href,
                       url=target, title=title, rank=rank, year=year, published=day.isoformat())


def parse(name, url, body):
    require(name in ROOTS and isinstance(body, bytes), "wrong press archive")
    year, number = _index(url)
    page = _Archive(body)
    heading = page.single("h1", None)
    menu = _control(page, "ul", "story_archive_opts_year")
    pager = _control(page, "div", "archpagin")
    require(not page.find("base") and page.single("title", None)
            and page.title() == "Chronological Story Archive on Slashdot"
            and heading and page.text(heading) == f"Slashdot Stories for {year}"
            and menu.end <= heading.start < pager.start, "wrong Slashdot archive")
    children = list(dict.fromkeys(_neighbors(page, menu, pager, year, number)))
    stories = {}
    for row in _articles(page, url, heading, pager, year):
        stories.setdefault(row["url"], row)
    return children, sorted(stories.values(), key=lambda row: -row["rank"])


def category(name, url):
    if name == "slashdot" and _story(url):
        return "web-news", "us"
    return None
