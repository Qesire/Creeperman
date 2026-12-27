"""Dated Web award reports and site reviews in publisher-maintained archives.

Use the date of the article for discovery. A retrospective may discuss
an earlier competition. Neither date qualifies sites mentioned in it.
"""
from datetime import date
import re
from urllib.parse import urljoin

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage
from .publisher_directories import _MONTHS
from .web_columns import _href

_PH = "https://philwebawardsarchive.org/"
_EV = "https://evolt.org"
ROOTS = {"philweb": _PH+"page/3/", "evolt": _EV+"/archive.html"}
HOPS = dict.fromkeys(ROOTS, 1)
_PAGES = {ROOTS["philweb"]: 3, _PH+"page/4/": 4}
# The first edition used a different award name. Match the published
# permalink, title and article year together, including dated follow-ups.
_REPORTS = {
    "the-1st-philippine-web-awards-1998-webby-awards/":
        ("The 1st Philippine Web Awards (1998 Philippine Webby Awards)", 1998, 3),
    "the-2nd-philippine-web-awards-1999/": ("The 2nd Philippine Web Awards (1999)", 1999, 3),
    "the-3rd-philippine-web-awards-2000/": ("The 3rd Philippine Web Awards (2000)", 2000, 3),
    "the-4th-philippine-web-awards-2001/": ("The 4th Philippine Web Awards (2001)", 2001, 3),
    "post-philippine-web-awards-supplement-sites-to-behold/":
        ("Post-Philippine Web Awards Supplement: Sites to behold", 2001, 2),
    "3rd-philippine-web-awards-honor-top-designers/": ("3rd Philippine Web Awards honor top designers", 2000, 2),
    "post-award-spread-1998-philippine-web-awards/": ("Post-award Spread: 1998 Philippine Web Awards", 1998, 2),
    "the-1998-philippine-web-awards-revisited/": ("The 1998 Philippine Web Awards revisited", 1999, 1),
    "how-the-web-was-won-an-account-of-the-1999-philippine-web-awards/":
        ("How the Web was won: An account of the 1999 Philippine Web Awards", 2000, 1),
}
_PATH = re.compile(r"/(?:node/[1-9][0-9]*|[A-Za-z0-9-]+_[A-Za-z0-9_-]+)")
_SECTIONS = {
    "Reviews-Links": "Reviews & Links", "News": "News", "Community-News": "Community News",
    "Site-Development": "Site Development", "Commentary-Society": "Commentary & Society",
    "IA/Usability": "IA/Usability", "Visual-Design": "Visual Design", "Software": "Software",
}
_GUIDES = re.compile(r"\b(?:awards?|sites|links|webrings?|directories|directory project|resources|"
                     r"search engines|site (?:reviews?|of the)|www [a-z0-9]+ (?:com|org|net))\b", re.I)
_SITE = re.compile(r"\b(?:websites?|site|portal|search engine|web (?:page|guide)|online service|"
                   r"[a-z0-9-]+\.(?:org|net|com|edu)|launched online)\b", re.I)
_TOPICS = {"/categories/"+slug: text for slug, text in _SECTIONS.items()}


class _AwardsPage(_JournalPage):
    """The WordPress template omits closing layout divs before </article>."""
    def handle_endtag(self, tag):
        if tag == "article":
            while self.stack and self.stack[-1][0] == "div":
                self._pop()
        super().handle_endtag(tag)


def category(name, url):
    if name == "philweb" and url.startswith(_PH) and url[len(_PH):] in _REPORTS:
        return "philippine-web-awards", "ph"
    if name == "evolt" and url.startswith(_EV) and _PATH.fullmatch(url[len(_EV):]):
        return "evolt", "global"
    return None


def _date(month, number, year):
    if int(year) in YEARS and month in _MONTHS:
        try:
            return date(int(year), _MONTHS.index(month)+1, int(number))
        except ValueError:
            pass
    return None


def _philweb(page, url, children):
    number = _PAGES.get(url)
    require(number and page.title().startswith(f"PHILIPPINE WEB AWARDS ARCHIVES - Page {number} of 4 - ")
            and [t.attrs.get("href") for t in page.find("link") if t.attrs.get("rel") == "canonical"] == [url],
            "wrong Philippine Web Awards archive")
    pager = [t.attrs.get("href") for t in page.find("link") if t.attrs.get("rel") == "next"]
    if number == 3 and len(pager) == 1 and _PAGES.get(pager[0]) == 4:
        children.append(pager[0])
    for item in page.find("article"):
        if not item.has("post") or item.start not in page.closed:
            continue
        stamp = page.single("span", item, "entry-meta")
        heading = page.single("h2", item, "title")
        link = heading and page.single("a", heading)
        href = _href(page, link)
        if not stamp or not category("philweb", href) or link.attrs.get("rel") != "bookmark":
            continue
        title, year, rank = _REPORTS[href[len(_PH):]]
        match = re.fullmatch(r"([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})", page.text(stamp))
        day = match and _date(*match.groups())
        if day and day.year == year and page.text(link) == title and link.attrs.get("title") == title:
            yield link, title, day, rank


def _evolt(page, url):
    require(url == ROOTS["evolt"] and page.title() == "article archive | evolt.org", "wrong evolt archive")
    for node in page.find("div"):
        if not node.has("node") or node.start not in page.closed:
            continue
        meta = page.single("div", node, "postinfo")
        section = meta and page.single("a", meta)
        topic = page.text(section) if section else None
        source = _href(page, section)
        if not topic or _TOPICS.get(source) != topic:
            continue
        stamp = re.fullmatch(r"([0-9]{2}) ([A-Za-z]+) ([0-9]{4}), in "+re.escape(topic), page.text(meta))
        day = stamp and _date(stamp[2], stamp[1], stamp[3])
        if not day:
            continue
        heading = page.single("h2", node)
        link = heading and page.single("a", heading)
        href = _href(page, link)
        if not _PATH.fullmatch(href) or heading.start < meta.end or not (title := page.text(link)):
            continue
        summary = page.single("div", node, "node-summary")
        if summary:
            more = [a for a in page.find("a", summary) if page.text(a) == "Read more »"]
            if len(more) != 1 or _href(page, more[0]) != href:
                continue
        text = title+" "+(page.text(summary) if summary else "")
        if _GUIDES.search(title):
            yield link, title, day, 3
        elif topic == "Reviews & Links" or _GUIDES.search(text):
            yield link, title, day, 2
        elif _SITE.search(text):
            yield link, title, day, 1


def parse(name, url, body):
    require(name in ROOTS and isinstance(body, bytes), "wrong site award source")
    page = (_AwardsPage if name == "philweb" else _JournalPage)(body)
    require(not page.find("base") and page.single("title", None), "wrong site award archive")
    children, found, conflicts = [], {}, set()
    rows = _philweb(page, url, children) if name == "philweb" else _evolt(page, url)
    for link, title, day, rank in rows:
        href = link.attrs["href"]
        target = urljoin(url, href)
        item = dict(index=url, index_sha256=page.sha256, href=href, url=target,
                    position=list(link.pos), title=title, year=day.year, published=day.isoformat(), rank=rank)
        prior = found.setdefault(target, item)
        if prior["title"] != title or prior["published"] != item["published"]:
            conflicts.add(target)
    return children, sorted((r for k, r in found.items() if k not in conflicts), key=lambda r: -r["rank"])
