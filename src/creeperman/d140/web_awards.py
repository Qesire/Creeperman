"""Index witnesses for web reviews and award lists. Their dates apply to the lists only."""
from __future__ import annotations

import hashlib
import re
from urllib.parse import urljoin

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage, _href

_NOTESS = "https://notess.com/write/"
_MUSE = "https://www.archimuse.com/"
_GWB = "https://gwb.com.au/gwb/"
ROOTS = {"notess": _NOTESS + "onthenetdb.shtml", "muse": _MUSE + "mw98/best/index.html",
         "gwb": _GWB + "guide.html"}
HOPS = {"notess": 1, "muse": 1, "gwb": 2}
_ONLINE = _NOTESS + "onthenet.shtml"
_WANDER = _NOTESS + "webwander.shtml"
_MW99 = _MUSE + "mw99/best/index.html"
_HEROES = _GWB + "hero/heros.html"
_INDEXES = {"notess": {ROOTS["notess"], _ONLINE, _WANDER}, "muse": {ROOTS["muse"], _MW99},
            "gwb": {ROOTS["gwb"], _HEROES}}
_COLUMNS = {"onthenet.shtml": "On the Net in Online", "webwander.shtml": "Web Wanderings in EContent"}
_CITATION = re.compile(r"\. ([0-9]{2})\(([1-6])\): ?[0-9]+-[0-9]+,? ([A-Za-z.-]+) ([0-9]{4})\.?")
_MONTHS = {2: {"Feb.-Mar.", "Feb.-March"}, 3: {"March-April"}, 4: {"April-May", "April.-May"},
           5: {"May-June"}, 6: {"June-July"}, 8: {"Aug.-Sept.", "Aug.-Sep."},
           10: {"Oct.-Nov."}, 12: {"Dec."}}
_CATEGORIES = {"virtual": "Virtual Exhibition", "educational": "Educational Use",
               "membership": "Membership Use", "research": "Research Site",
               "professional": "Museum Professional's Site"}


def _item(page, index, link, year, rank=3, **details):
    # Only callers that matched an exact legacy URL may upgrade HTTP or
    # drop a subsection. Preserve the literal anchor in the witness.
    href = _href(link)
    target = urljoin(index, href.partition("#")[0]).replace("http://", "https://", 1)
    return dict(url=target, href=href, index=index, index_sha256=page.sha256, position=list(link.pos),
                year=year, title=page.text(link), rank=rank, **details)


def _links(page, node):
    return [a for a in page.find("a", node) if a.start in page.closed and _href(a)
            and page.text(a) and not page.find("a", a)]


def _column(path):
    """Recognize a path, never construct a download from a volume or issue."""
    if path == "archive/9805.html":
        return _ONLINE, 1998, 5
    if path == "archive/9903.shtml":
        return _ONLINE, 1999, 3
    match = re.fullmatch(r"archive/(9[6-9]|2000)(02|04|06|08|10|12)(a|econtent|ww)?\.html", path)
    if not match:
        return None
    year, month = int(match[1]), int(match[2])
    if year == 2000:
        return (_WANDER, year, month) if match[3] == "ww" else None
    if path == "archive/9802a.html" or match[3] == ("econtent" if year == 99 and month >= 8 else None):
        return ROOTS["notess"], 1900 + year, month


def _notess(page, url):
    children, items = [], []
    if url == ROOTS["notess"]:
        require(page.title() == "On the Net in DATABASE: A Column by Greg R. Notess", "wrong Database index")
        for row in page.find("li"):
            link = page.single("a", row)
            if row.start in page.closed and link and _COLUMNS.get(_href(link)) == page.text(link):
                children.append(urljoin(url, _href(link)))
    elif url == _WANDER:
        require(page.title() == "Web Wanderings: A Column in EContent by Greg R. Notess",
                "wrong Web Wanderings index")
    else:
        # The server appends the current date to the title. Only a citation
        # immediately after an archive link can supply an issue date.
        heading = page.single("h1", None)
        require(page.title().startswith("On the Net: A Column by Greg R. Notess ")
                and heading and page.text(heading) == '"On the Net" in Online', "wrong Online index")
    for row in page.find("li") if url == _ONLINE else page.rows():
        if row.start not in page.closed:
            continue
        for link in _links(page, row):
            href = _href(link)
            path = href.removeprefix("http://notess.com/write/" if href.startswith("http://") else _NOTESS)
            edition = _column(path)
            if not edition or edition[0] != url:
                continue
            _, year, month = edition
            end = page.tags[link.end].text_start if link.end < row.end else row.text_end
            stamp = _CITATION.fullmatch(" ".join("".join(page.parts[link.text_end:end]).split()))
            # The printed 1998 June column incorrectly links to June 1999.
            # Do not assign a second year or guess a corrected URL.
            if (not stamp or year not in YEARS or int(stamp[4]) != year or stamp[3] not in _MONTHS[month]
                    or int(stamp[1]) != year - (1976 if url == _ONLINE else 1977)
                    or int(stamp[2]) != (month + 1) // 2):
                continue
            items.append(_item(page, url, link, year, rank=2, period=f"{year}-{month:02d}"))
    return children, items


def _museum(page, url):
    year = 1999 if url == _MW99 else 1998
    title = "Archives & Museum Informatics: MW99 - Best of the Web" if year == 1999 else "MW98: BEST OF THE WEB"
    headings = [h for h in page.find("h3") if h.start in page.closed]
    require(page.title() == title and any(page.text(h).startswith("A juried competition,")
            and page.text(h).endswith(f'chose the "Best of the Web" in {year}.') for h in headings),
            "wrong Best of the Web index")
    children, items = [], []
    for h in headings:
        if year == 1998 and page.text(h).startswith('[See "Best of the Web 1999"'):
            link = page.single("a", h)
            if (_href(link) in (_MW99, _MW99.replace("https:", "http:"))
                    and page.text(link) == '"Best of the Web 1999"'):
                children.append(_MW99)
        if year == 1998 and page.text(h) == "Nominations Received" and h.end < len(page.tags):
            block = page.tags[h.end]
            link = page.single("a", block)
            if (block.tag == "blockquote" and block.start in page.closed
                    and _href(link) == "nomin.html" and page.text(link) == "assembled list"):
                items.append(_item(page, url, link, year))
    for table in page.find("table"):
        head = page.single("h3", table)
        if not head or page.text(head) != "The Categories" or table.start not in page.closed:
            continue
        for row in page.find("h4", table):
            if row.start < head.end or row.start not in page.closed:
                continue
            links = _links(page, row)
            if len(links) == 2:
                link, winner = links
                slug = _href(link).removesuffix(".html")
                label = "Online Exhibition" if year == 1999 and slug == "virtual" else _CATEGORIES.get(slug)
                if not label or _href(link) != slug + ".html" or label != page.text(link):
                    continue
                items.append(_item(page, url, link, year))
            elif len(links) == 1 and page.text(row) == "Best Overall Site and the winner is...":
                slug, winner = "overall", links[0]
            else:
                continue
            if _href(winner) == f"win_{slug}.html" and page.text(winner) == "and the winner is...":
                items.append(_item(page, url, winner, year, rank=2))
    if year == 1999:
        for h in page.find("h4"):
            if (h.start in page.closed and page.text(h) == "Previous Best of the Web contest results:"
                    and h.end < len(page.tags)):
                link = page.tags[h.end]
                if (link.tag == "a" and link.start in page.closed and _href(link) == "../../mw97/mw97best.htm#best"
                        and page.text(link) == "Museums and the Web 1997"):
                    items.append(_item(page, url, link, 1997))
    return children, items


def _australia(page, url):
    if url == ROOTS["gwb"]:
        heading = page.single("h1", None)
        require(page.title() == "Global Web Builders Australian Cyber Station"
                and heading and page.text(heading) == page.title(), "wrong Australian Cyber Station")
        # The guide spans several years. Dates in the footer and archive
        # notice do not date the other directories and commercial links.
        return ([_HEROES for a in _links(page, None) if _href(a) == "hero/heros.html"
                 and page.text(a) == "Global heroes"], [])
    require(page.title() == "Global Heroes", "wrong Global Heroes index")
    items = []
    for section in page.find("h3"):
        if section.start not in page.closed:
            continue
        for link in _links(page, section):
            match = re.fullmatch(r"Global Heroes in (199[67])", page.text(link))
            if match and _href(link) == "hero" + match[1][-2:] + ".html":
                items.append(_item(page, url, link, int(match[1])))
    return [], items


def parse(name, url, body):
    require(name in _INDEXES and url in _INDEXES[name] and isinstance(body, bytes), "wrong web review index")
    page = _JournalPage(body.decode("latin1").encode())
    page.sha256 = hashlib.sha256(body).hexdigest()
    require(page.single("title", None) and not page.find("base"), "invalid web review page")
    children, rows = {"notess": _notess, "muse": _museum, "gwb": _australia}[name](page, url)
    found = {}
    for row in rows:
        found.setdefault(row["url"], row)
    return list(dict.fromkeys(children)), sorted(found.values(), key=lambda item: -item["rank"])


def category(name, url):
    """Recognize only original paths, excluding guides, indexes and off-site awards."""
    if name == "notess" and url.startswith(_NOTESS) and _column(url[len(_NOTESS):]):
        return "resources", "us"
    if name == "muse" and url.startswith(_MUSE):
        path = url[len(_MUSE):]
        if path in ("mw97/mw97best.htm", "mw98/best/nomin.html"):
            return "nominees", "us"
        match = re.fullmatch(r"mw9[89]/best/(win_)?([a-z]+)\.html", path)
        if match and (match[2] in _CATEGORIES or match[1] and match[2] == "overall"):
            return ("winners" if match[1] else "nominees"), "us"
    if name == "gwb" and url in (_GWB + "hero/hero96.html", _GWB + "hero/hero97.html"):
        return "directory", "au"
    return None
