"""Companion lists from the Home & Hearth award index.

The 1999 legend dates the collection for discovery. Neither an award nor a
website year is assigned to an entry. The index is itself the general list.
"""
from urllib.parse import urljoin

from .common import require
from .dated_archive import _ArchivePage

_BASE = "https://www.geocities.ws/Heartland/Hills/3678/"
ROOTS = {"geocities": _BASE + "winners.htm"}
HOPS = {"geocities": 1}
_LISTS = {
    "regwin.htm": "Religious Sites",
    "petwin.htm": "Pet Sites",
    "medwin.htm": "Medical Sites",
    "orgwin.htm": "Special Organizations",
    "design.htm": "Web Site Design",
    "travel.htm": "Travel/Tourism",
    "sports.htm": "Sports Related Sites",
    "games.htm": "Game Related Sites",
    "intwin.htm": "International Sites",
    "famwin.htm": "Family Sites",
    "perwin.htm": "Personal Pages",
    "vetwin.htm": "Veterans' Sites",
    "music.htm": "The Arts",
}


def category(name, url):
    if name == "geocities" and url.startswith(_BASE) and url[len(_BASE):] in _LISTS:
        return "winners", "global"
    return None


def parse(name, url, body):
    require(name == "geocities" and url == ROOTS[name], "wrong award index")
    page = _ArchivePage(body)
    require(page.title() == "Award of Excellence Winners" and not page.find("base"),
            "wrong award title or base")
    legends = [t for t in page.find("blockquote") if "separate categories" in page.text(t)]
    require(len(legends) == 1 and page.text(legends[0]).endswith(
        "Sites listed as NEW! are for month of October, 1999. "
        "Sites listed as NEW! are for the month of September, 1999"), "wrong award edition")
    # Read only the category bar immediately following the legend. The list
    # below it contains unrelated links, including links to other hosted sites.
    menu = next((t for t in page.tags[legends[0].end:] if t.tag != "br"), None)
    require(menu and menu.tag == "center", "missing award category bar")
    found = {}
    for link in page.find("a", menu):
        href = link.attrs.get("href")
        if (href not in _LISTS or page.text(link) != _LISTS[href] or link.start not in page.closed
                or page.find("a", link) or "ping" in link.attrs or any(k.startswith("on") for k in link.attrs)):
            continue
        found.setdefault(href, dict(index=url, index_sha256=page.sha256, href=href, url=urljoin(url, href),
                                    title=page.text(link), position=list(link.pos), year=1999, rank=3))
    return [], list(found.values())
