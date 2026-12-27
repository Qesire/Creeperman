"""Publisher-listed monthly editions of Dan Pollock's daily site reviews.

The menu dates the edition. Individual reviewed sites still need their own
dated entry in the downloaded original.
"""
import re

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage
from .publisher_directories import _MONTHS
from .web_columns import _href

_ORIGIN = "https://someonewhocares.org"
ROOTS = {"danweb": _ORIGIN+"/siteoftheday/"}
HOPS = {"danweb": 1}
_MONTH = {name.lower(): number for number, name in enumerate(_MONTHS, 1)}
_PATH = re.compile(r"/siteoftheday/([0-9]{4})/([a-z]+)/")


def category(name, url):
    if name == "danweb" and url.startswith(_ORIGIN):
        period = _PATH.fullmatch(url[len(_ORIGIN):])
        if period and int(period[1]) in YEARS and period[2] in _MONTH:
            return "site-of-the-day", "global"
    return None


def parse(name, url, body):
    require(name in ROOTS and url == ROOTS[name] and isinstance(body, bytes), "wrong daily sites source")
    page = _JournalPage(body)
    menu = page.single("div", None, "MENU")
    listing = menu and page.single("div", menu, "MENUBODY")
    heading = page.single("h1", None)
    require(not page.find("base") and page.single("title", None)
            and page.title() == "Dan Pollock's Site Of The Day"
            and heading and page.text(heading) == "site of the day"
            and listing and menu.attrs.get("id") == "top", "wrong daily sites archive")
    found = {}
    year, cursor = None, listing.line
    for link in page.find("a", listing):
        # The year is a separate printed row, delimited by BR tags. Do not
        # carry a date through an unrecognized or out-of-range separator.
        for line in page.lines[cursor:link.line]:
            label = " ".join("".join(line).split())
            if label and label not in _MONTH:
                stamp = re.fullmatch(r"-- ([0-9]{4}) --", label)
                year = int(stamp[1]) if stamp else None
        cursor = link.line
        month = page.text(link)
        href = _href(page, link)
        if (year not in YEARS or not link.has("MENU") or month not in _MONTH
                or "".join(page.lines[link.line]).strip() != month
                or href != f"/siteoftheday/{year}/{month}/"):
            continue
        target = _ORIGIN+href
        found.setdefault(target, dict(index=url, index_sha256=page.sha256, href=href, url=target,
                                      position=list(link.pos), title=month, year=year, rank=3,
                                      published=f"{year}-{_MONTH[month]:02d}"))
    return [], list(found.values())
