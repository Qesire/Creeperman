"""Discover named web resources and implementations linked from W3C news.

Archive dates identify the news item, not the websites in the announcement.
Only a visible next-page link advances the search.
"""
from datetime import date
import re
from urllib.parse import urljoin

from .common import require
from .publisher_directories import _Page, _norm

_BASE = "https://www.w3.org/news/"
# Printed last pages in the three historical volumes. These aren't query seeds.
_LAST = {1999: 4, 2000: 11, 2001: 23}
ROOTS = {f"w3{year}": _BASE+str(year)+"/" for year in _LAST}
PAGES = {f"{key}p{page}": url+f"?page={page}" for key, url in ROOTS.items()
         for page in range(2, _LAST[int(key[2:])]+1)}
_INDEXES = {**ROOTS, **PAGES}
_PATH = re.compile(re.escape(_BASE) + r"(1999|200[01])/[a-z0-9][a-z0-9-]*/")
_MONTHS = "January February March April May June July August September October November December".split()
_RESOURCE = re.compile(r"\b(?:sites?|home ?pages?|collections?|portals?|tools?|guides?|resources?|archives?|"
                       r"implementations?|implementors?|implementers?|software|services?|test suites?|"
                       r"libraries|validators?|demos?|translations?|mirror|launched|launches|Amaya|Jigsaw)\b", re.I)


class _News(_Page):
    def handle_starttag(self, tag, attrs):
        # The common article parser hides navigation. Keep only the official
        # pagination block to follow the witnessed rel=next link.
        if tag == "nav" and dict(attrs).get("aria-labelledby") == "pagination":
            super().handle_starttag("div", attrs)
            self.stack[-1] = tag, self.stack[-1][1]
        else:
            super().handle_starttag(tag, attrs)


def issue(url):
    m = _PATH.fullmatch(url)
    return int(m[1]) if m else None


def candidates(key, body, next_pages):
    base = _INDEXES[key]
    root, _, offset = key.partition("p")
    year = int(root[2:])
    page = _News(body)
    require(any(page.text(t) == f"News - {year}" for t in page.find("h1")), "wrong W3C volume")
    current = int(offset or 1)
    pages = re.findall(r"\bThis is page (\d+), displaying results\b", _norm(" ".join(page.parts)))
    require(pages == [str(current)], "wrong W3C page")
    successor = root+"p"+str(current+1)
    if next_pages is not None and successor in PAGES:
        nav = [tag for tag in page.find("div") if tag.attrs.get("aria-labelledby") == "pagination"]
        for a in (page.find("a", nav[0]) if len(nav) == 1 else []):
            href = a.attrs.get("href") or ""
            if (page.text(a) == "Next" and a.attrs.get("rel") == "next"
                    and urljoin(base, href) == PAGES[successor]):
                next_pages.add(successor)
                break
    found = {}
    for h in page.find("h2"):
        links = page.find("a", h)
        if len(links) != 1:
            continue
        link, = links
        title = page.text(link)
        href = link.attrs.get("href") or ""
        if not _RESOURCE.search(title) or not href.startswith(("/news/", _BASE)):
            continue
        url = urljoin(base, href)
        if issue(url) != year or ".." in href or url in found:
            continue
        # Require the visible calendar day and, where present, its datetime.
        stamp = None
        for tag in page.tags[h.end:]:
            if tag.tag in ("h1", "h2", "a", "li"):
                break
            if tag.tag == "time":
                stamp = tag
                break
        if stamp is None or _norm("".join(page.parts[h.text_end:stamp.text_start])) not in ("", "Published:"):
            continue
        parts = page.text(stamp).split()
        if len(parts) != 3 or parts[1] not in _MONTHS or parts[2] != str(year):
            continue
        try:
            issued = date(year, _MONTHS.index(parts[1])+1, int(parts[0])).isoformat()
        except ValueError:
            continue
        if (stamp.attrs.get("datetime", issued) or "")[:10] != issued:
            continue
        found[url] = dict(url=url, rank=1, year=year, published=issued, title=title,
                          index=base, href=href, position=list(link.pos), index_sha256=page.sha256)
    return list(found.values())
