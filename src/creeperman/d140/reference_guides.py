"""Find historical guides and newsletters. Dates describe the guides only."""
from __future__ import annotations

import hashlib
import re
from datetime import date
from urllib.parse import urljoin

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage, _href
from .publisher_directories import _MONTHS

_JINFO = "https://www.jinfo.com/go/newsletter/"
ROOTS = {
    "epinet": "https://epi.socinfo.fr/epinet/epinet40.htm",
    "grimme": "https://www.grimme-online-award.de/archiv/2001/nominierte",
    "freepint": _JINFO + "year/",
    "djsmap": "https://www.djsmapping.com/hotlinks99.shtml",
    "istlweb": "https://webdoc.sub.gwdg.de/edoc/aw/ucsb/istl/webliographies.html",
}
HOPS = {name: 2 if name == "freepint" else 1 for name in ROOTS}
_SPECIAL = {
    "grimme": ("Nominierte - Grimme Online Award", "Grimme Online Award 2001", "/archiv/2001/nominierte/alle",
               "Zur Gesamtansicht aller Nominierten auf einer Seite"),
    "epinet": ("EPI.Net40", "Numéro 40 - 12 Février 2001", "epinet40b.htm", "Seconde partie"),
}
_YEARS = {str(year) for year in YEARS}
_ANNUAL = re.compile(re.escape(ROOTS["freepint"]) + r"([0-9]{4})(?:\?page=([2-9]|[1-9][0-9]+))?")
_PAPER = re.compile(r"([0-9]{2})-(spring|summer|fall|winter)/[a-z][a-z0-9]*\.html")
_STAMP = re.compile(r"[A-Z][a-z]+day, ([0-9]{1,2})(?:st|nd|rd|th) ([A-Z][a-z]+) ([0-9]{4})")


class _Newsletter(_JournalPage):
    # The shared evidence reader omits navigation. Retain it only for the
    # explicit rel=next link, never as an issue or a source of publication dates.
    def handle_starttag(self, tag, attrs):
        super().handle_starttag("_nav" if tag == "nav" else tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("_nav" if tag == "nav" else tag)


def _item(page, index, link, year, rank=3, **details):
    href = _href(link)
    return dict(index=index, index_sha256=page.sha256, position=list(link.pos), href=href,
                url=urljoin(index, href), title=page.text(link), year=year, rank=rank, **details)


def _hotlinks(page, url):
    require(page.title() == "Hotlinks for 1999", "wrong DJS Hotlinks index")
    # The same menu precedes and follows the weekly selections.
    menu = False
    for tag in page.tags:
        if tag.tag == "p":
            menu = (tag.has("header1") and tag.start in page.closed
                    and page.text(tag) == "Click here to see all the hotlinks from Previous Years:")
        elif tag.tag == "a" and menu and tag.start in page.closed:
            label = page.text(tag)
            if label in _YEARS and _href(tag) == f"hotlinks{label[-2:]}.shtml":
                yield _item(page, url, tag, int(label))
        elif tag.tag != "a":
            menu = False


def _papers(page, url):
    heading = page.single("h1", None)
    require(heading and page.text(heading) == "Webliographies from ISTL"
            and page.title() == "Issues in Science & Technology Librarianship", "wrong ISTL index")
    # The 1990s list omits </li>. Bind the season to the text immediately
    # following each anchor, stopping at the next element, not the end of UL.
    for listing in page.find("ul"):
        if listing.start < heading.end:
            continue
        for link in page.find("a", listing):
            match = _PAPER.fullmatch(_href(link))
            if (not match or not page.text(link) or link.start not in page.closed
                    or page.tags[link.start - 1].tag != "li"):
                continue
            end = page.tags[link.end].text_start if link.end < listing.end else listing.text_end
            stamp = "".join(page.parts[link.text_end:end]).strip()
            for year in YEARS:
                if (match[1] == str(year)[-2:] and stamp == f"({match[2].title()} {year})"):
                    yield _item(page, url, link, year, season=match[2])


def _issues(page, url, year, navigation):
    for row in page.find("p"):
        if (not row.has("intro_par") or row.start not in page.closed
                or any(nav.start < row.start < nav.end for nav in navigation)):
            continue
        link = page.single("a", row)
        stamp = page.single("font", row)
        if not link or not stamp or stamp.start < link.end:
            continue
        match = _STAMP.fullmatch(page.text(stamp))
        if not match or int(match[3]) != year or match[2] not in _MONTHS:
            continue
        try:
            day = date(year, _MONTHS.index(match[2]) + 1, int(match[1]))
        except ValueError:
            continue
        title, href = page.text(link), _href(link)
        issue = re.fullmatch(r"FreePint No\.([1-9][0-9]*)", title)
        if issue and href == _JINFO + issue[1]:
            yield _item(page, url, link, year, rank=2, index_date=day.isoformat())
        elif (title == f"FreePint Index - {match[2]} {year}"
              and re.fullmatch(re.escape(_JINFO) + rf"(?:{year % 100:02}|{year})index[ab]?", href)):
            yield _item(page, url, link, year, rank=1, index_date=day.isoformat())


def _newsletters(page, url):
    root = ROOTS["freepint"]
    heading = page.single("h1", None)
    require(heading and page.text(heading) == "Jinfo Newsletter: Year", "wrong Jinfo index")
    navigation = page.find("_nav")
    children = []
    if url == root:
        require(page.title() == "Jinfo: Newsletter Archive - Year", "wrong Jinfo archive")
        for listing in page.find("ul"):
            if (not listing.has("plain") or listing.start < heading.end
                    or any(nav.start < listing.start < nav.end for nav in navigation)):
                continue
            for link in page.find("a", listing):
                label = page.text(link)
                if (link.start in page.closed and label in _YEARS
                        and _href(link) == root + label):
                    children.append(_href(link))
        return children, ()
    annual = _ANNUAL.fullmatch(url)
    require(annual and int(annual[1]) in YEARS and page.title() == "Jinfo: Newsletter Archive -" + annual[1],
            "wrong Jinfo archive year")
    target = root + annual[1] + "?page=" + str(int(annual[2] or 1) + 1)
    for nav in navigation:
        for link in page.find("a", nav):
            if (link.start in page.closed and link.attrs.get("rel") == "next"
                    and _href(link) == target):
                children.append(target)
    return children, _issues(page, url, int(annual[1]), navigation)


def parse(name, url, body):
    """Return distinct, witnessed index continuations and original descriptors."""
    require(name in ROOTS and isinstance(body, bytes)
            and (name == "freepint" or url == ROOTS[name]), "wrong reference guide index")
    if name == "epinet":
        # The archive has a few Latin-1 bytes in otherwise UTF-8 markup.
        # Keep the original digest and require exact visible anchor text.
        page = _JournalPage(body.decode("utf-8", errors="replace").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    elif name == "djsmap":
        page = _JournalPage(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    else:
        page = (_Newsletter if name == "freepint" else _JournalPage)(body)
    bases = page.find("base")
    require(not bases or (name == "grimme" and len(bases) == 1 and
                          _href(bases[0]) == "https://www.grimme-online-award.de"),
            "unexpected reference guide base")
    if name in _SPECIAL:
        title, stamp, href, label = _SPECIAL[name]
        require(page.title() == title and stamp in " ".join("".join(page.parts).split()),
                "wrong guide edition")
        children = []
        rows = (_item(page, url, a, 2001) for a in page.find("a")
                if a.start in page.closed and _href(a) == href and page.text(a) == label)
    elif name == "freepint":
        children, rows = _newsletters(page, url)
    else:
        children, rows = [], (_hotlinks if name == "djsmap" else _papers)(page, url)
    found = {}
    for row in rows:
        if row["url"] != url:
            found.setdefault(row["url"], row)
    return list(dict.fromkeys(children)), list(found.values())


def category(name, url):
    """Keep the recommendation series separate from general magazine articles."""
    if name in _SPECIAL and url == urljoin(ROOTS[name], _SPECIAL[name][2]):
        return ("nominees", "de") if name == "grimme" else ("education", "fr")
    if name == "freepint" and re.fullmatch(re.escape(_JINFO) + r"(?:[1-9][0-9]*|(?:19|20)?[0-9]{2}index[ab]?)", url):
        return "newsletter", "uk"
    if name == "istlweb" and re.fullmatch(re.escape(ROOTS[name].rsplit("/", 1)[0]+"/") + _PAPER.pattern, url):
        return "webliographies", "us"
    if name == "tidbits" and re.fullmatch(
            r"https://tidbits\.com/(?:199[6-9]|200[01])/[0-9]{2}/[0-9]{2}/[a-z0-9][a-z0-9-]*/", url):
        return "weekly", "us"
    return None
