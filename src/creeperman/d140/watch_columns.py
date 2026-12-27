"""Dated INTERNET Watch columns. Only the carrier date is established here."""
from __future__ import annotations

from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _Page

_ORIGIN = "https://internet.watch.impress.co.jp"
_JOY = "JOYのおすすめ"
_SURF = "サオリ姉さんのSurfin'USA"
_NEWS = "ウォッチャー金丸のNEWS Watch"
_LABELS = {"joy": _JOY, "surfusa": _SURF, "watchdaily": _NEWS}
CATALOGS = {"watchdaily": _ORIGIN+"/www/news/backno/backno.htm"}
PAGES = {"joy": _ORIGIN+"/www/column/joy/index.htm",
         "surfusa": _ORIGIN+"/www/column/surfusa/backno/index.htm",
         "watchdaily97": _ORIGIN+"/www/news/backno1/backno.htm"}
_INDEXES = {**CATALOGS, **PAGES}
_FOLDERS = {key: url.rsplit("/", 1)[0]+"/" for key, url in _INDEXES.items()}
_NEWS_YEAR = {"watchdaily": 1998, "watchdaily97": 1997}
_PATHS = {
    "joy": r"19(99)(0[5-9])([0-9]{2})/index\.htm",
    "surfusa": r"(9[78])([0-9]{2})([0-9]{2})/index\.htm",
    "watchdaily": r"(98)(0[1-4])([0-9]{2})\.htm",
    "watchdaily97": r"(97)(0[2-9]|1[0-2])([0-9]{2})\.htm",
}
_JOY_DATE = re.compile(r"第[1-9][0-9]?回(?:（最終回）)?：1999\.([0-9]{1,2})\.([0-9]{1,2})")
_MONTH = re.compile(r"([0-9０-９]{1,2})月")


def issue(url):
    """Recognize only column-specific paths, including two documented exceptions."""
    if not isinstance(url, str):
        return None
    if url == _FOLDERS["surfusa"]+"980121/url.htm":
        return date(1998, 1, 21)
    if url == _FOLDERS["watchdaily"]+"970225.htm":
        return date(1997, 2, 25)
    for key, folder in _FOLDERS.items():
        if not url.startswith(folder):
            continue
        match = re.fullmatch(_PATHS[key], url[len(folder):])
        if not match:
            return None
        try:
            day = date(1900+int(match[1]), int(match[2]), int(match[3]))
        except ValueError:
            return None
        if key == "surfusa" and day > date(1998, 8, 19):
            return None
        return day
    return None


def _check_daily(page, key):
    heading = f"'{_NEWS_YEAR[key] % 100}年 バックナンバー"
    volumes = [t for t in page.find("h3") if "バックナンバー" in page.text(t)]
    require(page.title() == _NEWS and len(volumes) == 1 and page.text(volumes[0]) == heading,
            "wrong NEWS Watch volume")
    return volumes[0]


def children(key, text):
    """Follow only visibly named continuations of the captured column indexes."""
    require(key in ("watchcolumn", "watchdaily"), "unknown Watch column catalog")
    page = _Page(text.encode("utf-8"))
    if key == "watchcolumn":
        require(page.title() == "連載INDEX", "wrong Watch columns")
        labels = _LABELS
    else:
        _check_daily(page, key)
        labels = {"watchdaily97": "'97年 バックナンバー(2月～12月）を見る"}
    return {child for a in page.find("a") for child, label in labels.items()
            if a.attrs.get("href") == _INDEXES[child].removeprefix(_ORIGIN) and page.text(a) == label}


def _joy(page):
    require(page.title() == _JOY, "wrong JOY index")
    for link in page.find("a"):
        stamp = _JOY_DATE.fullmatch(page.text(link))
        if stamp:
            yield link, (1999, int(stamp[1]), int(stamp[2])), page.text(link), 3


def _surf(page):
    require(page.title() == _SURF+" -- バックナンバー", "wrong Surfin'USA index")
    year = None
    for tag in page.tags:
        if tag.tag == "i":
            year = {"'97": 1997, "'98": 1998}.get(page.text(tag))
        if tag.tag != "table" or not year:
            continue
        headers = page.find("th", tag)
        if len(headers) != 1 or not (month := _MONTH.fullmatch(page.text(headers[0]))):
            continue
        for row in page.find("tr", tag):
            cells = page.find("td", row)
            if row.start < headers[0].end or len(cells) != 2:
                continue
            links = page.find("a", cells[0])
            if len(links) != 1 or page.text(cells[0]) != page.text(links[0]):
                continue
            stamp = re.fullmatch(r"([0-9]{1,2})日", page.text(links[0]))
            title = page.text(cells[1])
            if stamp and title:
                yield links[0], (year, int(month[1]), int(stamp[1])), title, 3 if "サイト一覧" in title else 2


def _daily(page, key):
    volume = _check_daily(page, key)
    # In 1997 the last four months share a surrounding table. Each month
    # has its own cell containing its heading and a separate day grid.
    for section in page.find("td"):
        labels = page.find("strong", section)
        tables = page.find("table", section)
        if (section.start < volume.end or len(labels) != 1 or len(tables) != 1
                or labels[0].end > tables[0].start or not (month := _MONTH.fullmatch(page.text(labels[0])))):
            continue
        for cell in page.find("td", tables[0]):
            links = page.find("a", cell)
            day = page.text(cell)
            if len(links) == 1 and page.text(links[0]) == day and re.fullmatch(r"[0-9]{1,2}", day):
                stamp = (_NEWS_YEAR[key], int(month[1]), int(day))
                yield links[0], stamp, f"{_NEWS} {page.text(labels[0])}{day}日", 1


def candidates(key, body):
    require(key in _INDEXES, "unknown Watch column index")
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp932")
    page = _Page(text.encode("utf-8"))
    digest = hashlib.sha256(body).hexdigest()
    rows = _joy(page) if key == "joy" else _surf(page) if key == "surfusa" else _daily(page, key)
    found = {}
    for link, stamp, title, rank in rows:
        href = link.attrs.get("href") or ""
        if key == "watchdaily97" and href == "/www/news/backno/970225.htm":
            url = _ORIGIN+href
        else:
            url = _FOLDERS[key]+href
        day = issue(url)
        if not day or (day.year, day.month, day.day) != stamp:
            continue
        found.setdefault(url, dict(url=url, year=day.year, rank=rank, index=_INDEXES[key], index_sha256=digest,
                                   href=href, position=list(link.pos), title=title))
    return sorted(found.values(), key=lambda item: -item["rank"])
