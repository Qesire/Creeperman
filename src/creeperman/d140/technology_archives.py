"""Parse witnessed ＠IT and ComputerBase month pages without fetching links."""
from datetime import date, datetime
import re

_CB = "https://www.computerbase.de"
_AT = "https://atmarkit.itmedia.co.jp"
_YEAR = r"(199[6-9]|200[01])"
_MONTH = r"(0[1-9]|1[0-2])"
_ROUTES = {
    "computerbase": (_CB, re.compile(r"/" + _YEAR + "-" + _MONTH + "/")),
    "atmarkit": (_AT, re.compile(r"/news/backnumber/" + _YEAR + "/" + _MONTH + r"\.html")),
}
_DE = "Januar Februar März April Mai Juni Juli August September Oktober November Dezember".split()
_DAY = "Montag Dienstag Mittwoch Donnerstag Freitag Samstag Sonntag".split()


def _txt(tag):
    return " ".join(tag.stripped_strings).strip() if tag else ""


def _visible(tag):
    while tag and tag.name != "[document]":
        if (tag.name in {"template", "script", "noscript", "style", "svg"}
                or tag.has_attr("hidden") or tag.get("aria-hidden", "").lower() == "true"
                or re.search(r"display\s*:\s*none|visibility\s*:\s*hidden", tag.get("style", ""), re.I)):
            return False
        tag = tag.parent
    return True


def _path(link, host):
    if (not link or not _visible(link) or link.has_attr("ping") or link.has_attr("download")
            or any(k.startswith("on") for k in link.attrs)
            or any(not _visible(c) for c in link.find_all(True))):
        return ""
    return (link.get("href") or "").removeprefix(host)


def _cb_archive(page):
    if _txt(page.h1) != "Archiv" or _txt(page.title) != "Archiv - ComputerBase":
        return
    for group in page.select("main#content ul.archive-index > li.archive-index__group"):
        years = group.find_all("h2", class_="archive-index__group-title", recursive=False)
        if len(years) != 1 or not _visible(years[0]):
            continue
        for a in group.select(":scope > ul.archive-index__group-months > li > a"):
            path = _path(a, _CB)
            month = _ROUTES["computerbase"][1].fullmatch(path)
            if not month or _txt(years[0]) != month[1]:
                continue
            if _txt(a) == f"{_DE[int(month[2])-1]} {month[1]}":
                yield _CB + path, None, _txt(a)


def _cb(page, y, m):
    expected = f"Archiv {_DE[m-1]} {y}"
    if _txt(page.h1) != expected or _txt(page.title) != expected + " - ComputerBase":
        return
    for ul in page.select("main#content ul.ticker"):
        group = ul.find_previous_sibling()
        if (not group or "ticker-group" not in group.get("class", []) or not _visible(group)):
            continue
        for li in ul.find_all("li", recursive=False):
            clocks = li.find_all("time", class_="ticker__date", recursive=False)
            links = li.select(":scope > div.ticker__body > a.ticker__article-link")
            if len(clocks) != 1 or len(links) != 1 or not _visible(clocks[0]):
                continue
            t, a = clocks[0], links[0]
            stamp = t.get("datetime", "")
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\+0[12]:00", stamp):
                continue
            try:
                d = datetime.fromisoformat(stamp).date()
            except ValueError:
                continue
            if ((d.year, d.month) != (y, m) or _txt(t) != stamp[11:16]
                    or _txt(group) != f"{_DAY[d.weekday()]}, {d.day}. {_DE[m-1]} {y}"):
                continue
            path = _path(a, _CB)
            match = re.fullmatch(r"/(news|artikel)/[a-z0-9-]+/[a-z0-9-]+\.[1-9][0-9]*/", path)
            headings = a.find_all("span", class_="ticker__article-heading", recursive=False)
            if match and len(headings) == 1 and _visible(headings[0]) and _txt(headings[0]):
                title = _txt(headings[0]) if match[1] == "news" else _txt(a).replace(" :", ":")
                yield _CB + path, d.isoformat(), title
    for a in page.select("form.archive-nav > a.archive-nav__link--enabled"):
        path = _path(a, _CB)
        match = _ROUTES["computerbase"][1].fullmatch(path)
        if match:
            yy, mm = map(int, match.groups())
            step = 12 * (yy-y) + mm-m
            label = _DE[mm-1][:3] + f" {yy}"
            if (step == 1 and _txt(a) == "« " + label) or (step == -1 and _txt(a) == label + " »"):
                yield _CB + path, None, label


def _at(page, y, m):
    expected = f"{y}年{m}月のニュース一覧"
    sections = page.select("#centercol > #newsindex")
    if (_txt(page.h1) != expected or _txt(page.title) not in
            {expected + " − ＠IT", expected + " － ＠IT"} or len(sections) != 1
            or page.h1.find_next_sibling() is not sections[0]):
        return
    for h in sections[0].find_all("h2", recursive=False):
        day = re.fullmatch(fr"{y}/{m}/([1-9]|[12][0-9]|3[01])", _txt(h))
        if not day or not _visible(h):
            continue
        try:
            d = date(y, m, int(day[1]))
        except ValueError:
            continue
        ul = h.find_next_sibling()
        if ul and ul.name == "a" and not _txt(ul) and ul.img:
            ul = ul.find_next_sibling()
        if not ul or ul.name != "ul":
            continue
        for li in ul.find_all("li", recursive=False):
            links = li.find_all("a")
            if len(links) != 1 or links[0].parent is not li:
                continue
            a = links[0]
            path = _path(a, _AT)
            if re.fullmatch(fr"/news/{d:%Y%m}/{d:%d}/[a-zA-Z0-9_-]+\.html", path) and _txt(a):
                yield _AT + path, d.isoformat(), _txt(a)
    for a in page.select("#centercol > #bknum-menu dd > a"):
        path = _path(a, _AT)
        match = _ROUTES["atmarkit"][1].fullmatch(path)
        if match:
            yy, mm = map(int, match.groups())
            if (yy == y and _txt(a) == f"{mm}月") or (mm == 12 and _txt(a) == f"{yy}年"):
                yield _AT + path, None, f"{yy}年{mm}月"


def parse(name, page, url):
    if name not in _ROUTES or not isinstance(url, str):
        return
    host, route = _ROUTES[name]
    month = route.fullmatch(url[len(host):]) if url.startswith(host) else None
    if (page.find("base") or len(page.find_all("title")) != 1
            or len(page.find_all("h1")) != 1 or not _visible(page.h1)):
        return
    if name == "computerbase" and url == _CB + "/archiv/":
        yield from dict.fromkeys(_cb_archive(page))
        return
    if not month:
        return
    reader = _cb if name == "computerbase" else _at
    picked, conflict = {}, set()
    for target, published, title in reader(page, *map(int, month.groups())):
        if target == url:
            continue
        if picked.setdefault(target, (published, title)) != (published, title):
            conflict.add(target)
    for target, (published, title) in picked.items():
        if target not in conflict:
            yield target, published, title
