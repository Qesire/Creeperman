"""Witnessed Japanese publisher calendars. Dates locate issues only."""
from datetime import date
import re
from urllib.parse import urljoin

ROOTS = {
    "movinjp": "https://www.movin.co.jp/consulinfo/mm/bn2001.html",
    "hatenajp": "https://magazine.hatenastaff.com/archive/2001",
    "gamecityjp": "https://www.gamecity.ne.jp/angelique/magazine/backno/backno.htm",
}
_YEAR = r"(1999|200[01])"
# The three annual Consultant Info lists print a disjoint volume range.
# Never promote an issue from a neighbouring year under a copied header.
_VOLUMES = {"1999": range(1, 14), "2000": range(14, 28), "2001": range(28, 39)}
_PROMOTION = re.compile(r"(?:^|[-_ ])(?:ads?|advertisement|sponsor(?:ed)?)(?:$|[-_ ])", re.I)


def _only(tag, selector):
    items = tag.select(selector, limit=2)
    return items[0] if len(items) == 1 else None


def _text(tag):
    if not tag:
        return ""
    for item in (tag, *tag.parents, *tag.find_all(True)):
        if (item.name in {"template", "script", "noscript", "style", "svg", "aside"}
                or item.has_attr("hidden") or item.get("aria-hidden", "").lower() == "true"
                or re.search(r"display\s*:\s*none|visibility\s*:\s*hidden", item.get("style", ""), re.I)
                or _PROMOTION.search(" ".join([item.get("id", ""), *item.get("class", [])]))
                or item.has_attr("download") or item.has_attr("ping")
                or any(value.lower() == "sponsored" for value in item.get("rel", []))
                or any(key.startswith("on") for key in item.attrs)):
            return ""
    return " ".join(tag.get_text(" ", strip=True).split())


def _movin(page, url):
    match = re.fullmatch(r"https://www[.]movin[.]co[.]jp/consulinfo/mm/bn" + _YEAR + r"[.]html", url)
    if not match:
        return
    year = match[1]
    head = "メールマガジンバックナンバー"
    title = f"{head} {year}年"
    panel = _only(page, "#cate_contents > .cate_contents_right")
    if (not panel or _text(page.title) != title+"｜転職サービスのムービン"
            or _text(_only(panel, ":scope > .cate_title > h1")) != title):
        return
    for section in panel.select(":scope > .cate_title_h2a"):
        heading = _text(_only(section, ":scope > h2"))
        box = section.find_next_sibling()
        if not box or "p2" not in box.get("class", []):
            continue
        if heading == head:
            for li in box.select(":scope > ul.list > li"):
                link = _only(li, ":scope > a[href]")
                label = _text(link)
                issue = re.fullmatch(r"vol[.]([1-9][0-9]?) .+", label)
                if (issue and _text(li) == label and link["href"] == issue[1]+".html"
                        and int(issue[1]) in _VOLUMES[year]):
                    yield urljoin(url, link["href"]), year, "Consultant Info "+label
        elif heading == "年別":
            for link in box.select(":scope > ul.list2 > li > a[href]"):
                other = re.fullmatch("bn"+_YEAR+"[.]html", link["href"])
                if other and other[1] != year and _text(link) == other[1]+"年":
                    yield urljoin(url, link["href"]), None, _text(link)


def _hatena(page, url):
    heading = "2001-01-01から1年間の記事一覧"
    canonical = _only(page, 'head link[rel~="canonical"]')
    if (url != ROOTS["hatenajp"] or not canonical or canonical.get("href") != url
            or _text(page.title) != heading+" - 週刊はてな バックナンバー"
            or _text(_only(page, "#main-inner > h2.archive-heading")) != heading):
        return
    for section in page.select("#main-inner > .archive-entries > section.archive-entry"):
        header = _only(section, ":scope > .archive-entry-header")
        if not header:
            continue
        title = _only(header, ":scope > h1.entry-title > a.entry-title-link[href]")
        stamp = _only(header, ":scope > .archive-date > a[href] > time[datetime]")
        snippet = _text(_only(section, ":scope > .archive-entry-body > p.entry-description"))
        star = _only(section, ":scope > .archive-entry-body span.star-container")
        label = _text(title)
        if not (label and stamp and star):
            continue
        day = stamp["datetime"]
        if not re.fullmatch(r"2001-[0-9]{2}-[0-9]{2}", day):
            continue
        try:
            issued = date.fromisoformat(day)
        except ValueError:
            continue
        path = day.replace("-", "/")
        printed = f"発行日：2001年{issued.month}月{issued.day}日 発行者：有限会社はてな"
        if (_text(stamp).replace(" ", "") != day or stamp.get("title") != day
                or stamp.parent["href"] != "https://magazine.hatenastaff.com/archive/"+path
                or not re.fullmatch(r"https://magazine[.]hatenastaff[.]com/entry/"+path
                                    +r"/(?:[01][0-9]|2[0-3])[0-5][0-9][0-5][0-9]", title["href"])
                or star.get("data-hatena-star-url") != title["href"] or star.get("data-hatena-star-title") != label
                or snippet.count("発行日：") != 1
                or not re.search(r"速報！ 第[1-5]号 "+printed, snippet)):
            continue
        yield title["href"], day, label


def _edition(issued, label, suffix):
    # Specials have no volume number. The second mailing on a day has its
    # own witnessed suffix and must not replace that day's regular issue.
    if label == "臨時号":
        return suffix in ({"s"} if issued.year == 2000 else {"", "b"})
    if suffix:
        return False
    if label == "- 号外 -":
        return issued.year == 2001
    if label.startswith("創刊"):
        return issued.year == 2000 and issued.month == 1
    number = int(label[4:])
    return number in (range(4, 50) if issued.year == 2000 else range(50, 100))


def _game_issues(table, url):
    for cell in table.select(":scope > tr > td"):
        anchor = _only(cell, "a[href]")
        label = _text(anchor)
        if not label or label != _text(cell):
            continue
        printed = re.fullmatch(r"(200[01])/([0-9]{1,2})/([0-9]{1,2})号? ?"
                               r"(Vol[.][1-9][0-9]?|創刊[23]?号|臨時号|- 号外 -)", label)
        path = re.fullmatch(r"(200[01])/([0-9]{6})([bs]?)[.]htm", anchor["href"])
        if not printed or not path:
            continue
        try:
            issued = date(*map(int, printed.groups()[:3]))
        except ValueError:
            continue
        if (issued < date(2000, 1, 14) or issued > date(2001, 12, 28)
                or path[1] != printed[1] or path[2] != issued.strftime("%y%m%d")
                or not _edition(issued, printed[4], path[3])):
            continue
        name = "週刊アンジェ通信" if issued < date(2000, 11, 3) else "週刊ネオロマンス通信"
        yield urljoin(url, anchor["href"]), issued.isoformat(), name+" "+label


def _gamecity(page, url):
    if (url != ROOTS["gamecityjp"] or _text(page.title) != "バックナンバー"
            or _text(page.select_one('font[size="6"]')) != "Backnumber Index"):
        return
    for table in page.select('table[width="638"]'):
        if _text(table.find_previous("font", size="6")) == "2000 - 2001":
            yield from _game_issues(table, url)


def parse(name, page, url):
    if name == "movinjp":
        yield from _movin(page, url)
    elif name == "gamecityjp":
        yield from _gamecity(page, url)
    elif name == "hatenajp":
        yield from _hatena(page, url)
