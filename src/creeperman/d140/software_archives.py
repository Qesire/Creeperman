"""Read dated software columns from already acquired publisher indexes."""
from datetime import date
import re
from urllib.parse import urljoin

_MONTHS = "January February March April May June July August September October November December".split()
_DAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
_YEAR = r"(199[6-9]|200[01])"
_MONTH = r"(0[1-9]|1[0-2])"
_VEC = "https://www.vector.co.jp/magazine/softnews/"
_OS = "https://www.osnews.com/story/"
_MAC = "https://www.macrumors.com/"
_VEC_TITLES = {
    "writing": "文書作成", "net": "インターネット＆通信", "util": "ユーティリティ",
    "art": "画像＆サウンド", "business": "ビジネス", "personal": "パーソナル",
    "home": "家庭＆趣味", "edu": "学習＆教育", "game": "ゲーム", "amuse": "アミューズメント",
    "prog": "プログラミング", "hardware": "ハードウェア",
}


def _text(tag):
    return " ".join(tag.get_text(" ", strip=True).split()) if tag else ""


_VEC_INDEX = re.compile(re.escape(_VEC) + r"backnum/(?:past_year/" + _YEAR + r"/)?((win|mac)_([a-z]+))\.html")


def _vector_navigation(page, url, category, active_year):
    # Undated topic parents currently expose only 2009 and later. Traverse
    # witnessed historical links only, never graft a year onto a topic URL.
    for a in page.select("a[href]"):
        href = a["href"]
        if not re.fullmatch(r"(?:(?:https://www\.vector\.co\.jp)?/magazine/softnews/backnum/|(?:\.\./){1,2})?"
                            r"(?:past_year/)?(?:[0-9]{4}/)?(?:win|mac)_[a-z]+\.html", href):
            continue
        target = urljoin(url, href)
        match = _VEC_INDEX.fullmatch(target)
        if not match or target == url:
            continue
        year, section, platform, topic = match.groups()
        if not year or topic not in _VEC_TITLES or (platform == "mac" and topic in {"prog", "hardware"}):
            continue
        if any(tag.has_attr("hidden") or tag.get("aria-hidden") == "true" or
               tag.name in {"template", "script", "style", "noscript"} or
               re.search(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)", tag.get("style", ""), re.I)
               for tag in (a, *a.parents)):
            continue
        label = _text(a)
        title = _VEC_TITLES[topic] + ("（Windows）" if platform == "win" else "（Mac）")
        year_link = section == category and label == year+"年"
        topic_link = year == active_year and label == title
        if year_link or topic_link or label in (title+" "+year+"年", year+"年 "+title):
            yield target, None, f"Vector {title} {year}年"


def _vector(page, url):
    match = _VEC_INDEX.fullmatch(url)
    if not match:
        return
    year, category, platform, topic = match.groups()
    if topic not in _VEC_TITLES or (platform == "mac" and topic in {"prog", "hardware"}):
        return
    name = _VEC_TITLES[topic] + ("（Windows）" if platform == "win" else "（Mac）")
    prefix = "Vector： " if year or platform == "mac" else ""
    if _text(page.title) != prefix+"新着ソフトレビュー 公開記事一覧 " + name:
        return
    if not year:
        crumb = page.find("a", href="/magazine/softnews/")
        if crumb and _text(crumb.parent) == "TOP PAGE > ライブラリ > "+name:
            yield from _vector_navigation(page, url, category, year)
        return
    crumb = page.find("a", href="/magazine/softnews/backnum/"+category+".html")
    if not crumb or _text(crumb) != name or not _text(crumb.parent).endswith("> "+year+"年"):
        return
    yield from _vector_navigation(page, url, category, year)
    for a in page.select("li > b > a[href]"):
        path = re.fullmatch(r"\.\./\.\./\.\./([0-9]{6})/n\1(?:com)?[0-9]+\.html", a["href"])
        if not path or len(a.parent.find_all("a", recursive=False)) != 1:
            continue
        digits = path[1]
        # Legacy lists omit </li>. The next item may be nested in this one.
        labels = a.parent.find_next_siblings("font") + a.find_next_siblings("font")
        if (len(labels) != 1 or _text(labels[0]) != f"（{digits[:2]}.{digits[2:4]}.{digits[4:]}）"
                or digits[:2] != year[-2:]):
            continue
        try:
            stamp = date(int(year), int(digits[2:4]), int(digits[4:]))
        except ValueError:
            continue
        yield urljoin(url, a["href"]), stamp.isoformat(), _text(a)


def _osnews(page, url):
    match = re.fullmatch(re.escape(_OS)+"date/"+_YEAR+"/"+_MONTH+r"/(?:page/([1-9][0-9]*)/)?", url)
    if not match:
        return
    year, month, number = match.groups()
    label = _MONTHS[int(month)-1]
    if _text(page.find("h1")) != "Monthly Archive:: "+label+" "+year:
        return
    title = f"{label} – {year} – OSnews"
    if _text(page.title) != (f"{title} - Page {number}" if number else title):
        return
    for item in page.select("article > header"):
        links = item.select('h2[itemprop="headline"] > a[href]')
        stamps = item.select('[itemprop="datePublished"]')
        if len(links) != 1 or len(stamps) != 1:
            continue
        a, day = links[0], _text(stamps[0])
        if not re.fullmatch(re.escape(_OS)+r"[1-9][0-9]*/[a-z0-9-]+/", a["href"]):
            continue
        heading = " ".join(a.get("title", "").split())
        # A few December headlines repeat an italic series label literally
        # in the title attribute. Compare the same visible prefix and text.
        italic = re.fullmatch(r"<I>([^<>]+)</I> (.+)", heading, re.I)
        if italic and _text(a.find("i")) == italic[1]:
            heading = italic[1]+" "+italic[2]
        if _text(a) != heading or not day.startswith(year+"-"+month+"-"):
            continue
        try:
            if date.fromisoformat(day).isoformat() != day:
                continue
        except ValueError:
            continue
        yield a["href"], day, _text(a)
    for a in page.select(".pagination a[href]"):
        token = _text(a)
        if re.fullmatch(r"[1-9][0-9]*", token) and a["href"] == f"{_OS}date/{year}/{month}/page/{token}/":
            yield a["href"], None, f"OSnews, {label} {year}, page {token}"
    for option in page.select('select[name="archive-dropdown"] > option[value]'):
        month_page = re.fullmatch(re.escape(_OS)+"date/"+_YEAR+"/"+_MONTH+"/", option["value"])
        if month_page and (month_page[1], month_page[2]) != (year, month):
            target = f"{_MONTHS[int(month_page[2])-1]} {month_page[1]}"
            if re.fullmatch(re.escape(target)+r" \([1-9][0-9]*\)", _text(option)):
                yield option["value"], None, "OSnews, "+target


def _mac(page, url):
    match = re.fullmatch(re.escape(_MAC)+"archive/"+_YEAR+"/"+_MONTH+"/", url)
    if not match:
        return
    year, month = match.groups()
    label = _MONTHS[int(month)-1]
    title = f"MacRumors Story Archive - {label} {year}"
    if _text(page.title) != title or _text(page.find("h1")) != title:
        return
    for item in page.select("main > ul > li"):
        links, bylines = item.select("h5 > a[href]"), item.find_all("div", recursive=False)
        if len(links) != 1 or len(bylines) != 1:
            continue
        a, byline = links[0], bylines[0]
        path = re.fullmatch(re.escape(_MAC+year+"/"+month+"/")+r"([0-9]{2})/[a-z0-9-]+/", a["href"])
        if not path:
            continue
        try:
            stamp = date(int(year), int(month), int(path[1]))
        except ValueError:
            continue
        if _text(byline).startswith(f"{_DAYS[stamp.weekday()]} {label} {stamp.day}, {year} "):
            yield a["href"], stamp.isoformat(), _text(a).removeprefix("•").strip()


def parse(name, page, url):
    """Emit publisher originals and actual continuation URLs. Dates apply only to the carrier."""
    reader = {"vectorjp": _vector, "macrumors": _mac, "osnews": _osnews}.get(name)
    if not reader or page.find("base") or len(page.select("head > title")) != 1:
        return
    if name != "vectorjp" and len(page.find_all("h1")) != 1:
        return
    if any(link.get("href") != url for link in page.select('link[rel~="canonical"]')):
        return
    rows, conflicts = {}, set()
    for dest, published, title in reader(page, url):
        if not title or len(title) > 512 or "�" in title or dest == url:
            continue
        item = dest, published, title
        if rows.setdefault(dest, item) != item:
            conflicts.add(dest)
    for dest, item in rows.items():
        if dest not in conflicts:
            yield item
