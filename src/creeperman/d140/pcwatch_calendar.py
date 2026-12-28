"""PC Watch issues and visibly dated stories from the publisher's original calendar."""
from datetime import date
import hashlib
import re
from urllib.parse import urljoin

from .index_leads import _Index
from .web_columns import _href

_BASE = "https://pc.watch.impress.co.jp/docs/article/backno/"
ROOT = _BASE + "98index.htm"
_MONTH = re.compile(re.escape(_BASE) + r"(9[6-9]|200[01])(0[1-9]|1[012])[.]htm")
_STORY = re.compile(r"https://pc[.]watch[.]impress[.]co[.]jp/docs/article/(9[6-9]|200[01])([01][0-9])([0-3][0-9])/[A-Za-z0-9_-]+[.]htm")
_HREF = re.compile(r"(?:(?:https?://pc[.]watch[.]impress[.]co[.]jp)?/docs/article/|[.][.]/)?[a-zA-Z0-9_/-]+[.]htm")
_STAMP = re.compile(r"■\s*([0-9]{1,2})月([0-9]{1,2})日(?:\s*[（(]([月火水木金土日])[)）])?")
_RESOURCE = re.compile("サイト|ホームページ|リンク集|インターネット|検索|ウェブ|Website|URL|WWW|Webサービス", re.I)


def supports(url):
    return url == ROOT or bool(_MONTH.fullmatch(url))


def _decode(body):
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return body.decode("cp932", errors="replace")


def _months(page):
    if page.title() != "back no." or not any("PC WATCHバックナンバー一覧" in page.text(i)
                                             for i in page.find("h3")):
        return []
    label, result = None, {}
    for element in page.tags:
        if element.tag == "h3":
            m = re.fullmatch("'?([0-9]{2,4})年", page.text(element))
            label = m and m[1]
        if not label or element.tag != "a":
            continue
        href = _href(page, element)
        if not _HREF.fullmatch(href) or not re.fullmatch(r"[0-9]{4,6}[.]htm", href):
            continue
        url = urljoin(ROOT, href)
        period = _MONTH.fullmatch(url)
        if period and period[1] == label and page.text(element) == f"{int(period[2])}月":
            result[url] = None
    return list(result)


def parse(url, body):
    """No derived paths. Cross-check calendar, visible date and literal URL."""
    if not supports(url):
        return [], []
    page = _Index(_decode(body).encode())
    if page.ambiguous:
        return [], []
    if url == ROOT:
        return [], _months(page)
    token, mm = _MONTH.fullmatch(url).groups()
    year = int(token) + (1900 if len(token) == 2 else 0)
    if page.title() != "back no."+token+mm or not any(
            page.text(h).removeprefix("'") == f"{token}年{int(mm)}月のニュース一覧" for h in page.find("h3")):
        return [], []
    rows, offset, active = {}, 0, None
    sha = hashlib.sha256(body).hexdigest()
    for tag in page.find("a"):
        for stamp in _STAMP.finditer("".join(page.parts[offset:tag.text_start])):
            active = None
            try:
                day = date(year, int(stamp[1]), int(stamp[2]))
            except ValueError:
                continue
            if day.month == int(mm) and (not stamp[3] or "月火水木金土日"[day.weekday()] == stamp[3]):
                active = day
        offset = tag.text_end
        href, title = _href(page, tag), page.text(tag)
        if not active or not title or not _HREF.fullmatch(href):
            continue
        target = urljoin(url, href)
        path = _STORY.fullmatch(target)
        if path and (path[1], path[2], int(path[3])) == (token, mm, active.day):
            rows.setdefault(target, dict(url=target, year=year, published=active.isoformat(), title=title,
                                         href=href, index=url, index_sha256=sha, position=list(tag.pos),
                                         rank=3 if _RESOURCE.search(title) else 2))
    return sorted(rows.values(), key=lambda item: -item["rank"]), []
