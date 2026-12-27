"""Observed INTERNET Watch back issues. Dates identify the carrier only."""
from __future__ import annotations

from datetime import date
import hashlib
import re
from urllib.parse import urljoin, urlsplit, urlunsplit

from .common import require
from .issue_catalogs import IssueContents
from .publisher_directories import _Page, _norm

_BASE = "https://internet.watch.impress.co.jp/www/"
_REVIEWS = _BASE+"wtoday/backno/"
_NEWS = _BASE+"backno/"
CATALOGS = {"watchreviews": _REVIEWS, "watchnews": _NEWS+"index.htm", "watchcolumn": _NEWS+"column.htm"}
SPECIAL = _NEWS+"special.htm"
_PICK = "ウォッチャーのイチオシサイト紹介！"
# Allowlist only. The caller follows only keys found in the matching catalog.
_REVIEW_PAGES = {f"watchreview{year}": _REVIEWS+f"{str(year)[2:]}{6 if year == 1998 else 1:02d}_12.htm"
                 for year in range(1998, 2002)}
_NEWS_PAGES = {f"watchnews{year}{month:02d}": _NEWS+f"{year if year >= 1999 else year-1900}{month:02d}.htm"
               for year in range(1997, 2002) for month in range(1, 13)}
PAGES = {**_REVIEW_PAGES, **_NEWS_PAGES, "watchpick": _NEWS+"ichioshi.htm"}
_BY_URL = {url: key for key, url in PAGES.items()}
_DAILY = re.compile(re.escape(_REVIEWS) + r"(98|1999/|200[01]/)([0-9]{2})([0-9]{2})/index\.htm")
_DIGEST = re.compile(re.escape(_BASE) + r"digest/backno/(0[01])([0-9]{2})/([0-9]{2})\.htm")
_ARTICLE = re.compile(re.escape(_BASE) + r"article/(9[6-9]|199[6-9]/|200[01]/)([0-9]{2})([0-9]{2})/"
                      r"[a-zA-Z0-9_-]+\.html?")
_EARLY = re.compile(re.escape(_BASE) + r"search/article/(9[67])([0-9]{2})/([0-9]{2})[0-9]{2}\.htm")
_MONTH = re.compile(r"([0-9]{1,2})月")
_DAY = re.compile(r"■([0-9]{1,2})月([0-9]{1,2})日")
_GUIDE = re.compile(r"リンク集|サイト(?:一覧|集|ガイド|特集|紹介|ランキング|大賞)|"
                    r"ホームページ(?:集|ガイド|大賞|コンテスト)|おすすめサイト|お勧めサイト|"
                    r"厳選.*サイト|サイト徹底|サイト.*使いこなし術")
_SITE = re.compile(r"(?<!エキ)サイト(?!マップ|構築|向け|狩り)|ホームページ|トップページ|"
                   r"Webページ|WWWページ|オンライン(?:ショップ|書店|モール)|ショッピングモール|"
                   r"検索(?:サービス|エンジン)|リンクサービス|データベース|電子モール|ポータル|"
                   r"ディレクトリサービス|Open Directory|ソフトアーカイブ", re.I)
_LAUNCH = re.compile(r"公開|開設|オープン|誕生|登場|開始|開店|開業|立ち上げ|開局|スタート|リニューアル|提供|再出発")


def issue(url, *, include_digest=True):
    """Recognize a carrier date. Only the monthly indexes witness daily digests."""
    m = _DAILY.fullmatch(url) or _ARTICLE.fullmatch(url) or _EARLY.fullmatch(url)
    if not m and include_digest:
        m = _DIGEST.fullmatch(url)
    if not m:
        return None
    if m.re is _DIGEST:
        year = 2000 + int(m[1])
    else:
        year = int(m[1][:-1]) if m[1].endswith("/") else 1900+int(m[1])
    try:
        day = date(year, int(m[2]), int(m[3]))
    except ValueError:
        return None
    if m.re is _DAILY and day < date(1998, 6, 1):
        return None
    return day


def daily_issue(url):
    """Restrict editorial review processing to the Site of the Day pages."""
    return issue(url) if url.startswith(_REVIEWS) else None


def digest_issue(url):
    """Separate general bulletins from curated site lists in yield feedback."""
    return issue(url) if _DIGEST.fullmatch(url) else None


def family(key):
    require(key in CATALOGS or key in PAGES, "unknown INTERNET Watch page")
    return "watchday" if key in _REVIEW_PAGES or key == "watchreviews" else "impress"


def _resolve(base, href):
    if not href or re.search(r"[\x00-\x20\\#?]", href):
        return None
    try:
        target = urlsplit(urljoin(base, href))
    except ValueError:
        return None
    if target.netloc != urlsplit(base).netloc or target.scheme not in ("http", "https"):
        return None
    return urlunsplit(target._replace(scheme="https"))


def children(key, text):
    """Only links agreeing with the publisher's displayed volume can advance."""
    require(key in CATALOGS, "unknown Watch catalog")
    root = CATALOGS[key]
    page = _Page(text.encode())
    if key == "watchcolumn":
        require(page.title() == "連載INDEX", "wrong Watch columns")
        return {"watchpick" for a in page.find("a") if page.text(a) == _PICK
                and _resolve(root, a.attrs.get("href")) == PAGES["watchpick"]}
    reviews = key == "watchreviews"
    expected = "今日の注目サイト バックナンバー" if reviews else "WWW版の過去の記事"
    require(page.title() == expected, "wrong INTERNET Watch catalog")
    found = set()
    for a in page.find("a"):
        issue_key = _BY_URL.get(_resolve(root, a.attrs.get("href")))
        if issue_key not in (_REVIEW_PAGES if reviews else _NEWS_PAGES):
            continue
        if reviews:
            first_month = 6 if issue_key == "watchreview1998" else 1
            label = f"'{issue_key[-2:]} {first_month}月～12月のバックナンバー"
        else:
            label = f"{issue_key[-6:-2]}年{int(issue_key[-2:])}月の記事"
        if page.text(a) == label:
            found.add(issue_key)
    return found


def _rank(title):
    """Prefer curated collections. A service or product launch alone is insufficient."""
    if _GUIDE.search(title):
        return 3
    if re.search(r"調査結果|買収|シェアを|利用者数|サービス終了|構築ソフト|に対する攻撃", title):
        return 0
    if re.search(r"(?:専門|公式|情報|検索|ショッピング|リンク|ファン|ガイド|案内|コレクション)ページ|"
                 r"のページ$|ページを開設|(?:公式|オフィシャル)サイト|(?<!エキ)サイト(?:$|「[^」]+」)", title):
        return 2
    if _SITE.search(title) and (_LAUNCH.search(title) or re.search(r"(?:モール|データベース)「[^」]+」", title)):
        return 2
    if re.search(r"(?:WWW|インターネット上|Web上|ウェブ上).*(?:配信|提供|公開)", title, re.I):
        return 2
    return 0


def candidates(key, body):
    """Check the issue path against the month/day heading in the signed index."""
    require(key in PAGES, "unknown Watch index")
    base = PAGES[key]
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp932")
    page = IssueContents(text.encode())
    digest = hashlib.sha256(body).hexdigest()
    if key == "watchpick":
        return _picks(page, base, digest)
    reviews = key in _REVIEW_PAGES
    year = int(key[-4:]) if reviews else int(key[-6:-2])
    if reviews:
        require(page.title() == "ウォッチャーが選ぶ今日のサイト", "wrong Watch day archive")
    else:
        month = int(key[-2:])
        titles = {f"{year}年{month}月の記事", f"'{year%100:02d}年{month}月の記事"}
        require(page.title() in titles, "wrong Watch monthly issue")
    section = None
    has_base = bool(page.find("base"))
    found = {}
    for a in page.tags:
        if reviews and a.tag == "b":
            heading = page.text(a)
            if heading.endswith("月"):
                m = _MONTH.fullmatch(heading)
                section = int(m[1]) if m else None
        elif not reviews and a.tag in ("strong", "h3"):
            heading = page.text(a)
            if heading.startswith("■"):
                m = _DAY.fullmatch(heading)
                section = (int(m[1]), int(m[2])) if m else None
        if a.tag != "a":
            continue
        href = a.attrs.get("href")
        url = _resolve(base, href)
        if not url or url in found:
            continue
        day = issue(url)
        title = page.text(a)
        if not day or day.year != year or not title:
            continue
        if reviews:
            if (not _DAILY.fullmatch(url) or section != day.month
                    or title not in (f"{day.day}日", f"{day.day:02d}日")):
                continue
            # The archive links the day number. The editorial title follows it
            # on the same line, outside the anchor.
            line = _norm("".join(page.lines[a.line]))
            suffix = line.removeprefix(title).strip()
            if not suffix or suffix == line:
                continue
            title, rank = suffix, 3
        elif day.month != month or section != (month, day.day):
            continue
        elif _DIGEST.fullmatch(url):
            # Some adjacent editions repeat yesterday's href. Bind the
            # displayed edition independently of the enclosing day heading.
            label = f"ダイジェストニュース {month}月{day.day}日"
            if (has_base or a.start not in page.closed or page.find("a", a)
                    or href != "../" + url.removeprefix(_BASE)
                    or title not in (label+"版", label+"最終版")):
                continue
            rank = 1  # General bulletin, never a Site of the Day review.
        else:
            if not _ARTICLE.fullmatch(url):
                continue
            rank = _rank(title)
            if not rank:
                continue
        found[url] = dict(url=url, year=year, rank=rank, index=base, index_sha256=digest,
                          href=href, position=list(a.pos), title=title)
    return sorted(found.values(), key=lambda item: -item["rank"])


def _picks(page, base, digest):
    require(page.title() == _PICK+" -- バックナンバー", "wrong Watch picks")
    found = {}
    for a in page.find("a"):
        href = a.attrs.get("href")
        url = _resolve(base, href)
        if not url or url in found or not page.text(a) or a.end >= len(page.tags):
            continue
        day = issue(url)
        if (not day or not (_EARLY.fullmatch(url) or
                _ARTICLE.fullmatch(url) and url.endswith("/ichioshi.htm"))):
            continue
        stamp = page.tags[a.end]
        if (stamp.tag != "font" or stamp.line != a.line or
                page.text(stamp) != f"（{day.year % 100}/{day.month}/{day.day}）"):
            continue
        found[url] = dict(url=url, year=day.year, rank=3, index=base, index_sha256=digest,
                          href=href, position=list(a.pos), title=page.text(a))
    return list(found.values())
