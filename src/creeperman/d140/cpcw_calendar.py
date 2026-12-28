"""China Popular Computer Weekly, observed editions and site-related articles.

Early bound volumes use subject sections where later volumes use weekly
issues. Keep the observed URL spelling and the printed date granularity.
"""
from datetime import date
import re
from urllib.parse import quote, urljoin, urlsplit

HOST = "software-archive.tifan.la"
BASE = "/"+quote("电脑报")+"/"
PATH = BASE + r"(?:(199[6-9]|200[01])/(?:([0-9]{1,2})/)?)?index[.]html"
_SUBJECT = {("1996", "01"): "新闻与言论", ("1996", "03"): "网络与通讯",
            ("1997", "14"): "综合报道", ("1997", "18"): "网络与通信"}
_SITE = re.compile(r"网[址页站吧]|站点|主页|上网|万维网|互联网|因特网|英特网|国际联网|"
                   r"网上|网[络路]资源|网络世界|网海|网络导航|网络报刊|"
                   r"网[络路].{0,6}(?:推荐|精选|排行|评选)|编辑选择奖.{0,4}网络|"
                   r"搜[索寻]引擎|链接|超链|域名|门户|在线|网[友民]|"
                   r"雅虎|新浪|网易|搜狐|中文网|CNNIC|Internet|WWW|\.com\b|Web\b", re.I)


def _text(node):
    return node.get_text(" ", strip=True) if node else ""


def _label(year, number):
    n = int(number)
    if not n:
        return None
    if year < "1998":
        return _SUBJECT.get((year, number))
    if year != "1999":
        return f"第{n}期" if number == f"{n:02}" else None
    if number != str(n) or n > 51:
        return None
    # The 1999 catalog actually prints 廿一, 卅一 and 四一.
    tens, ones = divmod(n, 10)
    digits = "一二三四五六七八九"
    if ones:
        numeral = ("", "十", "廿", "卅", "四", "五")[tens] + digits[ones-1]
    else:
        numeral = (digits[tens-1] if tens > 1 else "") + "十"
    return "1999年 第"+numeral+"期"


def _edition(page, year, number):
    label = _label(year, number)
    if not label or _text(page.title) != label+" — 电脑报":
        return None
    headers = page.select("h2.issue-title")
    addresses = page.select("input[readonly][value]")
    address = (f"http://cpcw/{year}/{number}/index.htm" if year <= "1998"
               else f"D:\\CPCW\\{year}\\{number}\\index.htm")
    if len(headers) != 1 or len(addresses) != 1 or addresses[0]["value"] != address:
        return None
    stamp = _text(headers[0].select_one("span.issue-date"))
    if not stamp:
        return year if _text(headers[0]) == label else None
    parts = re.fullmatch(year+r"年([0-9]{1,2})月([0-9]{1,2})日", stamp)
    if not parts or _text(headers[0]) != label+" "+stamp:
        return None
    try:
        return date(int(year), int(parts[1]), int(parts[2])).isoformat()
    except ValueError:
        return None


def parse(name, page, url):
    if name != "cpcw" or urlsplit(url).netloc != HOST:
        return
    path = re.fullmatch(PATH, urlsplit(url).path)
    if not path:
        return
    year, number = path.groups()
    if number:
        published = _edition(page, year, number)
        if published:
            for link in page.select("ul.article-list > li > a[href]"):
                headline = _text(link)
                if re.fullmatch(r"[0-9]+[.]html", link["href"]) and _SITE.search(headline):
                    yield urljoin(url, link["href"]), published, headline
        return

    label = (year+"年"+("合订本" if year == "1999" else "")) if year else "合订本 1992–2012"
    expected = "电脑报"+(" " if year else "")+label+" — CPCW Archive"
    if _text(page.title) != expected or _text(page.select_one("h1")) != "《电脑报》"+label:
        return
    for link in page.select(".outlook-list > a.outlook-item[href]"):
        href = link["href"]
        heading = _text(link.select_one(".outlook-item-title"))
        if year:
            issue = re.fullmatch(r"([0-9]{1,2})/index[.]html", href)
            if not issue:
                continue
            expected = _label(year, issue[1])
        else:
            volume = re.fullmatch(r"(199[6-9]|200[01])/index[.]html", href)
            if not volume:
                continue
            expected = volume[1]+"年合订本"
        if heading == expected:
            yield urljoin(url, href), None, heading
