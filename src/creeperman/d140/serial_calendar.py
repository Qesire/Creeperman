"""Printed periodical calendars. Issue dates apply only to the fetched carrier."""
from datetime import date
from hashlib import sha256
from itertools import zip_longest
import re
from urllib.parse import urljoin, urlsplit

from .directory_growth import public
from .index_leads import _Index
from .issue_growth import classify
from .publisher_directories import _MONTHS
from .web_columns import _href

_NRAO = "https://www.nrao.edu/news/newsletters/archive.shtml"
_GRAM = "https://www.schneier.com/crypto-gram/"
_RISKS = "https://catless.ncl.ac.uk/risks/"
_APOD = "https://sprite.phys.ncku.edu.tw/astrolab/mirrors/apod/archivepixFull.html"
_IRT = "https://www.irt.org/articles/"
_MUNDI = "https://mappa.mundi.net/map/ss_index_issue.html"
_SF = "https://plotkin.com/sfgatearticle-archives/"
_CMC = "https://johndecember.com/cmc/mag/archive/date.html"
_UW = "https://bulletin.uwaterloo.ca/"
_ASCII = "https://ascii.jp/archive/top/"
_MAC = "https://lowendmac.com/article-index-"
_BUMP = "https://bump.net/archives/"
_EVOLT = "https://evolt.org/archive.html"
_LINUXFOCUS = "https://new.linuxfocus.org/Deutsch/map.html"
_EINFO = "https://e-info.org.tw/"
_EINFO_TITLES = {_EINFO+"2000/index.htm": "環境資訊中心電子報目錄 - 2000年",
                 _EINFO+"2001/index.htm": "西元2001年 民國90年"}
_TW_MONTHS = "一 二 三 四 五 六 七 八 九 十 十一 十二".split()
_ARTS = "https://www.artsjournal.com/"
_ARTS_CALENDARS = {
    _ARTS + "visualarts/visualarts1299.shtml": "ArtsJournal Visual Arts: Daily Arts News",
    _ARTS + "publishing/publishing1299.shtml": "ArtsJournal Publishing: Daily Arts News",
    _ARTS + "music/music1299.shtml": "HOME",
}
_CURRENTS = "https://www1.ucsc.edu/"
_TERMS = {_CURRENTS + base + "currents/archives/" + term + ".html": term
          for base, terms in [("oncampus/", ("97-98", "98-99")), ("", ("99-00", "00-01", "01-02"))]
          for term in terms}
# Scope of the observed historical calendar, not a queue of requests.
# Only a configured seed or a visible and dated link may schedule a month.
_ASCII_MONTHS = tuple(y*100 + m for y in range(1997, 2002) for m in range(1, 13) if (y, m) >= (1997, 11))
_TITLES = {_APOD: "Astronomy Picture of the Day Archive", _IRT: "All Articles",
           _SF: "SF Gate Archives - WHAT I REALLY WANT TO SAY", _MUNDI: "Mappa.Mundi Magazine - Site Map",
           _CMC: "CMC Magazine Archive by Date", _NRAO: "NRAO Newsletter: Archive",
           _EVOLT: "article archive | evolt.org", **_ARTS_CALENDARS, **_EINFO_TITLES,
           _LINUXFOCUS: "LinuxFocus -- Map of the German directory",
           **{url: "UCSC - Currents Online archives" for url in _TERMS},
           **{f"{_UW}{y}/{y}.html": "Daily Bulletin, University of Waterloo" for y in range(1996, 2002)},
           **{f"{_BUMP}{y}/": f"{y} · Bump Dot Net For the People" for y in range(1997, 2002)},
           **{f"{_MAC}{y}/": f"Article Index – {y} - Low End MacLow End Mac" for y in range(1996, 2002)},
           **{f"{_ASCII}{m}/": "ASCII.jp － 記事アーカイブ" for m in _ASCII_MONTHS}}
ROOTS = frozenset([*_TITLES, *(_GRAM + str(y) + "/" for y in range(1998, 2002)),
                   *(_RISKS + str(v) + "/index" for v in range(17, 22))])
_PATH = re.compile(r"(?:https?://[a-zA-Z0-9.-]+/)?[a-zA-Z0-9_./-]+")
_DAY = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
_SHORT_MONTH = {name[:3].lower(): i for i, name in enumerate(_MONTHS, 1)}
_MONTH_NO = {label: i for i, name in enumerate(_MONTHS, 1) for label in (name, name[:3]+".")}
_MONTH_NO["Sept."] = 9
_RESOURCES = re.compile(r"\b(?:web ?sites?|search engines?|online resources?|web tools?|"
                        r"bookmarks?|urls?|web portals?|web reviews?)\b|"
                        r"ウェブサイト|ホームページ|検索エンジン|ポータルサイト|リンク集|サイト集", re.I)
_ISSUE = re.compile(r"Volume ([0-9]{2}) Issue ([0-9]{2}) \(([A-Za-z]+), ([0-9]{1,2}) ([A-Za-z]+) (199[6-9]|200[01])\)")


def _risks(page, volume, link, path):
    # The calendar prints 01 but the linked document can be /1/.
    # Preserve the exact href. The number never constructs a request.
    issue = _ISSUE.fullmatch(page.text(link))
    target = re.fullmatch(r"/[Rr]isks/([0-9]{2})/([0-9]{1,2})/?", path)
    if not (issue and target and volume == issue[1] == target[1] and int(issue[2]) == int(target[2]) > 0):
        return
    try:
        day = date(int(issue[6]), _MONTHS.index(issue[5])+1, int(issue[4]))
    except ValueError:
        return
    if issue[3] == _DAY[day.weekday()]:
        return day.year, day.isoformat()


def _gram(page, root, link, path):
    match = re.fullmatch(r"/crypto-gram/archives/(199[89]|200[01])/([0-9]{2})([0-9]{2})[.]html", path)
    if not match or root != _GRAM+match[1]+"/":
        return
    try:
        when = date(*map(int, match.groups()))
    except ValueError:
        return
    if page.text(link) == f"{_MONTHS[when.month-1]} {when.day}, {when.year}":
        return when.year, when.isoformat()


def _nrao(page, section, link, path):
    match = re.fullmatch(r"/news/newsletters/nraonews([6-8][0-9])[.]html", path)
    if not match or not 66 <= int(match[1]) <= 81:
        return
    # Issue 66 in January 1996 starts the period. Keep the printed month,
    # its heading and the observed quarterly number in agreement.
    offset, quarter = divmod(int(match[1])-66, 4)
    year, month = 1996+offset, 1+3*quarter
    if section != str(year):
        return
    label = page.text(link)
    prefix = "Issue " + match[1]
    row = _row(page, link)
    stamp = f"{_MONTHS[month-1]} {year}"
    if (label == prefix and row in (prefix+" - "+stamp, prefix+" - 1 "+stamp)
            or label == "HTML File" and row == prefix+" - 1 "+stamp+": HTML File - PDF File"):
        return year, f"{year}-{month:02d}"


def _row(page, tag):
    return " ".join("".join(page.lines[tag.line]).split())


def _apod(page, link, path):
    # Only daily HTML, never the illustrations, CDN or a second mirror.
    target = re.fullmatch(r"/astrolab/mirrors/apod/ap(9[6-9]|0[01])([0-9]{2})([0-9]{2})[.]html", path)
    if not target:
        return
    yy, mm, dd = map(int, target.groups())
    day = date((1900 if yy > 1 else 2000)+yy, mm, dd)
    month = _MONTHS[mm-1]
    label = page.text(link)
    stamps = (f"{month} {dd:02d} {day.year}", f"{day.year} {month} {dd:02d}")
    if label and _row(page, link) in (s+": "+label for s in stamps):
        return day.year, day.isoformat()


def _irt(page, link, path):
    target = re.fullmatch(r"/articles/js([0-9]{3})/", path)
    if not target:
        return
    stamp = re.fullmatch(r"([0-9]{1,3})[.] ([A-Za-z]+) ([0-9]{1,2})(st|nd|rd|th) ([A-Za-z]+) "
                         r"(199[6-9]|200[01]) - (.+)", _row(page, link))
    if not stamp or int(stamp[1]) != int(target[1]) or stamp[7] != page.text(link):
        return
    day = date(int(stamp[6]), _MONTHS.index(stamp[5])+1, int(stamp[3]))
    suffix = "th" if 11 <= day.day <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(day.day % 10, "th")
    if _DAY[day.weekday()] == stamp[2] and stamp[4] == suffix:
        return day.year, day.isoformat()


def _cmc(page, link, path):
    target = re.fullmatch(r"/cmc/mag/(199[6-8])/([a-z]{3})/[a-zA-Z0-9_-]+[.]html", path)
    if not target or not page.text(link) or not _row(page, link).startswith(target[1]+"-"+target[2]+":"):
        return
    month = _SHORT_MONTH.get(target[2])
    if not month:
        return
    return int(target[1]), f"{target[1]}-{month:02d}"


def _linuxfocus(page, link, path):
    target = re.fullmatch(r"/Deutsch/([A-Z][a-z]+)(199[7-9]|200[01])/article[0-9]+[.]s?html", path)
    if not target or target[1] not in _MONTHS:
        return
    label = target[1]+target[2]
    if page.text(link) and _row(page, link) == label+" "+page.text(link):
        return int(target[2]), f"{target[2]}-{_MONTHS.index(target[1])+1:02d}"


def _waterloo(page, root, link, path):
    target = re.fullmatch(r"/(199[6-9]|200[01])/([a-z]{3})/([0-9]{2})([a-z]{2})[.]html", path)
    if not target or root != f"{_UW}{target[1]}/{target[1]}.html":
        return
    month = _SHORT_MONTH.get(target[2], 0)
    day = date(int(target[1]), month, int(target[3]))
    weekday = _DAY[day.weekday()]
    if (target[4] == weekday[:2].lower()
            and page.text(link) == f"{weekday}, {_MONTHS[month-1]} {day.day}, {day.year}"):
        return day.year, day.isoformat()


def _currents(page, root, link, path):
    # The academic year spans two calendar years. Check the start day,
    # not the last day printed in the weekly range.
    stamp = re.fullmatch(r"([A-Za-z]+[.]?) ([0-9]{1,2})(?:, (199[7-9]|200[01]))?-"
                         r"(?:([A-Za-z]+[.]?) ?)?([0-9]{1,2}), (199[7-9]|200[01])", page.text(link))
    if not stamp:
        return
    year = stamp[3] or stamp[6]
    start = date(int(year), _MONTH_NO.get(stamp[1], 0), int(stamp[2]))
    stop = date(int(stamp[6]), _MONTH_NO.get(stamp[4] or stamp[1], 0), int(stamp[5]))
    term = _TERMS[root]
    base = urlsplit(root).path.split("/archives/")[0]
    if (start < stop and term.split("-")[0 if start.month >= 7 else 1] == year[-2:]
            and path == f"{base}/{term}/{start:%m-%d}/index.html"):
        return start.year, start.isoformat()


def _one(page, tag, parent, token=None):
    matches = [t for t in page.find(tag, parent) if not token or t.has(token)]
    return matches[0] if len(matches) == 1 else None


def _ascii_heading(page, root):
    section = _one(page, "div", None, "archives")
    heading = section and _one(page, "h3", section)
    month = root.split("/")[-2]
    if not heading or page.text(heading) != f"ASCII.jp記事アーカイブ ― {month[:4]}年{month[4:]}月":
        return None, None
    return section, heading


def _ascii(page, root):
    """One date heading covers only the immediately adjacent article list."""
    section, heading = _ascii_heading(page, root)
    if not section:
        return {}
    month = root.split("/")[-2]
    result = {}
    for stamp in page.find("h4", section):
        if stamp.start < heading.end or stamp.end >= section.end:
            continue
        group = page.tags[stamp.end]
        if group.tag != "ul" or group.end > section.end:
            continue
        match = re.fullmatch(r"([0-9]{4})/([0-9]{2})/([0-9]{2})", page.text(stamp))
        if not match or match[1]+match[2] != month:
            continue
        try:
            day = date(*map(int, match.groups()))
        except ValueError:
            continue
        for item in page.find("li", group):
            channel = _one(page, "p", item)
            link = _one(page, "a", item)
            if (link and channel and channel.end <= link.start and page.text(link)
                    and re.fullmatch(r"batch_[a-zA-Z0-9_]+", channel.attrs.get("class") or "")):
                result[link.start] = day.year, day.isoformat()
    return result


def _bump(page, root):
    """Some calendar labels and permalinks straddle local midnight. Skip disagreements."""
    result = {}
    for item in page.find("li"):
        if not item.has("arc-list__item"):
            continue
        entry = _one(page, "time", item, "arc-list__date")
        link = _one(page, "a", item)
        if not entry or not link or not link.has("arc-list__link") or not page.text(link):
            continue
        try:
            day = date.fromisoformat(entry.attrs.get("datetime") or "")
        except ValueError:
            continue
        if (root == f"{_BUMP}{day.year}/" and page.text(entry) == f"{_MONTHS[day.month-1][:3]} {day.day}"
                and entry.attrs["datetime"] == day.isoformat()):
            result[link.start] = day.year, day.isoformat()
    return result


def _lowendmac(page, root):
    result = {}
    for article in page.find("article"):
        header = _one(page, "header", article, "entry-header")
        if not header:
            continue
        heading = _one(page, "h2", header, "entry-title")
        byline = _one(page, "div", header, "entry-meta")
        link = heading and _one(page, "a", heading)
        if not (link and byline and link.attrs.get("rel") == "bookmark" and page.text(link)):
            continue
        stamps = re.findall(r"– ([0-9]{4})[.]([0-9]{2})[.]([0-9]{2}) –", page.text(byline))
        if len(stamps) != 1 or root != f"{_MAC}{stamps[0][0]}/":
            continue
        try:
            day = date(*map(int, stamps[0]))
        except ValueError:
            continue
        result[link.start] = day.year, day.isoformat()
    return result


def _evolt(page):
    result = {}
    for node in page.find("div"):
        if not node.has("node"):
            continue
        info = _one(page, "div", node, "postinfo")
        heading = _one(page, "h2", node)
        summary = _one(page, "div", node, "node-summary")
        link = heading and _one(page, "a", heading)
        if not info or not summary or not link or not info.end <= heading.start < summary.start:
            continue
        stamp = re.fullmatch(r"([0-9]{2}) ([A-Za-z]+) (1999|200[01]), in .+", page.text(info))
        if not stamp or not page.text(link) or page.text(link) != link.attrs.get("title"):
            continue
        more = [a for a in page.find("a", summary) if page.text(a) == "Read more »"]
        if len(more) != 1 or _href(page, more[0]) != _href(page, link):
            continue
        try:
            day = date(int(stamp[3]), _MONTHS.index(stamp[2])+1, int(stamp[1]))
        except ValueError:
            continue
        result[link.start] = day.year, day.isoformat()
    return result


class _EInfoIndex(_Index):
    def literal(self, href):
        # A named anchor contains the visible Chinese month. It has no href,
        # is not itself a link and cannot introduce a request.
        if href is None and re.fullmatch(r"""<a\s+name=(["']?)(?:[1-9]|1[0-2])\1\s*>""",
                                         self.get_starttag_text(), re.I):
            return True
        return super().literal(href)


def _einfo(page, root):
    """The daily issue and its full-text version share one dated calendar cell."""
    months = {name+"月": i for i, name in enumerate(_TW_MONTHS, 1)}
    if root.endswith("2001/index.htm"):
        months = {name+"份("+_MONTHS[i-1]+")": i for name, i in months.items()}
    markers = {a.line: a.attrs["name"] for a in page.find("a") if "name" in a.attrs and "href" not in a.attrs}
    calendar, month = {}, None
    for n, parts in enumerate(page.lines):
        label = "".join("".join(parts).split())
        if label in months or n in markers:
            month = months.get(label)
            if n in markers and markers[n] != str(month):
                month = None
        calendar[n] = month
    cells = {a.start: t.start for t in page.find("td") if not page.find("td", t) for a in page.find("a", t)}
    issues = {}
    for tag, _, target, _ in _links(page, root):
        if tag.start not in cells:
            continue
        item = re.fullmatch(r"/(200[01])/([0-9]{2})/\2([0-9]{2})/(0[01])\2\3(A?)[.](?:html?|HTML?)", target.path)
        if item:
            if item[1][-2:] != item[4]:
                continue
            full = bool(item[5])
        else:
            item = re.fullmatch(r"/(2000)/([0-9]{2})/2000-\2-([0-9]{2})[.]html", target.path)
            full = False
        if not item or root != f"{_EINFO}{item[1]}/index.htm" or calendar[tag.line] != int(item[2]):
            continue
        try:
            day = date(int(item[1]), int(item[2]), int(item[3]))
        except ValueError:
            continue
        if page.text(tag) != ("全" if full else item[3]):
            continue
        pair = issues.setdefault((day, cells[tag.start]), [[], []])
        pair[full].append(tag.start)
    result = {}
    for (day, _), (summary, full) in issues.items():
        if len(summary) == 1 and len(full) <= 1:
            result[(full or summary)[0]] = day.year, day.isoformat()
    return result


class _ArtsIndex(_Index):
    """The archive is a legacy table cell styled 'nav'. Keep hidden and inactive elements excluded."""
    def handle_starttag(self, tag, attrs):
        if tag == "td" and ("width", "140") in attrs and ("class", "nav") in attrs:
            attrs = [(k, "calendar" if k == "class" and v == "nav" else v) for k, v in attrs]
        # FrontPage inlined the calendar as a complete second HTML document.
        # Its nested head is not a page title or a source of displayed dates.
        if tag == "head" and any(k == "td" and t and t.has("calendar") for k, t in self.stack):
            attrs = [*attrs, ("hidden", "")]
        super().handle_starttag(tag, attrs)


def _arts(page, root):
    section = root.split("/")[-2]
    label = ("VISUAL ARTS" if section == "visualarts" else section.upper())+" ARCHIVES"
    headings = [t for t in page.find("td") if t.has("navheadermp") and page.text(t) == label]
    if len(headings) != 1:
        return {}
    tables = [t for t in page.find("table") if t.start < headings[0].start < t.end]
    cell = tables and _one(page, "td", tables[-1], "calendar")
    archive = cell and _one(page, "blockquote", cell)
    if not archive or archive.start < headings[0].end:
        return {}
    result, year = {}, None
    for tag in page.within(archive):
        if tag.tag == "span" and tag.has("smalltext"):
            year = page.text(tag)
        elif (tag.tag == "a" and tag.has("smalllink") and year in ("1999", "2000", "2001")
              and page.text(tag) in _MONTHS):
            month = _MONTHS.index(page.text(tag))+1
            if year != "1999" or month >= 9:
                result[tag.start] = int(year), f"{year}-{month:02d}"
    return result


def _editions(page, root):
    """Bind each printed issue date to exactly one title in the same table row or list item."""
    if root.startswith(_ASCII):
        return _ascii(page, root)
    if root.startswith(_BUMP):
        return _bump(page, root)
    if root.startswith(_MAC):
        return _lowendmac(page, root)
    if root == _EVOLT:
        return _evolt(page)
    if root in _EINFO_TITLES:
        return _einfo(page, root)
    if root in _ARTS_CALENDARS:
        return _arts(page, root)
    if root not in (_MUNDI, _SF):
        return {}
    result = {}
    for item in page.rows() if root == _MUNDI else page.find("li"):
        if root == _MUNDI:
            dates = [page.text(t) for t in page.find("td", item) if t.has("date")]
            links = [a for t in page.find("td", item) if t.has("text") for a in page.find("a", t)]
        else:
            dates = [page.text(t) for t in page.find("span", item) if t.has("entry_date")]
            links = [a for t in page.find("h4", item) if t.has("entry_title") for a in page.find("a", t)]
        if len(dates) != 1 or len(links) != 1 or not page.text(links[0]):
            continue
        try:
            if root == _MUNDI:
                match = re.fullmatch(r"([0-9]{2})/([0-9]{2})/(9[6-9]|0[01])", dates[0])
                if not match:
                    continue
                mm, dd, yy = map(int, match.groups())
                day = date((1900 if yy > 1 else 2000)+yy, mm, dd)
            else:
                match = re.fullmatch(r"([0-9]{2}) ([a-zA-Z]+), (199[6-9]|200[01])", dates[0])
                if not match:
                    continue
                day = date(int(match[3]), _MONTHS.index(match[2])+1, int(match[1]))
        except ValueError:
            continue
        result[links[0].start] = day.year, day.isoformat()
    return result


def _edition(page, root, link, path, dates, section):
    if root == _IRT:
        return _irt(page, link, path)
    if root == _APOD:
        return _apod(page, link, path)
    if root == _CMC:
        return _cmc(page, link, path)
    if root == _LINUXFOCUS:
        return _linuxfocus(page, link, path)
    if root == _MUNDI:
        if re.fullmatch(r"/(?:[a-zA-Z0-9_-]+/)+(?:[a-zA-Z0-9_-]+[.]html?)?", path):
            return dates.get(link.start)
    elif root == _SF:
        if re.fullmatch(r"/sfgate[0-9]{3}/", path):
            return dates.get(link.start)
    elif root == _NRAO:
        return _nrao(page, section, link, path)
    elif root.startswith(_RISKS):
        return _risks(page, root.split("/")[-2], link, path)
    elif root.startswith(_GRAM):
        return _gram(page, root, link, path)
    elif root.startswith(_UW):
        return _waterloo(page, root, link, path)
    elif root in _TERMS:
        return _currents(page, root, link, path)
    elif root in _EINFO_TITLES:
        return dates.get(link.start)
    elif root.startswith(_ASCII):
        if re.fullmatch(r"/elem/000/000/([0-9]{3})/\1[0-9]{3}/", path):
            return dates.get(link.start)
    elif root.startswith(_BUMP):
        stamp = dates.get(link.start)
        if (stamp and re.fullmatch(r"/[0-9]{4}/[0-9]{2}/[0-9]{2}/[a-z0-9-]+[.]html", path)
                and path[1:11].replace("/", "-") == stamp[1]):
            return stamp
    elif root.startswith(_MAC):
        stamp = dates.get(link.start)
        if stamp and re.fullmatch(rf"/{stamp[0]}/[a-z0-9-]+/", path):
            return stamp
    elif root == _EVOLT:
        if re.fullmatch(r"/(?:node/[1-9][0-9]*|[a-zA-Z0-9][a-zA-Z0-9_-]+)", path):
            return dates.get(link.start)
    elif root in _ARTS_CALENDARS:
        stamp = dates.get(link.start)
        section = root.split("/")[-2]
        if stamp and path == f"/{section}/{section}{stamp[1][-2:]}{stamp[1][2:4]}.shtml":
            return stamp


def _calendar_page(url, body, parser):
    if url not in ROOTS:
        return
    original = body
    if url in _EINFO_TITLES:
        # Legacy Taiwanese indexes use Big5. Keep the evidence digest bound
        # to the original bytes and never repair malformed encodings.
        try:
            body.decode("utf-8")
        except UnicodeDecodeError:
            try:
                body = original.decode("cp950").encode("utf-8")
            except UnicodeDecodeError:
                return
    page = parser(body)
    if body is not original:
        page.sha256 = sha256(original).hexdigest()
    if page.ambiguous or not page.title():
        return
    if url in _TITLES:
        if page.title() != _TITLES[url]:
            return
    elif url.startswith(_RISKS):
        volume = url.split("/")[-2]
        if page.title() != f"The RISKS Digest Volume {volume} Index":
            return
    elif f"Crypto-Gram: {url.split('/')[-2]} Archives" not in [page.text(t) for t in page.find("h2")]:
        return
    return page


def _links(page, url):
    section, end = None, 0
    origin = urlsplit(url).netloc
    for tag in page.tags:
        if tag.tag == "h2":
            section = page.text(tag)
        if tag.tag != "a":
            continue
        nested, end = tag.start < end, max(end, tag.end)
        href = _href(page, tag)
        if (nested or len(href) > 512 or not _PATH.fullmatch(href) or "//" in href.split("://")[-1]
                or "/./" in href):
            continue
        if ".." in href:
            allowed = (url in _TERMS and href.startswith("../"+_TERMS[url]+"/")
                       or url in _EINFO_TITLES and href.startswith(("../2000/", "../2001/")))
            if not allowed or ".." in href[3:]:
                continue
        target = urlsplit(urljoin(url, href))
        if target.netloc == origin:
            yield tag, href, target, section


def candidates(url, body):
    """Return only visible same-host HTML links with an attested publication date."""
    parser = _ArtsIndex if url in _ARTS_CALENDARS else _EInfoIndex if url in _EINFO_TITLES else _Index
    page = _calendar_page(url, body, parser)
    if page is None:
        return []
    dates = _editions(page, url)
    found, conflicts = {}, set()
    for tag, href, target, section in _links(page, url):
        try:
            edition = _edition(page, url, tag, target.path, dates, section)
        except ValueError:
            continue
        if edition:
            year, stamp = edition
            dest = target._replace(scheme="https").geturl()
            if dest == url or public(dest) != dest:
                continue
            title = page.text(tag)
            rank = 3 if classify("", title) or _RESOURCES.search(title) else 2
            row = dict(url=dest, year=year, published=stamp, rank=rank, title=title,
                       index=url, href=href, position=list(tag.pos), index_sha256=page.sha256)
            prior = found.setdefault(dest, row)
            if (prior["published"], prior["title"]) != (stamp, row["title"]):
                conflicts.add(dest)
    # Yield counts distinct (hostname, year) pairs. Let each year contribute
    # before revisiting a year in the same priority class, preserving the
    # publisher's order within each year and never dropping the longer runs.
    groups = {}
    for dest, row in found.items():
        if dest not in conflicts:
            groups.setdefault(row["rank"], {}).setdefault(row["year"], []).append(row)
    return [row for rank in sorted(groups, reverse=True)
            for batch in zip_longest(*groups[rank].values()) for row in batch if row is not None]


class _SiblingIndex(_Index):
    """Expose only the two known calendar controls, separately from article selection."""
    _TRACKING = "_gaq.push(['_trackEvent', 'asciijptop', 'click', 'TopCenterArchive', 1, true]);"

    def handle_starttag(self, tag, attrs):
        # The archive box has an analytics-only click listener. Static
        # anchors are still checked for literal hrefs and event handlers.
        if (tag == "div" and len(attrs) == 2 and ("class", "arcMonthIndex") in attrs
                and ("onclick", self._TRACKING) in attrs):
            attrs = [("class", "arcMonthIndex")]
        if tag == "nav":
            tag = "_years"
            if ("class", "arc-pager") not in attrs or ("aria-label", "Other years") not in attrs:
                attrs = [*attrs, ("hidden", "")]
            else:
                attrs = [(k, "calendar" if k == "class" else v) for k, v in attrs]
        if tag == "a":
            for direction in ("prev", "next"):
                if ("class", "arc-pager__link arc-pager__link--"+direction) in attrs:
                    attrs = [(k, direction if k == "class" else v) for k, v in attrs]
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("_years" if tag == "nav" else tag)


def _month_labels(page, root):
    if not _ascii_heading(page, root)[0]:
        return {}
    box = _one(page, "div", None, "arcMonthIndex")
    label = box and _one(page, "h5", box)
    if not label or page.text(label) != "過去記事アーカイブ":
        return {}
    spans = {}
    for year in page.find("div", box):
        if not year.has("yearBox") or year.start < label.end:
            continue
        heading = _one(page, "h6", year)
        months = _one(page, "ul", year)
        if not heading or not months or heading.end != months.start:
            continue
        stamp = re.fullmatch(r"(199[7-9]|200[01])年", page.text(heading))
        if not stamp:
            continue
        for item in page.find("li", months):
            link = _one(page, "a", item)
            mark = link and re.fullmatch(r"(0[1-9]|1[0-2])月", page.text(link))
            if mark and page.text(item) == page.text(link):
                spans[link.start] = stamp[1]+mark[1]
    return spans


def _year_labels(page, root):
    """Require a visible year at the publisher's own adjacent-year selector."""
    if root in _EINFO_TITLES:
        labels = {"89年(2000)": "2000", "90年(2001)": "2001"}
        return {a.start: labels[page.text(a)] for a in page.find("a") if page.text(a) in labels}
    if root.startswith(_MAC):
        containers = [p for p in page.find("p")
                      if any(page.text(t).strip("| ") == root[-5:-1] for t in page.find("strong", p))]
    elif root.startswith(_UW):
        if not any(page.text(t) == "Daily Bulletin "+root.split("/")[-2] for t in page.find("h1")):
            return {}
        containers = [t for t in page.find("h3") if page.text(t).startswith("Previous years:")]
    elif root.startswith(_BUMP):
        containers = page.find("_years")
    else:
        containers = [t for t in page.find("div") if t.has("timetravel")]
    # Bump repeats its previous/next selector at both ends of the list.
    if len(containers) != 1 and not root.startswith(_BUMP):
        return {}
    spans = {}
    for link in (a for container in containers for a in page.find("a", container)):
        label = page.text(link)
        if root.startswith((_BUMP, _GRAM)):
            year = int(root.split("/")[-2])
            if root.startswith(_GRAM):
                choices = [("earlier", f"← {year-1}", year-1), ("later", f"{year+1} →", year+1)]
            else:
                choices = [("prev", str(year-1), year-1), ("next", str(year+1), year+1)]
            for token, text, group in choices:
                if link.has(token) and text == label:
                    spans[link.start] = str(group)
        elif re.fullmatch(r"(199[6-9]|200[01])", label):
            spans[link.start] = label
    return spans


def siblings(url, body):
    """Return same-service calendar URLs observed on this page. Never fill calendar gaps."""
    bases = (_ASCII, _MAC, _BUMP, _GRAM, _UW, _EINFO)
    if url not in ROOTS or not url.startswith(bases):
        return []
    page = _calendar_page(url, body, _SiblingIndex)
    if page is None:
        return []
    base = next(b for b in bases if url.startswith(b))
    labels = _month_labels(page, url) if base == _ASCII else _year_labels(page, url)
    found = {}
    for tag, _, target, _ in _links(page, url):
        dest = target._replace(scheme="https").geturl()
        if dest == url or dest not in ROOTS or not dest.startswith(base):
            continue
        if labels.get(tag.start) == dest[len(base):].split("/")[0]:
            found[dest] = None
    return list(found)
