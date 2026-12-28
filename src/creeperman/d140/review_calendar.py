"""Discover period originals from explicitly listed website review columns.

Each row needs a visible issue date and an agreeing local issue path. These
are carrier dates, never year evidence for the websites under review.
"""
from datetime import date
import hashlib
import re
from urllib.parse import urljoin, urlsplit

from ..core import YEARS
from .index_leads import _Index
from .publisher_directories import _MONTHS
from .web_columns import _href

_SURF = "https://www.schnitzler-aachen.de/Surftipps/"
_OS2 = "https://www.scoug.com/rg/"
_WEEK = "https://www.schindler.org/psacot/archive.htm"
_FARK = "https://www.fark.com/archives/"
_FAISAL = "https://www.faisal.com/a/"
_NFN = {"https://www.netfamilynews.org/letterindex2.html": 1999,
        "https://www.netfamilynews.org/letterindex3.html": 2000,
        "https://www.netfamilynews.org/letterindex01.html": 2001}
_NEP = "https://latindex.com/nep/"
_KOTTKE = "https://kottke.org/everfresh"
_BOSTON = "https://boston.conman.org/archive/"
_CRONICA = "https://blogs.lavanguardia.com/cronica/"
_SOURCES = "https://sources.com/SSR/Docs/DeansDigital.htm"
_NRC_MEDIA = "https://retro.nrc.nl/W2/Lab/Mediarubrieken/internetarchief.html"
_NRC_DRAAD = "https://retro.nrc.nl/W2/Columns/Draad/archief.html"
_SEGA = "https://segamania.net/back/index.html"
_SPORT = "https://www.sportsci.org/jour/contentsissue.html"
_MODEM = "https://www.lgrossman.com/mjnk/"
_FSU = "https://micro.magnet.fsu.edu/reviews/"
_THM = {"https://www.txoriherri.com/news97.htm": 1997,
        "https://www.txoriherri.com/news98.htm": 1998,
        "https://www.txoriherri.com/news99.htm": 1999,
        "https://www.txoriherri.com/news2000.htm": 2000,
        "https://www.txoriherri.com/news2001.htm": 2001}
ROOTS = frozenset(
    [_WEEK, _FARK, _FAISAL, _NEP, _KOTTKE, _BOSTON, _CRONICA, _SOURCES, _NRC_MEDIA, _NRC_DRAAD, _SEGA, _SPORT,
     _MODEM, *_THM, *_NFN, _FSU + "reviews1999.html", _FSU + "index.html"]
    + [_SURF + file for file in ("Inhalt.htm", "Inhalt02.htm", "Inhalt03.htm")]
    + [_OS2 + "scougt" + key + ".html" for key in ("tW", "c9", "c7", "c8", "c3")]
)
_MONTH = {s.casefold(): i for i, month in enumerate(_MONTHS, 1) for s in (month, month[:3])}
_MONTH["sept"] = 9
_SPANISH = "Ene Feb Mar Abr May Jun Jul Ago Sep Oct Nov Dic".split()
_ES_MONTH = {s: i for i, s in enumerate(
    "enero febrero marzo abril mayo junio julio agosto septiembre octubre noviembre diciembre".split(), 1)}
_ES_MONTH["setiembre"] = 9
_NL_MONTH = {s: i for i, s in enumerate(
    "januari februari maart april mei juni juli augustus september oktober november december".split(), 1)}
_STAMP = re.compile(r"([A-Za-z]+)\.? ([0-9]{1,2}), ([0-9]{4})")
_DAY = re.compile(r"([0-9]{1,2})\.([0-9]{1,2})\.([0-9]{4})")
_US = re.compile(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})")
_TIP = re.compile(r"WWW-Tipp der Woche (?:([0-9]{1,2})/([0-9]{4})|\[([0-9]{1,2})/([0-9]{4})\])")
_COLS = {"Web Page of the Month", "BBS Files and Economy Corner", "Reviews", "Articles"}


class _Table(_Index):
    def handle_starttag(self, tag, attrs):
        # The Resource Guide follows HTML 4's optional end tags. The next
        # row ends only a sibling in this table, never an outer layout row.
        if tag == "tr":
            for name, _ in reversed(self.stack):
                if name == "table":
                    break
                if name == "tr":
                    self.handle_endtag("tr")
                    break
        super().handle_starttag(tag, attrs)


class _Cronica(_Index):
    """The printed calendar is the archive widget in the paper's sidebar."""
    def handle_starttag(self, tag, attrs):
        if tag == "aside":
            tag = "archive-sidebar"
            if [v for k, v in attrs if k == "class"] == ["blog-leaf-sidebar"]:
                attrs = [(k, v) for k, v in attrs if k != "class"]
            else:
                attrs = [*attrs, ("hidden", "")]
        if tag == "a" and any(name == "archive-sidebar" for name, _ in self.stack):
            if not any(item and item.has("widget_archive") for _, item in self.stack):
                attrs = [*attrs, ("hidden", "")]
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("archive-sidebar" if tag == "aside" else tag)


class _Sportscience(_Index):
    def handle_starttag(self, tag, attrs):
        # A frame target without href does not change the document URL.
        if tag == "base" and attrs == [("target", "main")]:
            return
        super().handle_starttag(tag, attrs)


def _resolve(base, href):
    if base == _NRC_MEDIA and href.startswith("../../Nieuws/"):
        href = href.replace("../../Nieuws/", "/W2/Nieuws/", 1)
    if not re.fullmatch(r"(?:(?:https?://[a-z0-9.-]+/)|/|\.\.?/)?[A-Za-z0-9_./-]+", href):
        return
    site = urlsplit(base)
    address = urlsplit(href)
    if (address.netloc and address.netloc != site.netloc or href.startswith("//")
            or "//" in address.path or ".." in address.path.removeprefix("../")
            or href.startswith("../") and not base.startswith(_OS2)):
        return
    target = urlsplit(urljoin(base, href))
    if target.netloc == site.netloc:
        return target._replace(scheme="https").geturl()


def _weekly(base, page):
    prefix = "Archive from " if base == _FARK else ""
    for link in page.find("a"):
        label = page.text(link)
        if not label.startswith(prefix):
            continue
        stamp = _STAMP.fullmatch(label[len(prefix):])
        if not stamp:
            continue
        try:
            printed = date(int(stamp[3]), _MONTH[stamp[1].casefold()], int(stamp[2]))
        except (KeyError, ValueError):
            continue
        url = _resolve(base, _href(page, link))
        path = printed.isoformat() if base == _FARK else printed.strftime("%Y%m%d.html")
        if url == urljoin(base, path):
            yield link, url, printed.isoformat(), label


def _family(base, page):
    """Net Family News prints the year in the intro above its weekly list."""
    year = _NFN[base]
    intro = ("index to '99 issues of our weekly newsletter" if year == 1999 else
             f"index to issues of our weekly newsletter for the year {year}")
    header = False
    for link in page.find("a"):
        label = page.text(link)
        stamp = re.fullmatch(r"([A-Za-z]+)\.? ([0-9]{1,2})", label)
        if not stamp:
            continue
        if not header:
            text = " ".join("".join(page.parts[:link.text_start]).split())
            if intro not in text:
                continue
            header = True
        try:
            printed = date(year, _MONTH[stamp[1].casefold()], int(stamp[2]))
        except (KeyError, ValueError):
            continue
        prefix = "sl" if year == 1999 else "nl"
        url = _resolve(base, _href(page, link))
        if url == urljoin(base, f"{prefix}{printed:%y%m%d}.html"):
            yield link, url, printed.isoformat(), f"{label}, {year}"


def _nrc(base, page):
    """The date follows the headline, before the next column link."""
    links = page.find("a")
    for i, link in enumerate(links):
        if not page.text(link):
            continue
        stop = links[i + 1].text_start if i + 1 < len(links) else len(page.parts)
        suffix = " ".join("".join(page.parts[link.text_end:stop]).split())
        day = re.fullmatch(r"\(([0-9]{1,2}) ([a-z]+) ([0-9]{4})\)", suffix.casefold())
        if not day:
            continue
        try:
            printed = date(int(day[3]), _NL_MONTH[day[2]], int(day[1]))
        except (ValueError, KeyError):
            continue
        url = _resolve(base, _href(page, link))
        if not url:
            continue
        if base == _NRC_DRAAD:
            if url != urljoin(base, printed.strftime("%y%m%d.html")):
                continue
        elif not re.fullmatch(rf"/W2/Nieuws/{printed:%Y/%m/%d}/Med/[0-9]{{2}}\.html", urlsplit(url).path):
            continue
        yield link, url, printed.isoformat(), page.text(link)


def _thm(base, page):
    """Txori-Herri's annual issue list varies the case of filenames."""
    for link in page.find("a"):
        issue = re.fullmatch(r"TXORI-HERRI MEDICAL NEWS Nº ?([1-9][0-9]?)\. ([0-9]{1,2}) "
                             r"(?:de )?([a-z]+) de ([0-9]{4})\.?", page.text(link), re.I)
        if not issue or int(issue[4]) != _THM[base]:
            continue
        try:
            printed = date(int(issue[4]), _ES_MONTH[issue[3].casefold()], int(issue[2]))
        except (ValueError, KeyError):
            continue
        url = _resolve(base, _href(page, link))
        if url and urlsplit(url).path.casefold() == f"/thmnews{issue[1]}.htm":
            yield link, url, printed.isoformat(), page.text(link)


def _dated_months(base, page):
    """Keep the month precision printed by both Spanish archives."""
    for link in page.find("a"):
        label = page.text(link)
        if base == _NEP:
            stamp = re.fullmatch(r"([A-Za-z]{3})/(200[01])-([12])", label)
            if not stamp or stamp[1] not in _SPANISH:
                continue
            month = _SPANISH.index(stamp[1]) + 1
            path = f"{stamp[2]}{month:02}-{stamp[3]}.htm"
        else:
            stamp = re.fullmatch(r"([a-z]+) ([0-9]{4})", label.casefold())
            if not stamp or stamp[1] not in _ES_MONTH or int(stamp[2]) not in YEARS:
                continue
            month = _ES_MONTH[stamp[1]]
            path = f"{stamp[2]}/{month:02}/"
        href = _href(page, link)
        url = _resolve(base, href)
        if url != base + path:
            continue
        yield link, url, f"{stamp[2]}-{month:02}", label


def _sources(page):
    """Sources prints the year and season next to the numbered column."""
    for link in page.find("a"):
        label = page.text(link)
        issue = re.fullmatch(r"Dean's Digital World: Sources ([0-9]{2})(?:: .+)?", label)
        if not issue:
            continue
        line = " ".join("".join(page.lines[link.line]).split())
        printed = re.fullmatch(re.escape(label) + r" - (Winter|Summer) ([0-9]{4})", line)
        if not printed:
            continue
        year = int(printed[2])
        # Issue 37 is Winter 1996. Reject mismatched season/issue labels.
        number = 37 + 2 * (year - 1996) + (printed[1] == "Summer")
        if year not in YEARS or number != int(issue[1]):
            continue
        href = _href(page, link)
        url = _resolve(_SOURCES, href)
        if not url or not re.fullmatch(rf"/SSR/Docs/SSR{number}-[1-9]-DeansDigital\.htm", urlsplit(url).path):
            continue
        yield link, url, printed[2], line


def _moving_together(page):
    """Select only the Internet resource newsletter inside Sportscience."""
    period = None
    for link in page.find("a"):
        label = page.text(link)
        if label.startswith("Volume "):
            period = None
            head = re.fullmatch(r"Volume ([1-9]) · Number ([1-4]) · ([A-Za-z]+)-([A-Za-z]+) ([0-9]{4})",
                                label)
            if (head and int(head[5]) in YEARS and int(head[1]) == int(head[5]) - 1996
                    and 0 < _MONTH.get(head[3].casefold(), 0) < _MONTH.get(head[4].casefold(), 0)):
                period = (int(head[5]), int(head[2]))
            continue
        # Some archived issues print "Newsleter".
        issue = re.fullmatch(r"Moving Together: Newslett?er #([1-9][0-9])", label)
        if not period or not issue:
            continue
        year, number = period
        href = _href(page, link)
        url = _resolve(_SPORT, href)
        path = rf"/jour/{year % 100:02}{number:02}/mt{issue[1]}\.html?"
        if url and re.fullmatch(path, urlsplit(url).path):
            yield link, url, str(year), label


def _review_months(base, page):
    """FSU prints the month on the link, ModemJunkie after the link."""
    for link in page.find("a"):
        label = page.text(link)
        if base == _MODEM:
            line = " ".join("".join(page.lines[link.line]).split())
            dates = re.findall(r"\(([A-Za-z]+), ?([0-9]{4})\)", line)
            if not label or not line.startswith(label) or len(dates) != 1:
                continue
            name, year = dates[0]
        else:
            stamp = re.fullmatch(r"Reviews for ([A-Za-z]+), (1999|2000)", label)
            if not stamp or (base.endswith("reviews1999.html") and stamp[2] != "1999"):
                continue
            name, year = stamp.groups()
        month = _MONTH.get(name.casefold())
        if not month or int(year) not in YEARS:
            continue
        href = _href(page, link)
        url = _resolve(base, href)
        if base == _MODEM:
            # The publication switched from MMYY to YYMM in 1999.
            codes = [f"{month:02}{year[2:]}"] if int(year) <= 1999 else []
            if int(year) >= 1999:
                codes.append(f"{year[2:]}{month:02}")
            if not url or not any(url in (f"{base}mjnk{code}.htm", f"{base}mjnk{code}.html")
                                  for code in codes):
                continue
        elif url != f"{_FSU}reviews{month:02}{year[2:]}.html":
            continue
        yield link, url, f"{year}-{month:02}", label


def _sega_page(raw):
    """Decode Japanese calendar labels, preserving the original bytes' digest."""
    for encoding in ("utf-8", "cp932", "euc_jp"):
        try:
            text = raw.decode(encoding)
        except UnicodeDecodeError:
            continue
        if "バックナンバー" in text:
            page = _Index(text.encode())
            page.sha256 = hashlib.sha256(raw).hexdigest()
            return page


def _sega(page):
    headings = {}
    for row in page.rows():
        cells = page.find("td", row)
        if len(cells) != 2:
            continue
        prefix = re.fullmatch(r"([0-9]{1,2})月：", page.text(cells[0]))
        if prefix:
            for link in page.find("a", cells[1]):
                headings[link.start] = prefix[1]
    year, line = None, 0
    for link in page.find("a"):
        while line < link.line:
            header = re.fullmatch(r"([0-9]{4})年", "".join(page.lines[line]).strip())
            if header:
                year = int(header[1])
            line += 1
        if year not in YEARS:
            continue
        label = page.text(link)
        stamp = re.fullmatch(r"(?:([0-9]{1,2})月)?([0-9]{2})日[～〜](?:([0-9]{1,2})月)?([0-9]{2})日", label)
        if not stamp or stamp[1] != stamp[3]:
            continue
        prefix = re.match(r"([0-9]{1,2})月：", "".join(page.lines[line]).strip())
        heading = headings.get(link.start) or (prefix[1] if prefix else None)
        if not stamp[1] and not heading:
            continue
        if heading and stamp[1] and int(heading) != int(stamp[1]):
            continue
        month = int(stamp[1] or heading)
        try:
            start = date(year, month, int(stamp[2]))
            end = date(year, month, int(stamp[4]))
        except ValueError:
            continue
        href = _href(page, link)
        url = _resolve(_SEGA, href)
        if (end <= start or not url or
                not re.fullmatch(rf"/back/(?:{year}/)?bn{start:%y%m%d}\.html", urlsplit(url).path)):
            continue
        span = label if stamp[1] else f"{month}月{label}"
        yield link, url, f"{year}-{month:02}", f"{year}年{span}"


def _months(base, page):
    """Match visible calendar headers and month labels to complete monthly collections."""
    year, cursor = None, 0
    for link in page.find("a"):
        for part in page.parts[cursor:link.text_start]:
            if re.fullmatch(r"(?:19|20)[0-9]{2}", part.strip()):
                year = int(part.strip())
        cursor = link.text_end
        label = page.text(link)
        month = _MONTH.get(label.rstrip(".").casefold())
        if year not in YEARS or not month:
            continue
        href = _href(page, link)
        url = _resolve(base, href)
        path = f"/{year % 100:02}/{month:02}/" if base == _KOTTKE else f"/{year}/{month:02}"
        if url != urljoin(base, path):
            continue
        yield link, url, f"{year}-{month:02}", f"{label} {year}"


def _grid(page):
    """Faisal's archive links post counts at year/month intersections."""
    for table in page.find("table"):
        if page.find("table", table):
            continue
        months = []
        for row in page.find("tr", table):
            cells = [item for item in page.within(row) if item.tag in ("th", "td")]
            if len(cells) != 13 or any("colspan" in c.attrs or "rowspan" in c.attrs for c in cells):
                months = []
                continue
            year = page.text(cells[0])
            if not year:
                labels = [page.text(c) for c in cells[1:]]
                months = labels if labels == [s[:3] for s in _MONTHS] else []
                continue
            if not months or not re.fullmatch("[0-9]{4}", year) or int(year) not in YEARS:
                continue
            for month, cell in enumerate(cells[1:], 1):
                links = page.find("a", cell)
                if len(links) != 1 or not re.fullmatch("[1-9][0-9]*", page.text(links[0])):
                    continue
                link = links[0]
                url = _resolve(_FAISAL, _href(page, link))
                if url == f"{_FAISAL}{year}/{month:02}/":
                    yield link, url, f"{year}-{month:02}", f"{months[month-1]} {year}"


def _tables(base, page):
    german = base.startswith(_SURF)
    for row in page.rows():
        cells = page.find("td", row)
        if len(cells) != 3:
            continue
        labels = [page.text(c) for c in cells]
        if german:
            label = _TIP.fullmatch(labels[1])
            day = _DAY.fullmatch(labels[0])
            if not label or not day or day[3] != (label[2] or label[4]):
                continue
            number = int(label[1] or label[3])
            if not 1 <= number <= 53:
                continue
            month, d = day[2], day[1]
            subject = cells[1]
        else:
            day = _US.fullmatch(labels[1] if labels[2] in _COLS else labels[2] if labels[1] in _COLS else "")
            if not day:
                continue
            month, d = day[1], day[2]
            subject = cells[0]
        try:
            printed = date(int(day[3]), int(month), int(d))
        except ValueError:
            continue
        anchors = page.find("a", subject)
        if len(anchors) != 1 or not page.text(anchors[0]):
            continue
        link = anchors[0]
        url = _resolve(base, _href(page, link))
        if not url:
            continue
        if german:
            if url != f"{_SURF}{printed.year}_{number:02}.htm":
                continue
        elif not re.fullmatch(rf"/os24u/{printed.year}/[A-Za-z0-9_.-]+\.html?", urlsplit(url).path):
            continue
        yield link, url, printed.isoformat(), page.text(link)


def _rows(base, page):
    if base == _FAISAL:
        return _grid(page)
    if base == _SEGA:
        return _sega(page)
    if base in (_NEP, _CRONICA):
        return _dated_months(base, page)
    if base == _SOURCES:
        return _sources(page)
    if base == _SPORT:
        return _moving_together(page)
    if base == _MODEM or base.startswith(_FSU):
        return _review_months(base, page)
    if base in (_KOTTKE, _BOSTON):
        return _months(base, page)
    if base in (_WEEK, _FARK):
        return _weekly(base, page)
    if base in _NFN:
        return _family(base, page)
    if base in (_NRC_MEDIA, _NRC_DRAAD):
        return _nrc(base, page)
    if base in _THM:
        return _thm(base, page)
    return _tables(base, page)


def candidates(base, body):
    if not isinstance(base, str) or base not in ROOTS or not isinstance(body, bytes):
        return []
    parsers = {_CRONICA: _Cronica, _SPORT: _Sportscience, _SEGA: _sega_page}
    parser = _Table if base.startswith(_OS2) else parsers.get(base, _Index)
    page = parser(body)
    if page is None or page.ambiguous:
        return []
    rank = 1 if base in (_KOTTKE, _BOSTON, _MODEM) or base.startswith(_FSU) else 2
    found, conflicts = {}, set()
    for link, url, published, title in _rows(base, page):
        year = int(published[:4])
        if year not in YEARS:
            continue
        if url in found and found[url]["published"] != published:
            conflicts.add(url)
        found.setdefault(url, dict(url=url, year=year, published=published, rank=rank,
                                   title=title, index=base, href=_href(page, link),
                                   position=list(link.pos), index_sha256=page.sha256))
    return [row for url, row in found.items() if url not in conflicts]
