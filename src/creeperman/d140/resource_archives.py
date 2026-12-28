"""Public resource announcements selected from dated archive indexes.

Titles and calendar dates select material for discovery. They do not date
any external site. Only visible links within a known publication are used.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
import re
from urllib.parse import urljoin, urlsplit

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage
from .dated_archive import _ArchivePage
from .publisher_directories import _MONTHS

ROOTS = {
    "piano": "https://www.moypiano.com/ptg/pianotech.php/index.html",
    "beowulf": "https://www.beowulf.org/pipermail/beowulf/",
    "sambalist": "https://lists.samba.org/archive/samba/",
    "rstats": "https://stat.ethz.ch/pipermail/r-help/",
    "rnews": "https://stat.ethz.ch/pipermail/r-announce/",
    "grass": "https://lists.osgeo.org/pipermail/grass-user/",
    "linguist": "https://listserv.linguistlist.org/pipermail/linguist/",
    "freebsd": "https://lists.freebsd.org/pipermail/freebsd-announce/",
    "gnome": "https://mail.gnome.org/archives/gnome-announce-list/index.html",
    "nettime": "https://nettime.org/Lists-Archives/",
    "humanist": "https://dhhumanist.org/archives/Virginia/",
    "webaccess": "https://lists.w3.org/Archives/Public/",
    "cygpress": "https://ecos.sourceware.org/ml/cygwin/",
    "debpress": "https://lists.debian.org/debian-announce/1999/threads.html",
}
HOPS = {name: 3 if name in ("humanist", "webaccess") else 1 if name == "debpress" else 2
        for name in ROOTS}
_MONTH = {s[:3]: s for s in _MONTHS}
_YEAR = r"(?:199[6-9]|200[01])"
_LIST = r"(?:www-talk|www-html|www-style|www-international|www-announce|w3c-wai-ig|w3c-wai-eo|w3c-wai-er-ig)"
_W3 = re.compile(rf"({_LIST})/(?:({_YEAR})([A-Z][a-z]{{2}})([A-Z][a-z]{{2}})?/)?")
_PIPER = {"linguist": "LINGUIST", "freebsd": "freebsd-announce", "gnome": "gnome-announce-list",
          "beowulf": "Beowulf", "sambalist": "samba", "rstats": "R-help", "rnews": "R-announce",
          "grass": "grass-user", "piano": "pianotech"}
_CALENDAR = re.compile(r"/(?:pipermail|archives?)/([A-Za-z0-9][A-Za-z0-9_.-]{0,79})/")
_MHONARC = re.compile(r"/lists/([A-Za-z0-9][A-Za-z0-9_.-]{0,79})/archives/")
_MH_MONTH = re.compile(rf"/lists/([a-z0-9.-]+\.[a-z]{{2,63}})/([A-Za-z0-9_.-]+)/archives/"
                       rf"({_YEAR})(0[1-9]|1[0-2])/maillist\.html")
_MH_STAMP = re.compile(r"- (?:(Mon|Tue|Wed|Thu|Fri|Sat|Sun), )?([0-9]{1,2}) ([A-Z][a-z]{2}) "
                       r"([0-9]{2}|[0-9]{4}) (?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9] "
                       r"(?:[A-Z]{2,4}|[+-](?:[01][0-9]|2[0-3])[0-5][0-9](?: \([A-Z]{2,5}\))?)")
_LISTINFO = re.compile(r"/(?:cgi-bin/)?mailman/listinfo/([A-Za-z0-9][A-Za-z0-9_.-]{0,79})/?")
_NET = re.compile(r"nettime-(l|fr|nl|lat|ro)-(9[6-9]|0[01])(0[1-9]|1[012])/threads\.html")
_WEB = re.compile(r"\b(?:www|https?|web(?:sites?|pages?|casts?|logs?|zines?|cams?)?|home ?pages?|sites?|"
                  r"bookmarks?|links?|directories|directory|portals?|search engines?|browsers?|on[- ]?line|"
                  r"resources?|databases?|digital librar(?:y|ies)|archives?|net ?art|e[- ]?journals?|"
                  r"bibliograph\w*|corpus|corpora|sit[io]|portal[ei]|liens|enlaces|sitios?|pagina|netzkunst)\b|"
                  r"[a-z0-9-]+\.(?:net|org|com|edu|gov)\b", re.I)
_ANNOUNCE = re.compile(r"\b(?:ann(?:ounce\w*|c)?|releas\w*|launche?[ds]?|available|project|"
                       r"e-?publication|newsletter|bulletin|software|tools?|services?|initiative|"
                       r"call for (?:papers|projects|proposals)|CFP|conferences?|symposi\w*|"
                       r"conferenz[ae]|annunc(?:io|i)|progett[oi]|convegn[oi]|"
                       r"exhibitions?|festivals?|workshops?|journals?|magazines?|zines?)\b", re.I)
_SKIP = re.compile(r"\b(?:unsubscribe|subscribe|remove me|out of (?:the )?office|"
                   r"security advisory|make money fast|password|spam)\b", re.I)


def _rank(name, label):
    if not label or _SKIP.search(label):
        return 0
    if _WEB.search(label):
        return 2
    if name in ("freebsd", "gnome", "debpress", "rnews") or _ANNOUNCE.search(label):
        return 1
    if name == "linguist" and re.search(r"\b(?:FYI|Calls|Confs|Disc|Support)\s*:", label):
        return 1
    return 0


def _links(page):
    for tag in page.find("a"):
        if (tag.start not in page.closed or "ping" in tag.attrs
                or any(k.startswith("on") for k in tag.attrs)):
            continue
        href = tag.attrs.get("href") or ""
        if href:
            yield tag, href, page.text(tag)


def _public_list(url, pattern):
    site = urlsplit(url)
    match = pattern.fullmatch(site.path)
    if match and site.scheme == "https" and site.netloc == site.hostname and not site.query and not site.fragment:
        return match[1]


def calendar(url):
    """Only an observed list root can open a new publication calendar."""
    return _public_list(url, _CALENDAR) or _mhonarc_name(url)


def _mhonarc_name(url):
    name = _public_list(url, _MHONARC)
    if name and not name.endswith(".") and urlsplit(url).geturl() == url:
        return name


def listinfo(url):
    """A list introduction can lead to a public calendar on the same host."""
    name = _public_list(url, _LISTINFO)
    if name and not name.endswith("."):
        return name


def _public_calendars(root, name, page):
    require(page.title().casefold() == f"{name} Info Page".casefold(), "wrong list introduction")
    origin = "https://" + urlsplit(root).netloc
    for _, href, label in _links(page):
        if label.casefold() not in (f"{name} archives".casefold(), f"the {name} archives".casefold()):
            continue
        path = href.removeprefix(origin)
        match = _CALENDAR.fullmatch(path)
        if match and match[1].casefold() == name.casefold():
            yield origin + path


def learned(root, url, body, *, parent=None):
    """Follow only dated links inside a granted, independently witnessed list."""
    if name := _mhonarc_name(root):
        return _mhonarc(root, name, url, body, parent)
    page = _ArchivePage(body)
    require(not page.find("base"), "ambiguous list calendar")
    if info := listinfo(root):
        if root == url:
            return [], list(dict.fromkeys(_public_calendars(root, info, page)))
        # The prior paid page supplies the exact archive URL, never a path
        # inferred by substituting 'pipermail' for 'listinfo'.
        archive = url if parent == root else parent
        require(archive and urlsplit(archive).netloc == urlsplit(root).netloc
                and (calendar(archive) or "").casefold() == info.casefold(), "wrong public calendar")
        root = archive
    name = calendar(root)
    require(name and url.startswith(root), "foreign list calendar")
    path = url[len(root):]
    if not path:
        italian = page.title().casefold() == f"Gli archivi di {name}".casefold()
        if not italian and page.title().casefold() != f"The {name} Archives".casefold():
            # An archive-shaped path can still hold the publisher's own newsletter.
            from .dated_archive import candidates
            return candidates(root, body), []
        dates = _dates(page, False, "[ Data ]" if italian else "[ Date ]")
        return [], list(dict.fromkeys(urljoin(root, href) for href in dates))
    year = _piper_year(name, path, page.title())
    return _subjects("calendar", url, page, r"[0-9]{6}\.html", year, {}), []


def _mhonarc(root, name, url, body, parent):
    """The short list root links a longer path containing the list's mail domain.

    The domain is a path component only. Neither it nor a search-form option
    supplies a new host or a calendar link.
    """
    from .index_leads import _Index
    from .web_columns import _href

    page = _Index(body)
    require(not page.ambiguous, "ambiguous list calendar")
    host = urlsplit(root).netloc
    if root == url:
        title = page.title()
        label = re.fullmatch(re.escape(name) + r" /at/ ([a-z0-9.-]+\.[a-z]{2,63}) Mailing List Interface", title)
        require(label and [page.text(h) for h in page.find("h1")] == [title], "wrong mailing list")
        dates = {}
        for row in page.rows():
            cells = page.find("td", row)
            if len(cells) < 2 or len(links := page.find("a", cells[1])) != 1:
                continue
            href = _href(page, links[0])
            m = _MH_MONTH.fullmatch(href)
            if (m and m[1] == label[1] and m[2] == name and page.text(links[0]) == "[Date]"
                    and page.text(cells[0]) == f"{_MONTHS[int(m[4])-1]}, {m[3]}:"):
                dates[urljoin(root, href)] = None
        return [], list(dates)
    site = urlsplit(url)
    m = _MH_MONTH.fullmatch(site.path)
    require(parent == root and m and m[2] == name and url == "https://" + host + site.path
            and page.title() == f"{name} /at/ {m[1]} : Date Index", "wrong mailing list month")
    years = _mhonarc_years(page, int(m[3]), int(m[4]))
    return _subjects("calendar", url, page, r"msg[0-9]{5}\.html", None, years), []


def _mhonarc_years(page, year, month):
    # Each unclosed LI starts a new line. Bind the date after the author
    # to exactly one numbered message on that line, never to its neighbors.
    lines = defaultdict(list)
    for tag in page.tags:
        if tag.tag in ("li", "a", "em"):
            lines[tag.line].append(tag)
    years = {}
    for tags in lines.values():
        if [t.tag for t in tags] != ["li", "a", "em"]:
            continue
        row, link, author = tags
        href = link.attrs.get("href") or ""
        msg = re.fullmatch(r"msg([0-9]{5})\.html", href)
        if (not msg or link.attrs.get("name") != msg[1] or link.end > author.start
                or re.match(r"(?:re|fw|fwd)(?:\[[0-9]+\])?:", page.text(link), re.I)):
            continue
        end = row.text_start + len(page.lines[row.line])
        stamp = _MH_STAMP.fullmatch(" ".join("".join(page.parts[author.text_end:end]).split()))
        if not stamp or stamp[3] != _MONTHS[month-1][:3] or stamp[4] not in (str(year), str(year)[2:]):
            continue
        try:
            published = date(year, month, int(stamp[2]))
        except ValueError:
            continue
        if not stamp[1] or stamp[1] == ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")[published.weekday()]:
            years[link.start] = year
    return years


def _piper_year(name, path, title):
    m = re.fullmatch(rf"({_YEAR})(?:-([A-Z][a-z]+))?/date\.html", path)
    require(m and (not m[2] or m[2] in _MONTHS), "invalid archive month")
    period = f"{m[2]} {m[1]}" if m[2] else m[1]
    require(any(title.casefold() == f"The {name} {stamp} Archive by date".casefold()
                for stamp in (period, path.split("/")[0])), "wrong list date")
    return int(m[1])


def _months(name, page):
    gnome = name == "gnome"
    family = _PIPER[name]
    require(page.title() == f"The {family} Archives", "unexpected announcements index")
    yield from _dates(page, gnome)


def _dates(page, gnome, label="[ Date ]"):
    for _, href, text in _links(page):
        if not gnome and re.fullmatch(rf"{_YEAR}/date\.html", href) and text == label:
            yield href
            continue
        month = re.fullmatch(rf"{_YEAR}-([A-Z][a-z]+)/date\.html", href)
        if month and month[1] in _MONTHS and text == (month[1][:3] if gnome else label):
            yield href


def _period(path):
    match = _W3.fullmatch(path)
    if not match or not match[2] or match[3] not in _MONTH or (match[4] and match[4] not in _MONTH):
        return
    interval = _MONTH[match[3]]
    if match[4]:
        if _MONTHS.index(_MONTH[match[4]]) <= _MONTHS.index(interval):
            return
        interval += " to " + _MONTH[match[4]]
    return match[1], int(match[2]), interval+" "+match[2]


def _indexes(name, page):
    if name in _PIPER:
        yield from _months(name, page)
    elif name == "webaccess":
        require(page.title() == "W3C Public mailing list archives", "wrong public archive")
        for _, href, label in _links(page):
            if re.fullmatch(_LIST, label) and href == "/Archives/Public/"+label+"/":
                yield href
    elif name == "nettime":
        require(page.title() == "<nettime> archives", "wrong nettime archive")
        for _, href, label in _links(page):
            if (m := _NET.fullmatch(href)) and _MONTHS[int(m[3])-1][:3] == label:
                yield href
    elif name == "cygpress":
        require(page.title() == "The Cygwin Project mailing list archives", "wrong Cygwin archive")
        for _, href, label in _links(page):
            m = re.fullmatch(rf"({_YEAR})-(0[1-9]|1[012])/", href)
            if m and label == f"{_MONTHS[int(m[2])-1]}, {m[1]}":
                yield href
    elif name == "humanist":
        require(page.title() == "Index of /archives/Virginia/", "wrong humanist archive")
        for _, href, label in _links(page):
            if label == href and re.fullmatch(r"v(?:09|1[0-5])/", href):
                yield href


def _issues(name, path, page):
    """Validate the issue path against the title, return the row format and year."""
    title = page.title()
    if name in _PIPER:
        if name == "gnome":
            m = re.fullmatch(rf"({_YEAR})-([A-Z][a-z]+)/date\.html", path)
            require(m and m[2] in _MONTHS, "invalid archive month")
            require(title == f"gnome-announce-list {m[1]}-{m[2]} Archive by Date", "wrong GNOME date")
            return r"msg[0-9]{5}\.html", int(m[1])
        return r"[0-9]{6}\.html", _piper_year(_PIPER[name], path, title)
    if name == "webaccess":
        period = _period(path)
        require(period and title == f"{period[0]}@w3.org from {period[2]}: by date", "wrong W3C date")
        return r"[0-9]{4}\.html", period[1]
    if name == "nettime":
        m = _NET.fullmatch(path)
        require(m and title == f"nettime-{m[1]} {_MONTHS[int(m[3])-1][:3]} {m[2]}", "wrong nettime issue")
        return r"msg[0-9]{5}\.html", int(m[2]) + (1900 if m[2][0] == "9" else 2000)
    if name == "cygpress":
        m = re.fullmatch(rf"({_YEAR})-(0[1-9]|1[012])/", path)
        require(m and title == f"cygwin archive, date index for {_MONTHS[int(m[2])-1]}, {m[1]}",
                "wrong Cygwin month")
        return r"msg[0-9]{5}\.html", int(m[1])
    if name == "debpress":
        require(path == "threads.html" and title == "debian-announce 1999 by thread", "wrong Debian archive")
        return r"msg[0-9]{5}\.html", 1999
    m = re.fullmatch(r"v(09|1[0-5])/date\.html", path)
    require(m and re.fullmatch(rf"Humanist[ .]Archives[ .]Vol\. ?0?{int(m[1])} ?(?:by|:) ?(?:by )?date",
                               title, re.I), "wrong Humanist date index")
    return r"[0-9]{4}\.html", None


def _humanist_years(page, volume):
    # These archives often omit </li>. The reader starts a new logical
    # line at each list item, even when the HTML elements remain nested.
    anchors = defaultdict(list)
    for link in page.find("a"):
        anchors[link.line].append(link)
    years = {}
    for row in page.find("li"):
        links = anchors[row.line]
        messages = [link for link in links if "href" in link.attrs]
        if len(messages) != 1:
            continue
        # An author may be wrapped in a named anchor after the subject.
        # Start after both anchors, never in their normalized display text.
        start = max(link.text_end for link in links)
        end = row.text_start + len(page.lines[row.line])
        tail = "".join(page.parts[start:end])
        stamps = re.findall(r"\b([12][0-9]{3}) - ([0-9]{2}:[0-9]{2}:[0-9]{2})\b", tail)
        if len(stamps) != 1 or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]", stamps[0][1]):
            continue
        year = int(stamps[0][0])
        if year in YEARS and year in (1986 + volume, 1987 + volume):
            years[messages[0].start] = year
    return years


def parse(name, url, body):
    base = urljoin(ROOTS[name], "./")
    require(url.startswith(base), "foreign archive")
    path = url[len(base):]
    page = _JournalPage(body) if name == 'webaccess' else _ArchivePage(body)
    require(not page.find("base"), "ambiguous base")
    if url == ROOTS[name] and name != "debpress":
        return list(dict.fromkeys(urljoin(url, href) for href in _indexes(name, page))), []
    if name == "webaccess" and re.fullmatch(_LIST+"/", path):
        require(page.title() == path[:-1]+"@w3.org Mail Archives", "wrong W3C list")
        children = [urljoin(url, h) for _, h, text in _links(page)
                    if (period := _period(path+h)) and period[2] == text]
        return list(dict.fromkeys(children)), []
    if name == "humanist" and (m := re.fullmatch(r"v(09|1[0-5])/", path)):
        require(re.search(rf"Humanist.*Vol\. ?0?{int(m[1])}\b", page.title(), re.I), "wrong volume")
        return list(dict.fromkeys(urljoin(url, h.partition("#")[0]) for _, h, text in _links(page)
                                  if h in ("date.html", "date.html#start") and "date" in text.lower())), []
    pattern, issue_year = _issues(name, path, page)
    row_years = _humanist_years(page, int(path[1:3])) if name == "humanist" else {}
    return [], _subjects(name, url, page, pattern, issue_year, row_years)


def _subjects(name, url, page, pattern, issue_year, row_years):
    result = {}
    for tag, href, label in _links(page):
        if not re.fullmatch(pattern, href) or not (rank := _rank(name, label)):
            continue
        year = issue_year or row_years.get(tag.start)
        if year is None:
            continue
        target = urljoin(url, href)
        result.setdefault(target, dict(index=url, index_sha256=page.sha256, href=href,
                                      position=list(tag.pos), title=label, url=target, year=year, rank=rank))
    return sorted(result.values(), key=lambda row: -row["rank"])


def category(name, url):
    if name in ROOTS and url.startswith(urljoin(ROOTS[name], "./")):
        return "announcements", "global"
