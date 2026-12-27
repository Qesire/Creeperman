"""Closed-world issue routes for historical directories and candidate-only collections.

A catalogue year describes a carrier. A target site requires its own entry
witness in a separate review pass. Never synthesize an unobserved issue URL.
"""
from __future__ import annotations

from datetime import date
import re
from urllib.parse import urlsplit

from . import arsvi_directory as arsvi, birzeit_directory as birzeit
from . import period_archive, weekly_archive
from .common import require
from .issue_catalogs import DLIB, ISSUES, MONTHS, PAGES, WEBBY, original_pattern
from .publisher_directories import _Page

ROOTS = {
    "ariadne": period_archive.ROOT,
    "lwn": weekly_archive.ROOT,
    "adminet": "https://admi.net/new/archive.html",
    "arsvi": arsvi.ROOT,
    "birzeit": birzeit.ROOT,
    "botany": "https://www.ou.edu/cas/botany-micro/bot-linx/index.shtml",
    "ncsa": "https://www.kitchencloset.com/realstuff/ncsa/whats_new-archive/1996/",
    "sparrow": "https://www.hedweb.com/siteoday/",
    "stanford": "https://web.stanford.edu/group/swain/nsflibnews/index.html",
    "labour": "https://www.labourstart.org/labour21.html",
    "gazette": "https://linuxgazette.net/lg_index.html",
    "webwatch": "https://www.ukoln.ac.uk/web-focus/webwatch/reports/hei-links-oct1997/index.html",
    "nadigest": "https://na-digest.coecis.cornell.edu/na-digest-html/99/index.html",
    "scoutse": "https://scout.wisc.edu/Reports/SciEng/archive",
    "scoutbe": "https://scout.wisc.edu/Reports/BusEcon/archive",
    "scoutss": "https://scout.wisc.edu/Reports/SocSci/archive",
    "oxford": "https://users.ox.ac.uk/~ctitext2/news/archive.html",
    "tldp": "https://tldp.org/HOWTO/Commercial-HOWTO.html",
}

ROOTS.update({key: PAGES[key] for key in (*WEBBY, *DLIB)})

SUBJECTS = {"scoutse": "Science & Engineering", "scoutbe": "Business & Economics",
            "scoutss": r"Social Sciences(?: & Humanities)?"}
# Only follow the second archive page through an observed Next link.
CONTINUATIONS = {k+"2": k for k in SUBJECTS}

# Path, rank, source-tree group, role, collection, area.
ROUTES = {
    "ariadne": period_archive.ROUTE,
    "lwn": weekly_archive.ROUTE,
    "adminet": (r"/new/new(9[6-9]|0[01])(0[1-9]|1[0-2])\.html",
                3, "A5", "directory", "adminet-whats-new", "fr"),
    "arsvi": arsvi.ROUTE,
    "birzeit": birzeit.ROUTE,
    "botany": (r"/cas/botany-micro/bot-linx/(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)(9[6-9]|0[01])\.shtml",
               3, "A5", "directory", "botanical-links", "us"),
    "ncsa": (r"/realstuff/ncsa/whats_new-archive/1996/whats-new-960([1-6])\.html",
             3, "A5", "directory", "ncsa-mosaic", "us"),
    "sparrow": (r"/(?:siteoday/)?sotdfile\.htm|/siteoday/(?:199[89]|200[01])\.htm",
                2, "A5", "directory", "golden-house-sparrow", "uk"),
    "stanford": (r"/group/swain/nsflibnews/(1999|200[01])/stan([0-9]{2})([0-9]{2})([0-9]{2})\.html",
                 2, "A5", "directory", "swain-library", "us"),
    "labour": (r"/labour22\.html", 3, "A5", "directory", "labourstart", "global"),
    "gazette": (r"/issue(09|[1-6][0-9]|7[0-3])/lg_bytes(?:\1)?\.html",
                1, "R", "software-text", "linux-gazette", "global"),
    "webwatch": (r"/web-focus/webwatch/reports/hei-links-oct1997/report\.html",
                 3, "B3", "archive-index", "ukoln-webwatch", "uk"),
    "nadigest": (r"/na-digest-html/99/v99n(0[1-9]|[1-4][0-9]|5[0-3])\.html",
                 1, "R", "reference", "na-digest", "us"),

    "oxford": (r"/~ctitext2/news/(may\.htm|(?:june|july|aug|sept|oct|nov|dec)\.html)",
               3, "A5", "directory", "oxford-cti", "uk"),
    "tldp": (r"/HOWTO/Commercial-HOWTO-([6-9]|1[0-9]|2[01])\.html",
             2, "R", "software-index", "commercial-howto", "global"),
}
for key, (_, slug, _) in WEBBY.items():
    ROUTES[key] = ("/press/press-releases/"+re.escape(slug)+"/", 3, "A5", "directory", "webby-awards", "us")
for key in DLIB:
    ROUTES[key] = (original_pattern(key), 3, "A5", "directory", "dlib-pointers", "us")
for key in SUBJECTS:
    ROUTES[key] = ("/report/"+key[-2:]+r"/(199[7-9]|200[01])/([0-9]{2})([0-9]{2})",
                   3, "A5", "directory", "internet-scout-"+key[-2:], "us")

DAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()

# From September 2000 the contents page links the column through its
# opening subsection. Older Pointers links remain valid on every issue.
_DLIB_IN_PRINT = {key: PAGES[key].replace("contents.html", "clips.html")
                  for key, (family, number, _) in ISSUES.items()
                  if family == "dlib01" or family == "dlib00" and number >= 9}


def dlib_link(page_key, href, label):
    """Bind an observed contents link to its own month and subsection."""
    clips = f"{ISSUES[page_key][1]:02d}clips.html"
    if href == clips+"#pointers":
        return " ".join(label.split()).casefold() == "pointers in this column"
    return page_key in _DLIB_IN_PRINT and href == clips and label.strip() == "In Print"


def _dlib_issue(key, text):
    family, _, month = ISSUES[key]
    if f"<title>D-Lib Magazine ({month} {DLIB[family]})</title>".casefold() in text.casefold():
        return True
    if key != "dlib0107":
        return False
    # This contents page abbreviates the joint issue in its title. Its
    # visible masthead still names July/August. This exception never applies
    # to a Clips original, an August URL or another year's contents.
    page = _Page(text.encode())
    banners = [t for t in page.find("img") if t.attrs.get("alt") == "D-Lib Magazine"]
    return (page.title() == "D-Lib Magazine (July 2001)" and len(banners) == 1
            and banners[0].attrs.get("src") == "images/banner_jul-aug01.gif")


def route(key, url):
    if key not in ROUTES:
        return None
    root = urlsplit(ROOTS[key])
    match = re.fullmatch(re.escape("https://"+root.netloc)+"(?:"+ROUTES[key][0]+")", url)
    if match and (key in SUBJECTS or key == "stanford"):
        if key == "stanford" and match[1][-2:] != match[2]:
            return None
        try:
            date(int(match[1]), int(match.groups()[-2]), int(match.groups()[-1]))
        except ValueError:
            return None
    return match


def check_index(key, text):
    if key == "ariadne":
        period_archive.check_index(text)
    if key == "lwn":
        weekly_archive.check_index(text)
    if key == "adminet":
        require(re.search(r"<title>\s*AdmiNet - What's New - Archive\s*</title>", text, re.I),
                "wrong AdmiNet index")
    if key == "arsvi":
        arsvi.check_index(text)
    if key == "birzeit":
        birzeit.check_index(text)
    if key in WEBBY:
        require(f'<option value="{ROOTS[key]}" selected>{WEBBY[key][0]}</option>' in text,
                "wrong Webby press archive")
    if key in ISSUES:
        require(_dlib_issue(key, text), "wrong D-Lib issue")
    if key == "tldp":
        require(re.search(r"v5\.38,\s+7 March 1999\b", text), "wrong HOWTO edition")
    if key == "ncsa":
        require(re.search(r"<title>Index of /realstuff/ncsa/whats_new-archive/1996/?</title>", text, re.I),
                "wrong Mosaic index")
    if key == "webwatch":
        require("UKOLN - WebWatch - Reports" in text and
                "UK Universities and Colleges institutional home pages" in text, "wrong WebWatch report")
    if key == "sparrow":
        require("Golden House-Sparrow" in text, "unrecognized award index")
    if key == "oxford":
        require("CTI Textual Studies" in text, "wrong Oxford collection")


def years(key, url, label, before, section):
    """Check each displayed edition against the actual observed issue link."""
    m = route(key, url)
    if not m:
        return ()
    path = urlsplit(url).path
    label = " ".join(label.split())
    if key == "adminet":
        year = (1900 if m[1].startswith("9") else 2000) + int(m[1])
        return (year,) if section == year and label == MONTHS[int(m[2])-1][:3] else ()
    if key == "ariadne":
        return period_archive.years(url, label)
    if key == "lwn":
        return weekly_archive.years(url, label)
    if key == "arsvi":
        return arsvi.years(url, label, before)
    if key == "birzeit":
        return birzeit.years(url, label)
    if key == "botany":
        year = 1900+int(m[2]) if m[2].startswith("9") else 2000+int(m[2])
        if label in MONTHS and label[:3].lower() == m[1] and section == year:
            return (year,)
        return ()
    if key in WEBBY:
        year, _, expected = WEBBY[key]
        return (year,) if label == expected else ()
    if key in DLIB:
        if url in _DLIB_IN_PRINT.values() and label == "In Print":
            return (DLIB[key],)
        return (DLIB[key],) if label.casefold() == "pointers in this column" else ()
    if key == "ncsa":
        if label == path.rsplit("/", 1)[1]:
            return (1996,)
    elif key == "sparrow":
        year = {"/sotdfile.htm":"1996", "/siteoday/sotdfile.htm":"1997"}.get(path, path[-8:-4])
        if label == year:
            return (int(year),)
    elif key == "labour":
        if re.search(r"websites of the week from 1996-1997,\s*$", before, re.I) and label == "click here":
            return (1996, 1997)
    elif key == "webwatch":
        if label == "Report":
            return (1997,)
    elif key == "tldp":
        if before == m[1]+".":
            return (1999,)
    elif key == "oxford":
        names = ("may", "june", "july", "aug", "sept", "oct", "nov", "dec")
        if label == MONTHS[4+names.index(m[1].split(".")[0])]+" '99":
            return (1999,)
    elif key == "gazette":
        if (isinstance(section, tuple) and section[0] == int(m[1]) and label == "News Bytes"
                and 1996 <= section[1] <= 2001):
            return (section[1],)
    elif key == "nadigest":
        stamp = re.fullmatch(r"Digest for (\w+), (\w+) ([0-9]{1,2}), 1999", label)
        if stamp and stamp[2] in MONTHS:
            try:
                day = date(1999, MONTHS.index(stamp[2])+1, int(stamp[3]))
            except ValueError:
                return ()
            if DAYS[day.weekday()] == stamp[1]:
                return (1999,)
    elif key in SUBJECTS or key == "stanford":
        day = date(int(m[1]), int(m.groups()[-2]), int(m.groups()[-1]))
        month = MONTHS[day.month-1]
        if key == "stanford":
            if label == f"{day.year} {month} {day.day}":
                return (day.year,)
        elif re.fullmatch(rf"The Scout Report for {SUBJECTS[key]} - {month} 0?{day.day},\s*{day.year}", label):
            return (day.year,)
    return ()
