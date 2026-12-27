"""Dated issues from the IISc ENVIS and artnetweb newsletter indexes.

Dates describe the listed issue. Its outgoing references remain undated.
"""
from collections import Counter
from datetime import date
import re
from urllib.parse import urljoin

from ..core import YEARS
from .common import require
from .dated_archive import _ArchivePage
from .publisher_directories import _MONTHS

ROOTS = {
    "iisc": "https://wgbis.ces.iisc.ac.in/envis/document.html",
    "artnet": "https://artnetweb.com/newsletter/index.html",
}
HOPS = {name: 1 for name in ROOTS}
_TITLES = {"iisc": "Envis @ CES - DOCUMENTS", "artnet": "iolaINDEX"}
_MONTH = {s.lower(): i for i, s in enumerate(_MONTHS, 1)}
_ART = re.compile(r"(1|2|3|00)_(0?[1-9]|1[0-2])(?:-(0?[1-9]|1[0-2]))?\.html")
_VOLUMES = {"1": 1996, "2": 1997, "3": 1998, "00": 2000}

# ENVIS's numeric suffixes are document identifiers, not publication dates.
# Match the archive's different series to their own printed row formats.
_SERIES = (
    (r"(?:inf|wat)doc[0-9]{3,4}", "infowatch", r"InfoWatch "),
    (r"gradoc[0-9]{2,4}", "software", r"GRATIS - (?:#[0-9]+ )?"),
    (r"(?:(?:ww|winene|ene|windene|winen|win|eny|wee|vol)doc[0-9]{1,4}|wewdoc|doc49)",
     "energy", r"WIND ENERGY WEEKLY - #[0-9]+ Vol\.[0-9]+ "),
    (r"doc-windeng[0-9]+", "energy", r"AWEA - WIND ENERGY NEWS LETTER - "),
    (r"kendoc[0-9]{3,4}", "energy", r"Kenaf Online Newsletter - Vol\.[IVX]+ - #[0-9]+, "),
    (r"bundoc[0-9]{3,4}", "energy", r"Bioenergy Users Network \(BUN\) Newsletter : Vol\. [0-9.]+, "),
    (r"(?:env|val)doc[0-9]{3,4}", "valuation",
     r"Environ?mental (?:Damage )?Valuation & Cost Benefit News - (?:Vol\.[IVX]+ #[0-9]+ )?"),
    (r"(?:iah|new)doc[0-9]{3,4}", "environment", r"IAHS Newsletter - "),
    (r"doc42", "environment", r"International Update/Earthlink "),
    (r"susdoc[0-9]{3,4}", "environment", r"SUSTRAN FLASH #[0-9]+ : Profile of IFRTD - "),
    (r"jpadoc[0-9]{3,4}", "environment", r"JPAM Update - "),
    (r"(?:nes|news|newmay)doc[0-9]{2,4}", "environment",
     r"NESDA'S Monthly Newsletter - Issue #[0-9]+(?:-[0-9]+)? "),
)
_DATE = re.compile(r"(?:(?P<day>[0-9]{1,2}) )?(?P<month>[A-Za-z]+)(?:-(?P<end>[A-Za-z]+))? "
                   r"(?:(?P<us_day>[0-9]{1,2}), )?(?P<year>[0-9]{4})")


def _series(href):
    for path, series, prefix in _SERIES:
        if re.fullmatch(path + r"\.html", href):
            return series, prefix


def _art_issue(href):
    issue = _ART.fullmatch(href)
    if issue and (not issue[3] or int(issue[3]) > int(issue[2])):
        return issue


def category(name, url):
    if name not in ROOTS:
        return None
    base = urljoin(ROOTS[name], "./")
    if not url.startswith(base):
        return None
    href = url[len(base):]
    if name == "artnet" and _art_issue(href):
        return "net-art", "global"
    if name == "iisc" and (series := _series(href)):
        return series[0], "in"
    return None


def _year(text, *, exact_day=False):
    m = _DATE.fullmatch(text)
    if not m or (m["day"] and m["us_day"]) or (exact_day and not m["us_day"]):
        return None
    day = m["day"] or m["us_day"]
    month = _MONTH.get(m["month"].lower(), 0)
    if m["end"] and (day or _MONTH.get(m["end"].lower(), 0) <= month):
        return None
    try:
        published = date(int(m["year"]), month, int(day or 1))
    except ValueError:
        return None
    return published.year if published.year in YEARS else None


def _artnet(href, title):
    issue = _art_issue(href)
    if not issue:
        return None
    number, _, stamp = title.partition(" ")
    # The combined 3.04/5 issue is one witnessed URL, not two downloads.
    if number != href[:-5].replace("_", ".").replace("-", "/"):
        return None
    year = _year(stamp, exact_day=True)
    if year == _VOLUMES[issue[1]]:
        return year, 2


def _iisc(href, row):
    series = _series(href)
    if not series or not (prefix := re.match(series[1], row)):
        return None
    stamp = row[prefix.end():]
    if series[0] == "valuation":
        stamp = re.sub(r",Vol\.[IVX]+ #[0-9]+$", "", stamp)
    if year := _year(stamp):
        return year, 2 if series[0] in ("infowatch", "software") else 1


def parse(name, url, body):
    require(name in ROOTS and url == ROOTS[name], "wrong newsletter archive")
    page = _ArchivePage(body)
    require(page.title() == _TITLES[name] and not page.find("base"), "wrong newsletter index")
    links = page.find("a")
    # IISc often omits </li> and prints the date after </a>. The reader
    # starts a logical line on each li or br, independent of source wraps.
    rows = {tag.line for tag in page.find("li")}
    counts = Counter(tag.line for tag in links)
    found, conflicts = {}, set()
    for tag in links:
        if (tag.start not in page.closed or "ping" in tag.attrs or page.find("a", tag)
                or any(k.startswith("on") for k in tag.attrs)):
            continue
        href, title = tag.attrs.get("href") or "", page.text(tag)
        if not title:
            continue
        if name == "iisc":
            if tag.line not in rows or counts[tag.line] != 1:
                continue
            row = " ".join("".join(page.lines[tag.line]).split())
            if row != title and not row.startswith(title + " "):
                continue
            title = row
            edition = _iisc(href, title)
        else:
            edition = _artnet(href, title)
        if not edition:
            continue
        target = urljoin(url, href)
        item = dict(index=url, index_sha256=page.sha256, href=href, url=target, title=title,
                    position=list(tag.pos), year=edition[0], rank=edition[1])
        if found.setdefault(target, item)["title"] != title:
            conflicts.add(target)
    return [], sorted((v for k, v in found.items() if k not in conflicts), key=lambda r: -r["rank"])
