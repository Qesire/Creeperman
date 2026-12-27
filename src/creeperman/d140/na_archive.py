"""Select NA-Digest issues whose own contents mention an online resource.

The displayed date identifies the digest, never a website mentioned by it.
1999 has an existing, independent discovery route.
"""
from __future__ import annotations

from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _MONTHS, _Page, _norm

_ORIGIN = "https://na-digest.coecis.cornell.edu"
_ROOT = _ORIGIN+"/na-digest-html/"
CATALOGS = {"naarchive": _ROOT}
PAGES = {f"na{year}": _ROOT+f"{year%100:02d}/index.html" for year in (1996, 1997, 1998, 2000, 2001)}
_ISSUE = re.compile(re.escape(_ROOT)+r"(9[6-8]|0[01])/(v\1n(?:0[1-9]|[1-4][0-9]|5[0-3]))\.html")
_STAMP = re.compile(r"Digest for ([A-Za-z]+), ([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})")
_DAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
# Both August No. 31 indexes contain the same misspelling. Keep the printed
# label in the provenance and accept it only for these specific issues.
_AUGUST = {"v98n31": "Digest for Saturday, Auguest 22, 1998",
           "v01n31": "Digest for Friday, Auguest 24, 2001"}
_EXCLUDE = re.compile(r"^(?:Re:|Contents[, :]|New Books?\b|Request for\b|Subscribe,|Call for\b|"
                      r"Conference (?:on|in)\b|Workshop (?:on|in)\b|Session (?:on|in)\b)", re.I)
_DIRECTORY = re.compile(
    r"\b(?:(?:Web|WWW|Internet|Online|Electronic|Software|Resource)[ -](?:Resource Site|Portal|Directory|"
    r"Links?|Search Engine|Resource Guide|Software Guide|Catalog(?:ue)?)|Open Directory Project|"
    r"Directory of (?:Web|Internet|Online|Software)|Links to Articles|Electronic References on|"
    r"Math Software Guide|NEOS Guide to Optimization Software|"
    r"Survey of Freely Available [\w -]+ Software|(?:Job Listings|Academic Conferences) on (?:the )?(?:Internet|Web))\b",
    re.I)
_RESOURCE = re.compile(
    r"\b(?:Web[ -]?(?:Pages?|Sites?)|WWW (?:Pages?|Sites?)|Home ?Page|FTP Site|"
    r"Computing Research Repository|Software Repository|Video Archive|Polynomial Archive|Annealing Archive|"
    r"(?:Web|On[- ]?Line) (?:Course|Database|Optimization System)|WWW Server for Preprints|"
    r"University of [\w -]+ on the Web|"
    r"(?:Course|Guide available) (?:in|on) (?:the )?Web|NEOS Server|Optimization Online)\b", re.I)


def issue(url):
    match = _ISSUE.fullmatch(url or "")
    return match[2] if match else None


def children(key, text):
    require(key in CATALOGS, "unknown NA-Digest archive")
    page = _Page(text.encode())
    headings = [h for h in page.find("h2") if page.text(h) == "Archived issues ordered by year"]
    require(page.title() == "NA Digest" and len(headings) == 1, "wrong NA-Digest archive")
    start = headings[0].end
    if start >= len(page.tags) or page.tags[start].tag != "ul" or page.find("base"):
        return set()
    result = set()
    for link in page.find("a", page.tags[start]):
        label = page.text(link)
        child = "na"+label.removeprefix("Digest from ")
        if (child in PAGES and label == "Digest from "+child[2:]
                and link.attrs.get("href") == PAGES[child].removeprefix(_ROOT)):
            result.add(child)
    return result


def _date(label, year, serial):
    if label == _AUGUST.get(serial):
        label = label.replace("Auguest", "August")
    match = _STAMP.fullmatch(label)
    if not match or int(match[4]) != year or match[2] not in _MONTHS:
        return None
    try:
        stamp = date(year, _MONTHS.index(match[2])+1, int(match[3]))
    except ValueError:
        return None
    return stamp if match[1] == _DAYS[stamp.weekday()] else None


class _Index(_Page):
    def __init__(self, body):
        self.closed = set()
        super().__init__(body)

    def handle_endtag(self, tag):
        if tag in ("a", "h4", "pre") and self.stack and self.stack[-1][0] == tag:
            item = self.stack[-1][1]
            if item:
                self.closed.add(item.start)
        super().handle_endtag(tag)


def _topics(page, link):
    # These indexes use open paragraphs between the date, the "In this
    # digest" heading and the plain-text table of contents. Never search
    # past another issue heading to supply subjects for this one.
    tags = page.tags[link.start:link.start+6]
    if [t.tag for t in tags] != ["a", "h4", "p", "h4", "p", "pre"]:
        return {}
    _, stamp, gap, heading, _, block = tags
    if (link.end != gap.start or page.text(stamp) != page.text(link) or page.within(block)
            or not all(t.start in page.closed for t in (link, stamp, heading, block))
            or page.text(heading) != "In this digest:"
            or _norm("".join(page.parts[link.text_end:block.text_start])) != "In this digest:"):
        return {}
    # One repeated No. 19 entry in 1997 explicitly lacks a topic list.
    # It cannot contradict or supply the other occurrence's actual topics.
    if page.text(block) == "Subject headings not available for this article.":
        return None
    subjects = {}
    for line in "".join(page.parts[block.text_start:block.text_end]).splitlines():
        subject = _norm(line)
        if not subject or _EXCLUDE.search(subject):
            continue
        if _DIRECTORY.search(subject):
            subjects[subject] = 3
        elif _RESOURCE.search(subject):
            subjects[subject] = 2
    return subjects


def candidates(key, body):
    require(key in PAGES and isinstance(body, bytes), "expected NA-Digest yearly index bytes")
    try:
        page = _Index(body)
    except UnicodeDecodeError:
        page = _Index(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    year = int(key[2:])
    title = f"NA-Digest index for {year}"
    headings = page.find("h2")
    require(page.title() == title and len(headings) == 1 and page.text(headings[0]) == title,
            "wrong NA-Digest yearly index")
    if page.find("base"):
        return []
    found, dates, headings_seen, conflicts = {}, {}, {}, set()
    for link in page.find("a"):
        href = link.attrs.get("href") or ""
        url = _ORIGIN+href
        serial = issue(url)
        if link.start < headings[0].end or not serial or not url.startswith(PAGES[key].removesuffix("index.html")):
            continue
        label = page.text(link)
        published = _date(label, year, serial)
        subjects = _topics(page, link)
        if dates.setdefault(url, published) != published:
            conflicts.add(url)
        if subjects is not None and headings_seen.setdefault(url, subjects) != subjects:
            conflicts.add(url)
        if not published or not subjects:
            continue
        found.setdefault(url, dict(url=url, year=year, years=[year], rank=max(subjects.values()),
                                   subjects=list(subjects), published=published.isoformat(),
                                   index=PAGES[key], index_sha256=page.sha256,
                                   position=list(link.pos), title=label, href=href))
    return sorted((v for u, v in found.items() if u not in conflicts), key=lambda row: -row["rank"])
