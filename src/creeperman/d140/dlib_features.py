"""Discover D-Lib's featured collections, resource profiles and In Brief columns.

The issuing month describes the magazine. These links are discovery leads
only: neither their titles nor eventual references date a target website.
"""
from __future__ import annotations

import hashlib
import re
from urllib.parse import urljoin

from .common import require
from .historical_indexes import check_index
from .issue_catalogs import DLIB, ISSUES, PAGES, IssueContents

FAMILY = "dlibfeature"

# The old feature column shares a path pattern with ordinary image credits.
# A visible editorial label is required on both generations of the column.
_FEATURES = {key: f"{number:02d}"+("image.html" if family == "dlib99" and number < 11
                                   else "featured-collection.html")
             for key, (family, number, _) in ISSUES.items()
             if (DLIB[family], number) >= (1999, 4)}

# Outside the recurring column, the same author may write about unrelated
# topics. Require the reviewed title *and* its link in that specific issue.
# These are recognition rules, never URLs to enqueue without an actual anchor.
_PROFILES = {
    ("dlib9806", "06thomas.html"): "Physical Review Online Archives (PROLA)",
    ("dlib9810", "10spence.html"): "National Library of Energy Science and Technology",
    ("dlib9811", "11halpern.html"): "A Computing Research Repository",
    ("dlib9903", "fife/03fife.html"): "The Mathematics Archives",
    ("dlib9903", "03ober.html"): "The California Digital Library",
    ("dlib9911", "11kurtz.html"): "The NASA ADS Abstract Service and the Distributed Astronomy Digital Library",
    ("dlib9912", "peters/12peters.html"): "The ERCIM Technical Reference Digital Library",
    ("dlib0009", "pearce/09pearce.html"): "Directories of Libraries and Related Organizations",
    ("dlib0011", "huxley/11huxley.html"): "Resource Guide for the Social Sciences",
    **{("dlib0109", f"suleman/09suleman-pt{part}.html"):
       f"Networked Digital Library of Theses and Dissertations: Bridging the Gaps for Global Access - Part {part}"
       for part in (1, 2)},
}
_BRIEFS = {key: f"{number:02d}inbrief.html" for key, (family, number, _) in ISSUES.items()
           if family in ("dlib00", "dlib01") or family == "dlib99" and number in (9, 11, 12)}
_ISSUE_KEYS = {urljoin(PAGES[key], href): key for key, href in (*_FEATURES.items(), *_PROFILES, *_BRIEFS.items())}


def issue(url):
    """Recognize a permitted original path without granting a website year."""
    key = _ISSUE_KEYS.get(url)
    if key:
        family, number, _ = ISSUES[key]
        return f"{DLIB[family]}-{number:02d}"


def _brief_start(page, key):
    """Locate the lead story under the issue's column banner, not its navigation icon."""
    if key not in _BRIEFS:
        return None
    family, number, _ = ISSUES[key]
    if (DLIB[family], number) < (2000, 9):
        banner, layout = "images/in-brief-short.gif", ["tr", "td", "p", "a"]
    else:
        banner, layout = "images/inbrief-label00.gif", ["br", "strong", "a"]
    marks = [tag for tag in page.find("img") if tag.attrs.get("src") == banner
             and (tag.attrs.get("alt") or "").casefold() == "in brief"]
    if len(marks) == 1:
        start = marks[0].end
        block = page.tags[start:start+len(layout)]
        if [tag.tag for tag in block] == layout:
            return block[-1].start
    return None


def candidates(key, body):
    require(key in ISSUES and isinstance(body, bytes), "expected D-Lib monthly contents bytes")
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("latin1")
    check_index(key, text)
    page = IssueContents(text.encode())
    family, _, month = ISSUES[key]
    year = DLIB[family]
    period = f"{month} {year}"
    expected = f"D-Lib Magazine ({period})"
    # Ambiguous titles suppress only this supplementary route. Existing
    # Pointers discovery performs its own historical index validation.
    if (page.title().casefold() != expected.casefold()
            and not (key == "dlib0107" and page.title() == "D-Lib Magazine (July 2001)")):
        return []
    if any("href" in base.attrs for base in page.find("base")):
        return []
    digest = hashlib.sha256(body).hexdigest()
    found = {}
    brief = _brief_start(page, key)
    for anchor in page.find("a"):
        href = anchor.attrs.get("href")
        title = page.text(anchor)
        if not href or not title or anchor.start not in page.closed or page.find("a", anchor):
            continue
        if href == _FEATURES.get(key) and title.casefold() == "featured collection":
            rank = 3
        elif title == _PROFILES.get((key, href)):
            rank = 2
        elif (anchor.start == brief and href.partition("#")[0] == _BRIEFS[key]
              and ("#" not in href or re.fullmatch(r"[A-Z][A-Z0-9]*", href.partition("#")[2]))):
            # One original contains multiple reports. Retain the exact
            # subsection witness while dispatching only the parent document.
            rank = 1
        else:
            continue
        url = urljoin(PAGES[key], href.partition("#")[0])
        if url not in found:
            found[url] = dict(origin_family=FAMILY, key=key, index=PAGES[key], index_sha256=digest,
                              position=list(anchor.pos), href=href, title=title, url=url, rank=rank,
                              edition=issue(url), period=period, years=[year])
    return sorted(found.values(), key=lambda item: -item["rank"])
