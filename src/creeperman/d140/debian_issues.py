"""Discover dated Debian Weekly News issues from the publisher's annual index.

Each printed date belongs to a newsletter. The adjacent summary affects
retrieval order only and supplies no year evidence for an external site.
"""
from __future__ import annotations

from datetime import date
import hashlib
import re

from .common import require
from .publisher_directories import _MONTHS, _Page, _norm

_BASE = "https://chronicles.debian.org/www/News/weekly/"
ROOTS = {f"deb{year}": _BASE+f"{year}/" for year in (1999, 2000, 2001)}
_ISSUE = re.compile(re.escape(_BASE)+r"((?:1999|200[01])/(?:[1-9]|[1-4][0-9]|5[0-3]))/")
_DATE = re.compile(r"([0-9]{2}) ([A-Z][a-z]{2}) ([0-9]{4})")
_MONTH = {month[:3]: i for i, month in enumerate(_MONTHS, 1)}
_WEB = re.compile(
    r"\b(?:web[ -]?(?:sites?|pages?|portals?)|www|home ?pages?|"
    r"(?:web|online|software|package|site|project|resource|mirror)[ -]"
    r"(?:directories|directory|catalog(?:ue)?s?|lists?|listings?|index(?:es)?|guides?|databases?)|"
    r"(?:online|web)[ -](?:package|software) (?:lists?|guide|catalog(?:ue)?|archive)|"
    r"(?:list|directory|index) of (?:sites|websites|packages|software|mirrors)|"
    r"(?:database|catalog(?:ue)?|directory) (?:now )?online)\b", re.I)
_SOFTWARE = re.compile(
    r"\b(?:(?:software|package|FTP) (?:archives?|repositories|repository|mirrors?)|"
    r"new (?:FTP |mirror |package )?server for (?:packages|software|non-free)|"
    r"(?:packages|software) (?:now )?available (?:online|on the web))\b", re.I)


def issue(url):
    """Recognize the issue path, without deriving a date from an ordinal."""
    match = _ISSUE.fullmatch(url or "")
    return match[1] if match else None


def _date(label, year):
    match = _DATE.fullmatch(label)
    if match and match[2] in _MONTH and int(match[3]) == year:
        try:
            return date(year, _MONTH[match[2]], int(match[1]))
        except ValueError:
            pass
    return None


def _rank(summary):
    if _WEB.search(summary):
        return 3
    return 2 if _SOFTWARE.search(summary) else 1


def _rows(page, paragraph):
    # One date anchor and the summary through the next BR form a row.
    # Do not let an earlier issue inherit topics from a later one.
    start = paragraph.text_start
    row = []
    for tag in page.within(paragraph):
        if tag.tag != "br":
            row.append(tag)
            continue
        if len(row) == 1 and row[0].tag == "a":
            link = row[0]
            if link.end == tag.start and not _norm("".join(page.parts[start:link.text_start])):
                yield link, _norm("".join(page.parts[link.text_end:tag.text_start]))
        start = tag.text_end
        row = []


def candidates(key, body):
    require(key in ROOTS and isinstance(body, bytes), "expected Debian Weekly News index bytes")
    try:
        page = _Page(body)
    except UnicodeDecodeError:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    year = int(key[3:])
    title = f"Debian Weekly News - {year} Index"
    content = [div for div in page.find("div") if div.attrs.get("id") == "content"]
    headings = page.find("h1")
    require(page.title() == title and len(content) == len(headings) == 1 and page.text(headings[0]) == title
            and headings[0] in page.within(content[0]), "wrong Debian Weekly News index")
    if page.find("base"):
        return []
    root = ROOTS[key]
    found, conflicts = {}, set()
    for paragraph in page.find("p", content[0]):
        if paragraph.start < headings[0].end or page.find("p", paragraph):
            continue
        for link, summary in _rows(page, paragraph):
            href = link.attrs.get("href") or ""
            url = root+href
            label = page.text(link)
            stamp = _date(label, year)
            if not issue(url) or not stamp:
                continue
            if url in found and (found[url]["title"], found[url]["summary"]) != (label, summary):
                conflicts.add(url)
            found.setdefault(url, dict(url=url, year=year, years=[year], rank=_rank(summary),
                                       published=stamp.isoformat(), index=root, index_sha256=page.sha256,
                                       position=list(link.pos), title=label, href=href, summary=summary))
    return sorted((v for u, v in found.items() if u not in conflicts), key=lambda row: -row["rank"])
