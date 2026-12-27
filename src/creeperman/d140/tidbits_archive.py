"""Weekly table of contents -> same-day articles. Dates describe the issue only."""
from datetime import datetime
import re

from ..core import YEARS
from .common import require
from .crln_archive import _JournalPage, _href
from .publisher_directories import _MONTHS

_BASE = "https://tidbits.com/issues/"
ROOT = _BASE + "page/91/"
_ARCHIVE = re.compile(re.escape(_BASE) + r"page/([1-9][0-9]*)/")
_ISSUE = re.compile(re.escape(_BASE) + r"([1-9][0-9]*)/")


class _Contents(_JournalPage):
    def handle_starttag(self, tag, attrs):
        # Only the archive pager needs navigation links.
        if tag == "nav" and "c-pagination" in (dict(attrs).get("class") or "").split():
            tag = "_pager"
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag == "nav" and self.stack and self.stack[-1][0] == "_pager":
            tag = "_pager"
        super().handle_endtag(tag)


def _title(page, header):
    if header.start not in page.closed:
        return
    heading, stamp = page.single("h1", header), page.single("time", header)
    link = heading and page.single("a", heading)
    if not stamp or not _href(link) or not page.text(link):
        return
    try:
        # Retain the publisher's local day even when the UTC day differs.
        day = datetime.fromisoformat(stamp.attrs.get("datetime") or "").date()
    except ValueError:
        return
    label = page.text(stamp)
    if label and label != f"{day.day} {_MONTHS[day.month-1]} {day.year}":
        return
    return link, day


def _edition(page, link, day):
    href = link.attrs.get("href") or ""
    match = _ISSUE.fullmatch(href)
    if match:
        label = f"TidBITS#{match[1]}/{day.day:02}-{_MONTHS[day.month-1][:3]}-{day.year % 100:02}"
        if page.text(link) == label:
            return href


def parse(url, body):
    page = _Contents(body)
    archive = _ARCHIVE.fullmatch(url)
    require(archive or _ISSUE.fullmatch(url), "unknown weekly index")
    canonical = [t.attrs.get("href") for t in page.find("link") if t.attrs.get("rel") == "canonical"]
    require(not page.find("base") and (not canonical or canonical == [url]), "wrong weekly page")
    rows = [(h, _title(page, h)) for h in page.find("header")]
    if archive:
        current = int(archive[1])
        dated = [(href, row[1].year) for h, row in rows if h.has("c-teaser__header") and row
                 and (href := _edition(page, *row))]
        editions = [href for href, year in dated if year in YEARS]
        require(editions, "no target weekly issues")
        # Stop at a witnessed boundary, not the first occurrence of a
        # target year. A single year occupies several archive pages.
        directions = {}
        if max(year for _, year in dated) <= max(YEARS):
            directions["Newer"] = current - 1
        if min(year for _, year in dated) >= min(YEARS):
            directions["Older"] = current + 1
        for pager in page.find("_pager"):
            if pager.start not in page.closed:
                continue
            for link in page.find("a", pager):
                href = _href(link)
                target = directions.get(page.text(link))
                if target and link.start in page.closed and href == f"{_BASE}page/{target}/":
                    editions.append(href)
        return list(dict.fromkeys(editions)), []
    issue = [row[1] for h, row in rows if h.has("c-post__header") and row
             and row[1].year in YEARS and _edition(page, *row) == url]
    require(len(issue) == 1, "unverified weekly issue")
    day = issue[0]
    path = re.compile(r"https://tidbits\.com/" + day.strftime("%Y/%m/%d") + r"/[a-z0-9][a-z0-9-]*/")
    articles = {}
    for header, row in rows:
        if not row or not header.has("c-teaser__header") or row[1] != day:
            continue
        link = row[0]
        href = link.attrs.get("href") or ""
        if path.fullmatch(href):
            title = page.text(link)
            topical = re.search(r"\b(?:web|sites?|online|internet|search|directory|resources)\b", title, re.I)
            articles[href] = dict(url=href, href=href, year=day.year, published=day.isoformat(),
                                  title=title, index=url, index_sha256=page.sha256, position=list(link.pos),
                                  rank=2 if topical else 1)
    return [], sorted(articles.values(), key=lambda r: -r["rank"])
