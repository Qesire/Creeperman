"""Discover Great Sites for Teaching. Verify each dated listing independently."""
from __future__ import annotations

from datetime import date
import re

from .common import require
from .publisher_directories import _entry, _ERROR, _Page, _norm

RECIPE = "edu-great-sites-v1"

_ORIGIN = "https://www.educationworld.com"
_HOME = _ORIGIN+"/a_sites/"
CATALOGS = {"edusites": _HOME, "edusitearchive": _HOME+"archives/"}
PAGES = {"edusiteall": _HOME+"archives/all.shtml"}
_ARTICLE = re.compile(re.escape(_HOME)+r"sites([0-9]{3})\.shtml")
_DATE = re.compile(r"([0-9]{2})/([0-9]{2})/(200[01])")
_SERIES = re.compile(r"Great Sites for Teaching About\s*(?:\.\.\.|:)?\s*", re.I)
_EDITED = re.compile(r"\b(?:updated|revised|republished|originally published)\b", re.I)


def issue(url):
    """Return the article identifier, never a year inferred from its serial."""
    match = _ARTICLE.fullmatch(url or "")
    # The archive has no 003, and links to other series in place of 062 and 070.
    if match and 1 <= int(match[1]) <= 91 and match[1] not in ("003", "062", "070"):
        return match[1]
    return None


def _date(text):
    m = _DATE.fullmatch(text)
    if m:
        try:
            return date(int(m[3]), int(m[1]), int(m[2]))
        except ValueError:
            pass
    return None


def children(key, text):
    require(key in CATALOGS, "unknown Great Sites catalog")
    page = _Page(text.encode("utf-8"))
    if key == "edusites":
        require(page.title() == "Great Sites for Teaching | Education World", "wrong Great Sites catalog")
        for p in page.find("p"):
            links = page.find("a", p)
            if (page.text(p) == "OTHER RECENT ARTICLES" and len(links) == 1
                    and links[0].attrs.get("href") == "/a_sites/archives/" and page.find("img", links[0])):
                return {"edusitearchive"}
    else:
        require(page.title() == "Archives | Education World", "wrong Great Sites archive")
        for link in page.find("a"):
            if (link.attrs.get("href") == "/a_sites/archives/all.shtml"
                    and page.text(link) == "View ALL Great Sites for Teaching Articles by Date"):
                return {"edusiteall"}
    return set()


def candidates(key, body):
    """Only pair a visible article with its own printed calendar date."""
    require(key in PAGES, "unknown Great Sites index")
    page = _Page(body)
    headings = [t for t in page.find("center") if page.text(t).replace(" ", "") == "ARTICLESBYDATE"]
    require(page.title() == "Articles by Date | Education World" and len(headings) == 1
            and any(t.end <= headings[0].start and t.attrs.get("href") == "/a_sites/"
                    and page.text(t) == "Great Sites for Teaching" for t in page.find("a")),
            "wrong Great Sites index")
    listing = next((t for t in page.tags[headings[0].end:] if t.tag == "ul"), None)
    if listing is None:
        return []
    found, conflicts = {}, set()
    for item in page.find("li", listing):
        links, stamps = page.find("a", item), page.find("i", item)
        if len(links) != 1 or len(stamps) != 1:
            continue
        link, stamp = links[0], stamps[0]
        href, title = link.attrs.get("href"), page.text(link)
        url = _ORIGIN+(href or "")
        if (not issue(url) or not title or link.end > stamp.start
                or _norm("".join(page.parts[item.text_start:link.text_start]))
                or _norm("".join(page.parts[link.text_end:stamp.text_start])) != "--"
                or _norm("".join(page.parts[stamp.text_end:item.text_end]))):
            continue
        published = _date(page.text(stamp))
        if not published:
            continue
        if url in found and (found[url]["title"], found[url]["published"]) != (title, published.isoformat()):
            conflicts.add(url)
        found.setdefault(url, dict(url=url, rank=2, year=published.year, years=[published.year],
                                   published=published.isoformat(), index=PAGES[key], index_sha256=page.sha256,
                                   position=list(link.pos), title=title, href=href))
    return [row for url, row in found.items() if url not in conflicts]


class _Review(_Page):
    """Keep explicit closures distinct from HTML repaired at a boundary or EOF."""

    def __init__(self, body):
        self.closed = set()
        super().__init__(body)

    def handle_endtag(self, tag):
        if self.stack and self.stack[-1][0] == tag and (node := self.stack[-1][1]):
            self.closed.add(node.start)
        super().handle_endtag(tag)


def _subject(label):
    prefix = _SERIES.match(label)
    return (label[prefix.end():] if prefix else label).casefold()


def _edition(page, body):
    headings = page.find("h2", body)
    lists = page.find("ol", body)
    sources = [t for t in page.find("p", body) if "Copyright" in page.text(t)]
    stamps = [t for t in page.within(body)
              if (t.tag == "center" or t.tag == "div" and t.attrs.get("align") == "center")
              and _DATE.fullmatch(page.text(t))]
    if not (len(headings) == len(lists) == len(sources) == len(stamps) == 1):
        return None
    heading, listing, source, stamp = headings[0], lists[0], sources[0], stamps[0]
    if (not heading.end <= listing.start < listing.end <= source.start < source.end <= stamp.start
            or not all(t.start in page.closed for t in (body, heading, listing, source, stamp))):
        return None
    day = _date(page.text(stamp))
    if (not day or not page.text(source).endswith(f"Education World® Copyright © {day.year} Education World")
            or page.find("a", source) or page.find("a", stamp)):
        return None
    title = page.title()
    name = page.text(heading)
    lead = _norm("".join(page.parts[body.text_start:listing.text_start]))
    footer = _norm("".join(page.parts[listing.text_end:body.text_end]))
    introduced = any(t.tag == "i" and _SERIES.search(page.text(t)) for t in page.tags[heading.end:listing.start])
    if (not title.endswith(" | Education World") or not name or _ERROR.fullmatch(name)
            or not _subject(name) or _subject(name) != _subject(title.removesuffix(" | Education World"))
            or not (introduced or _SERIES.match(name) or _SERIES.match(title))
            or re.findall(r"[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}", footer) != [page.text(stamp)]
            or _EDITED.search(lead+" "+footer)):
        return None
    return listing, source, stamp, day


def _selection(page, item):
    links = page.find("a", item)
    if len(links) < 2:
        return None
    name, link = links[:2]
    label, printed = page.text(name), page.text(link)
    # Some title hrefs end in HTML spaces. The independent printed address
    # and its own native href must still agree exactly.
    if (not label or _ERROR.fullmatch(label) or not printed or not printed.isascii()
            or printed != link.attrs.get("href") or printed != (name.attrs.get("href") or "").rstrip(" ")
            or re.search(r"[\x00-\x20\x7f]", printed) or re.match(r"https?://[^/?#]*@", printed, re.I)
            or not all(t.start in page.closed for t in (item, name, link))
            or _norm("".join(page.parts[item.text_start:name.text_start]))
            or _norm("".join(page.parts[name.text_end:link.text_start]))
            or _norm("".join(page.lines[link.line])) != printed or _EDITED.search(page.text(item))):
        return None
    # Only the title and standalone URL at the start of an ordered item.
    fields = [t.tag for t in page.tags[item.start+1:link.end+1]]
    if fields not in (["a", "b", "br", "b", "a", "br"], ["a", "strong", "br", "strong", "a", "br"]):
        return None
    return name, link


def entries(url, body):
    """Propose the printed URL of each named recommendation, never narrative links."""
    require(isinstance(body, bytes), "Great Sites needs original bytes")
    serial = issue(url)
    # Archive and body disagree on these publication dates, even though
    # their years match (June 20/26 and July 5/4, respectively).
    if not serial or serial in ("026", "029"):
        return []
    try:
        page = _Review(body)
    except UnicodeDecodeError:
        return []
    canonical = [t.attrs.get("href") for t in page.find("link") if t.attrs.get("rel") == "canonical"]
    bodies = [t for t in page.tags if t.has("field-name-body")]
    if canonical != [url] or len(bodies) != 1:
        return []
    edition = _edition(page, bodies[0])
    if not edition:
        return []
    listing, source, stamp, day = edition
    results = []
    for item in page.find("li", listing):
        pair = _selection(page, item)
        if not pair:
            continue
        name, link = pair
        row = _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(), issue=page.title(),
                     listing=page.text(name), displayed_url=page.text(link), date_location=stamp.at,
                     date_basis=f"article date {stamp.at} {page.text(stamp)}, copyright {source.at} {day.year}",
                     entry_location=f"ol {listing.at}, li {item.at}, title {name.at}, displayed a[href] {link.at}")
        if row and not ("."+row["selector"]["hostname"]).endswith(".educationworld.com"):
            results.append(row)
    return results
