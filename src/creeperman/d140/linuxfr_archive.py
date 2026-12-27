"""Walk LinuxFr's witnessed news archive from its oldest page toward 2001.

The date refers to the dispatch. Links in the dispatch remain undated.
"""
from datetime import date, datetime
import re

from ..core import YEARS, url_host
from .common import require
from .publisher_directories import _Page

_HOST = "https://linuxfr.org"
ROOT = _HOST + "/news/"
_PAGE = re.compile(r"/news\?page=([1-9][0-9]*)")
_ARTICLE = re.compile(r"/news/[A-Za-z0-9]+(?:-+[A-Za-z0-9]+)*")
_FEATURE = re.compile(
    r"\b(?:sites?|web|annuaires?|portails?|dossiers?|pr[ée]sentations?|comparatifs?|tests?|"
    r"critiques?|[ée]valuations?|s[ée]lections?|ressources?|liens?|guides?|revues?|webzines?)\b"
    r"|\b[a-z0-9][a-z0-9-]{0,62}\.(?:[a-z]{2}|org|net|com|edu|gov|mil|int|info|biz|museum|aero|coop|name)\b",
    re.I)
_MONTHS = "janvier février mars avril mai juin juillet août septembre octobre novembre décembre".split()


class _Archive(_Page):
    """Expose the pagination controls without accepting site navigation."""

    def __init__(self, body):
        self.closed = set()
        self.pagers = []
        super().__init__(body)

    def handle_starttag(self, tag, attrs):
        if (tag == "nav" and {"toolbox", "pagination"}.intersection((dict(attrs).get("class") or "").split())
                and not any(name == "article" for name, _ in self.stack)):
            super().handle_starttag("div", [(k, v) for k, v in attrs if (k, v) != ("role", "navigation")])
            item = self.stack[-1][1]
            self.stack[-1] = tag, item
            if item and item.has("pagination"):
                self.pagers.append(item)
        else:
            super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if self.stack and self.stack[-1][0] == tag and self.stack[-1][1]:
            self.closed.add(self.stack[-1][1].start)
        super().handle_endtag(tag)


def _continuations(page, number, *, expand=False):
    """Follow one pager's consecutive witnessed links. Never bridge two pagers."""
    seen, best = set(), []
    for nav in page.pagers:
        if nav.start not in page.closed:
            continue
        spans = page.find("span", nav)
        current = [page.text(t) for t in spans if t.has("current")]
        if current != [str(number)]:
            return []
        last = {a.start for s in spans if s.has("last") for a in page.find("a", s)}
        numbered, targets = {}, set()
        for a in page.find("a", nav):
            if a.start not in page.closed or "onclick" in a.attrs or "ping" in a.attrs:
                continue
            rel = a.attrs.get("rel")
            href = a.attrs.get("href") or ""
            label = page.text(a)
            if number == 1:
                # The live root labels its last link with span.last, without rel.
                if rel == "last" or (rel is None and a.start in last and label == "Dernier ›"):
                    targets.add(href)
            elif rel == "prev":
                if label.isdecimal() and label != str(number - 1):
                    return []
                targets.add(href)
            elif expand and rel is None and re.fullmatch(r"[1-9][0-9]*", label):
                if href == "/news?page=" + label:
                    numbered[label] = _HOST + href
        if not targets:
            continue
        seen.update(targets)
        if len(seen) != 1:
            return []
        href, = targets
        match = _PAGE.fullmatch(href)
        if not match or match[1] == "1" or (number > 1 and match[1] != str(number - 1)):
            return []
        chain = [_HOST + href]
        n = number - 2
        while n > 1 and str(n) in numbered:
            chain.append(numbered[str(n)])
            n -= 1
        if len(chain) > len(best):
            best = chain
    return best


def _rank(page, article, title):
    """Prioritize likely features, then external links outside the byline."""
    if _FEATURE.search(title):
        return 3
    header, = page.find("header", article)
    for body in page.find("div", article):
        if not body.has("entry-content") or body.start < header.end:
            continue
        for link in page.find("a", body):
            if link.start not in page.closed or "onclick" in link.attrs or "ping" in link.attrs:
                continue
            href = link.attrs.get("href") or ""
            try:
                host = url_host("https:" + href if href.startswith("//") else href)
            except (ValueError, UnicodeError):
                continue
            if host != "linuxfr.org" and not host.endswith(".linuxfr.org"):
                return 2
    return 1


def _entry(page, item):
    headers = page.find("header", item)
    if len(headers) != 1 or page.find("article", item) or item.start not in page.closed:
        return None
    header, = headers
    titles = [h for h in page.find("h1", header) if h.has("entry-title")]
    stamps = [t for s in page.find("span", header) if s.has("posted_by_spanblock")
              for t in page.find("time", s) if t.has("updated")]
    if len(titles) != 1 or len(stamps) != 1:
        return None
    links = page.find("a", titles[0])
    if len(links) != 1 or not page.text(links[0]):
        return None
    link, stamp = links[0], stamps[0]
    if not all(t.start in page.closed for t in (header, titles[0], link, stamp)):
        return None
    href = link.attrs.get("href") or ""
    iso = stamp.attrs.get("datetime") or ""
    if not _ARTICLE.fullmatch(href) or "onclick" in link.attrs or "ping" in link.attrs:
        return None
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[+-][0-9]{2}:[0-5][0-9]", iso):
        return None
    try:
        when = datetime.fromisoformat(iso)
    except ValueError:
        return None
    month = _MONTHS[when.month-1]
    if page.text(stamp) != f"le {when.day:02d} {month} {when.year} à {when:%H:%M}":
        return None
    return link, href, when.date()


def parse_with_neighbors(url, body):
    """Return issue candidates and witnessed index URLs, nearest first."""
    match = _PAGE.fullmatch(url.removeprefix(_HOST)) if url.startswith(_HOST + "/") else None
    require(url == ROOT or (match and int(match[1]) >= 2), "wrong LinuxFr archive URL")
    number = 1 if url == ROOT else int(match[1])
    page = _Archive(body)
    require(page.title() == "Les dépêches - LinuxFr.org" and not page.find("base"), "wrong LinuxFr archive")
    if number == 1:
        return [], _continuations(page, number)
    mains = [s for s in page.find("main") if s.attrs.get("id") == "contents"]
    require(len(mains) == 1, "missing LinuxFr dispatch list")
    items, conflicts, days = {}, set(), []
    complete = True
    for article in page.find("article", mains[0]):
        if not (article.has("news") and article.has("hentry")):
            continue
        entry = _entry(page, article)
        if not entry:
            complete = False
            continue
        link, href, day = entry
        days.append(day)
        if href in items and items[href]["published"] != day.isoformat():
            conflicts.add(href)
        title = page.text(link)
        items.setdefault(href, dict(url=_HOST + href, href=href, index=url, year=day.year,
                                   published=day.isoformat(), title=title, position=list(link.pos),
                                   rank=_rank(page, article, title), index_sha256=page.sha256))
    rows = [row for href, row in items.items() if row["year"] in YEARS and href not in conflicts]
    rows.sort(key=lambda row: -row["rank"])
    more = []
    boundary = date(max(YEARS), 12, 31)
    if days and max(days) <= boundary:
        latest = max(days)
        # Near the last year, project the span of a page only for scheduling.
        # Every actual article still needs its own two agreeing date fields.
        ordered = (complete and not conflicts and len(days) > 1 and min(days).year == latest.year
                   and all(a >= b for a, b in zip(days, days[1:])))
        more = _continuations(page, number, expand=latest.year < boundary.year or ordered)
        if latest.year == boundary.year and ordered:
            span = (latest - min(days)).days + 1
            more = more[:max(1, (boundary-latest).days // span)]
    return rows, more


def parse(url, body):
    """Return issue candidates and the single witnessed next index URL, if any."""
    rows, more = parse_with_neighbors(url, body)
    return rows, more[0] if more else None
