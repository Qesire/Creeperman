"""Discover dated newsletter issues on the issuing archive's own host.

Dates identify the carrier only. References in an issue remain undated leads.
No URL is assembled from a printed calendar or inferred issue number.
"""
from datetime import date
import hashlib
import re
from urllib.parse import urljoin, urlsplit

from ..core import YEARS
from ..source_pages import page_url
from .common import require
from .publisher_directories import _MONTHS, _Page

_MONTH = {label.lower(): i for i, month in enumerate(_MONTHS, 1) for label in (month, month[:3])}
_PUBLICATION = re.compile(r"\b(?:issues?|news(?:letters?)?|weekly|digest|bulletin|magazine|journal|ntk(?:now)?|need to know)\b", re.I)
_ARCHIVE = re.compile(r"\b(?:archives?|index|(?:back|past|previous) issues)\b", re.I)
_UNRELATED = re.compile(r"\b(?:error|404|not found|access denied|sign in|login|unavailable)\b", re.I)
_NOISE = re.compile(r"(?:^|[-_ /])(?:ads?|advert(?:s|ising|isement)?|sponsor(?:s|ed)?|tracking|track|click|"
                    r"redirect|affiliate|menu|nav|navigation|banner|sidebar|footer|pager|login|logout|private)"
                    r"(?:[-_ /]|$)", re.I)
_STAMP = re.compile(
    r"(?:(?:issue|newsletter|number|no\b\.?)\s*#?([0-9]+)?\s*[-:,]?\s*)?"
    r"(?:(?:([0-9]{1,2}) )?([a-z]+)(?:\s*[/–-]\s*([a-z]+))? (?:([0-9]{1,2}),? )?([0-9]{4})"
    r"|([0-9]{4})-([0-9]{2})-([0-9]{2})|([0-9]{2})/([0-9]{2})/([0-9]{2}|[0-9]{4}))"
    r"(?:[, –-]+(?:number|issue|no\b\.?)\s*#?([0-9]+))?", re.I)
_PATH = re.compile(
    r"/(?:[A-Za-z0-9_-]+/)*(199[6-9]|200[01])(?:[/-]([0-9]{2})(?:[/-]([0-9]{2}))?)?"
    r"(?:/([a-z][a-z0-9_-]*))?(?:/|\.s?html?)?", re.I)
_VOLUME_INDEX = re.compile(r"(/(?:[A-Za-z0-9_-]+/)+)([1-9][0-9]{0,2})/(?:index(?:\.html?|/)?|00)?", re.I)
_VOLUME_STAMP = re.compile(
    r"Volume ([1-9][0-9]{0,2}) Issue ([0-9]{1,4}) "
    r"\(([a-z]+) ([0-9]{1,2}) ([a-z]+) ([0-9]{4})\)", re.I)
_WEEKDAYS = "monday tuesday wednesday thursday friday saturday sunday".split()


class _ArchivePage(_Page):
    def __init__(self, raw):
        self.closed = set()
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError:
            super().__init__(raw.decode("latin1").encode())
            self.sha256 = hashlib.sha256(raw).hexdigest()
        else:
            super().__init__(raw)

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if (any(_NOISE.search(fields.get(k) or "") for k in ("class", "id", "role", "rel"))
                or re.search(r"visibility\s*:\s*hidden", fields.get("style") or "", re.I)):
            attrs = [*attrs, ("hidden", "")]
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag == "a" and self.stack and self.stack[-1][0] == tag:
            item = self.stack[-1][1]
            if item:
                self.closed.add(item.start)
        super().handle_endtag(tag)


def _published(label, path, host):
    """Check agreement with the URL at the printed calendar precision."""
    match = _STAMP.fullmatch(label.lower())
    if not match:
        return None
    before, d1, name, end, d2, yyyy, iso, mm, dd, day, month, short, after = match.groups()
    year, path_month, path_day, slug = path.groups()
    if (before and after) or (d1 and d2) or (end and (d1 or d2)):
        return None
    number = before or after
    if short:
        # DD/MM/YY is NTK's printed convention. The path supplies the century.
        if host != "www.ntk.net" or not path_day or not year.endswith(short):
            return None
        mm, dd = month, day
    elif (yyyy or iso) != year:
        return None
    start = _MONTH.get(name, 0) if name else int(mm)
    stop = _MONTH.get(end, 0) if end else start
    if not 1 <= start <= stop <= 12 or (path_month and not start <= int(path_month) <= stop):
        return None
    stamp = d1 or d2 or dd
    if path_day and (not stamp or int(path_day) != int(stamp)):
        return None
    if not path_day:
        # A year or month listing is not itself a dated issue.
        if not slug or not _PUBLICATION.search(slug.replace("_", " ")):
            return None
    elif slug and slug.lower() != "index":
        return None
    if host == "www.clir.org" and (not number or slug != "clir-issues-number-"+number or not path_month):
        return None
    if slug:
        ordinal = re.search(r"(?:issues?|number|no)[-_]?([0-9]+)$", slug, re.I)
        if ordinal and ordinal[1] != number:
            return None
    if stamp:
        try:
            return date(int(year), start, int(stamp)).isoformat()
        except ValueError:
            return None
    return f"{year}-{start:02d}" + (f"/{year}-{stop:02d}" if end else "")


def _volume(page, site, title):
    """Match the numbered archive to its displayed volume before reading issue dates."""
    match = _VOLUME_INDEX.fullmatch(site.path)
    if not match or not _PUBLICATION.search(title):
        return None
    volume = match[2]
    if not re.search(rf"\bVolume {volume} (?:Index|Archive)$", title, re.I):
        return None
    if any(n != volume for h in page.find("h1") for n in re.findall(r"Volume ([0-9]+)\b", page.text(h), re.I)):
        return None
    return match


def _volume_date(stamp, index, path):
    volume, number, weekday, day, month, year = stamp.groups()
    if volume != index[2] or not int(number) or int(year) not in YEARS:
        return None
    # Some publishers vary the case of the series name between the index
    # and its links. Preserve the exact linked path for the request.
    series = (index[1] + volume + "/" + number).lower()
    if path.lower() not in (series, series + "/", series + ".html", series + ".htm"):
        return None
    try:
        published = date(int(year), _MONTH.get(month.lower(), 0), int(day))
    except ValueError:
        return None
    expected = _WEEKDAYS[published.weekday()]
    if weekday.lower() in (expected, expected[:3]) or (weekday.lower() == "weds" and expected == "wednesday"):
        return published.isoformat()
    return None


_PRESS_FILE = re.compile(r"(?:pr|press|release)[_-]?(199[6-9]|200[01])([01][0-9])([0-3][0-9])\.html?", re.I)
_PRESS_DAY = re.compile(r",?\s*([0-9]{1,2}) ([A-Za-z]+) ([0-9]{4}|[0-9]{2})")


def _press_rows(base, page):
    """Check publisher dates in the same paragraph against a literal release filename."""
    if not re.search(r"/(?:news|press|releases)/", urlsplit(base).path, re.I):
        return []
    section, found, conflict = False, {}, set()
    for tag in page.tags:
        if tag.tag in ("h1", "h2", "h3", "h4", "p"):
            label = page.text(tag)
            if label.casefold() in ("press releases", "news releases"):
                section = True
                continue
            if tag.tag != "p":
                section = False
        if not section or tag.tag != "p":
            continue
        links = page.find("a", tag)
        if len(links) != 1 or page.find("p", tag):
            continue
        link, = links
        href, title = link.attrs.get("href") or "", page.text(link)
        stamp = _PRESS_FILE.fullmatch(href)
        if (not stamp or link.start not in page.closed or not title or not label.startswith(title)
                or "ping" in link.attrs or any(k.startswith("on") for k in link.attrs)):
            continue
        printed = _PRESS_DAY.fullmatch(label[len(title):])
        if not printed:
            continue
        target = urljoin(base, href)
        try:
            issued = date(*map(int, stamp.groups()))
        except ValueError:
            continue
        if (issued.day != int(printed[1]) or issued.month != _MONTH.get(printed[2].lower())
                or not stamp[1].endswith(printed[3])):
            conflict.add(target)
            continue
        found.setdefault(target, dict(url=target, year=issued.year, published=issued.isoformat(),
                                      rank=1, title=title, index=base, href=href,
                                      position=list(link.pos), index_sha256=page.sha256))
    return [item for url, item in found.items() if url not in conflict]


def candidates(base, body):
    require(isinstance(base, str) and isinstance(body, bytes), "expected dated archive and bytes")
    site = urlsplit(base)
    require(site.scheme == "https" and site.hostname and site.netloc == site.hostname and page_url(base)
            and not site.hostname.endswith((".local", ".internal", ".localhost", ".onion"))
            and not site.query and not site.fragment, "wrong archive origin")
    page = _ArchivePage(body)
    title = page.title()
    headings = " ".join(page.text(t) for t in page.tags if t.tag in ("h1", "h2"))
    subject = title + " " + headings
    ntk = site.hostname == "www.ntk.net" and re.search(r"\b(?:need to know|ntk(?:now)?)\b", title, re.I)
    if not title or _UNRELATED.search(title) or page.find("base"):
        return []
    if site.hostname == "www.clir.org" and not (re.search(r"\bclir\b", title, re.I)
                                                 and re.search(r"\bclir issues archive\b", headings, re.I)):
        return []
    if site.hostname == "www.ntk.net" and not ntk:
        return []
    extra = _press_rows(base, page)
    if not _PUBLICATION.search(subject) or not (_ARCHIVE.search(subject) or ntk):
        return extra
    volume = _volume(page, site, title) if site.hostname not in ("www.clir.org", "www.ntk.net") else None
    issues = {}
    found, conflicts = {row["url"]: row for row in extra}, set()
    section = None
    for tag in page.tags:
        if tag.tag in ("h1", "h2", "h3"):
            text = page.text(tag)
            section = text if re.fullmatch(r"[0-9]{4}", text) else None
        if (tag.tag != "a" or tag.start not in page.closed or "ping" in tag.attrs or page.find("a", tag)
                or any(name.startswith("on") for name in tag.attrs)):
            continue
        href = tag.attrs.get("href") or ""
        if (not re.fullmatch(r"(?:https?://[A-Za-z0-9.-]+/)?[a-zA-Z0-9_./-]+", href)
                or "//" in href.split("://")[-1] or ".." in href):
            continue
        target = urlsplit(urljoin(base, href))
        if target.netloc != site.netloc or _NOISE.search(target.path):
            continue
        label = page.text(tag)
        url = target._replace(scheme="https").geturl()
        if volume:
            stamp = _VOLUME_STAMP.fullmatch(label)
            if not stamp:
                continue
            published = _volume_date(stamp, volume, target.path)
            year = stamp[6]
            if published:
                first = issues.setdefault(int(stamp[2]), url)
                if first != url:
                    conflicts.update((first, url))
        else:
            path = _PATH.fullmatch(target.path)
            if not path or int(path[1]) not in YEARS or len(re.findall(r"\b(?:19|20)[0-9]{2}\b", target.path)) != 1:
                continue
            published = _published(label, path, site.hostname)
            year = path[1]
        if not published or (section and section != year):
            if volume or _STAMP.fullmatch(label):
                conflicts.add(url)
            continue
        if url in found and found[url]["published"] != published:
            conflicts.add(url)
        found.setdefault(url, dict(url=url, year=int(year), published=published, rank=1, title=label,
                                   index=base, href=href, position=list(tag.pos), index_sha256=page.sha256))
    return [item for url, item in found.items() if url not in conflicts]
