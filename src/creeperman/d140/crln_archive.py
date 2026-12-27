"""Witnessed issues of College & Research Libraries News, not dates for cited sites."""
from datetime import date
import re

from ..core import YEARS
from .common import require
from .publisher_directories import _Page

_JOURNAL = "https://crln.acrl.org/index.php/crlnews"
ROOT = _JOURNAL + "/issue/archive"
_ARCHIVE = re.compile(re.escape(ROOT) + r"(?:/([1-9][0-9]*))?")
_ISSUE = re.compile(re.escape(_JOURNAL) + r"/issue/view/[1-9][0-9]*")
_ARTICLE = re.compile(re.escape(_JOURNAL) + r"/article/view/([1-9][0-9]*)")
_VIEW = re.compile(_ARTICLE.pattern + r"/([1-9][0-9]*)")
_DOWNLOAD = re.compile(re.escape(_JOURNAL) + r"/article/download/([1-9][0-9]*)/([1-9][0-9]*)\?inline=1")
# The 1996–97 contents use both orders, before the regular column label.
_COLUMN = re.compile(r"Internet resources?: .+|Internet resources (?:for|on|in) .+"
                     r"|.+ resources on the Internet|.+: Internet resources", re.I)
_SERIES = re.compile(r"Vol\. ([1-9][0-9]{0,2}) No\. ([1-9]|1[01]) \(([0-9]{4})\)")
_MONTHS = "January February March April May June July/August September October November December".split()
_NAME = "College & Research Libraries News"


class _JournalPage(_Page):
    """Require explicit ends for evidence fields, even when a response is cut short."""
    def __init__(self, body):
        self.closed = set()
        self.frames = 0
        super().__init__(body)

    def handle_starttag(self, tag, attrs):
        if tag == "iframe":
            self.frames += 1
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if self.stack and self.stack[-1][0] == tag and self.stack[-1][1]:
            self.closed.add(self.stack[-1][1].start)
        super().handle_endtag(tag)

    def single(self, tag, parent, token=None):
        found = [t for t in self.find(tag, parent) if token is None or t.has(token)]
        if len(found) == 1 and found[0].start in self.closed:
            return found[0]
        return None


def _href(link):
    if link and "onclick" not in link.attrs and "ping" not in link.attrs:
        return link.attrs.get("href") or ""
    return ""


def _edition(series, month):
    # One annual volume, with a single July/August number.
    match = _SERIES.fullmatch(series)
    if not match:
        return None
    volume, number, year = map(int, match.groups())
    if volume + 1939 != year or month.replace("July/ August", "July/August") != _MONTHS[number - 1]:
        return None
    published = f"{year}-07/{year}-08" if number == 7 else f"{year}-{number + (number > 7):02d}"
    return dict(volume=volume, number=number, year=year, published=published)


def _summary(page, row, year, index):
    item = page.single("div", row, "obj_issue_summary")
    heading = item and page.single("h2", item)
    if not heading:
        return None
    title = page.single("a", heading, "title")
    series = page.single("div", heading, "series")
    href = _href(title)
    if not series or not _ISSUE.fullmatch(href):
        return None
    covers = [a for a in page.find("a", item) if a.has("cover")]
    if covers and (len(covers) != 1 or _href(covers[0]) != href):
        return None
    month = page.text(title)
    edition = _edition(page.text(series), month)
    if not edition or edition["year"] != year:
        return None
    return dict(url=href, href=href, index=index, title=month, position=list(title.pos),
                index_sha256=page.sha256, rank=1, **edition)


def _next(page, archive, listing, number):
    pager = page.single("div", archive, "cmp_pagination")
    if not pager or pager.start < listing.end:
        return None
    current = page.single("span", pager, "current")
    link = page.single("a", pager, "next")
    if not current or not link or page.text(link) != "Next":
        return None
    counts = re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*) of ([1-9][0-9]*)", page.text(current))
    if not counts:
        return None
    first, last, total = map(int, counts.groups())
    if not first <= last < total or first != 1 + (number - 1) * (last - first + 1):
        return None
    href = _href(link)
    target = _ARCHIVE.fullmatch(href)
    if target and target[1] == str(number + 1):
        return href
    return None


def parse_archive(url, body):
    """Read one archive page and its explicit next link, stopping at January 1996."""
    match = _ARCHIVE.fullmatch(url)
    require(match and match[1] != "1", "wrong C&RL News archive URL")
    number = int(match[1] or 1)
    page = _JournalPage(body)
    expected = "Archives" if number == 1 else f"Archives - Page {number}"
    archive = page.single("div", None, "page_issue_archive")
    require(archive and not page.find("base") and page.title() == expected + " | " + _NAME,
            "wrong C&RL News archive")
    heading = page.single("h1", archive)
    listing = page.single("ul", archive, "issues_archive")
    require(heading and page.text(heading) == expected and listing, "wrong C&RL News page or list")
    year = None
    seen, slots, conflicts = {}, {}, set()
    end = listing.start
    for row in page.find("li", listing):
        if row.start < end:
            continue
        end = row.end
        if row.has("ala_archive_year"):
            stamp = page.single("h2", row)
            label = page.text(stamp) if stamp and row.start in page.closed else ""
            year = int(label) if re.fullmatch("[0-9]{4}", label) else None
        elif year and row.start in page.closed:
            item = _summary(page, row, year, url)
            if not item:
                continue
            slot, href = (item["year"], item["number"]), item["href"]
            previous = seen.setdefault(href, item)
            other = slots.setdefault(slot, href)
            if previous["published"] != item["published"] or other != href:
                conflicts.update((href, other))
    valid = [row for href, row in seen.items() if href not in conflicts]
    oldest = min(((r["year"], r["number"]) for r in valid), default=None)
    more = _next(page, archive, listing, number) if oldest and oldest > (min(YEARS), 1) else None
    return [row for row in valid if row["year"] in YEARS], more


def _issue_header(page, issue):
    series = "Vol. {volume} No. {number} ({year})".format(**issue)
    edition = _edition(series, issue["title"])
    require(edition and edition["year"] in YEARS and all(issue[k] == v for k, v in edition.items())
            and _ISSUE.fullmatch(issue["url"]) and issue["href"] == issue["url"], "invalid C&RL News issue")
    expected = series + ": " + issue["title"]
    container = page.single("div", None, "page_issue")
    heading = container and page.single("h1", container)
    require(heading and page.text(heading) == expected and page.title() == expected + " | " + _NAME
            and not page.find("base"), "wrong C&RL News issue title")
    toc = page.single("div", container, "obj_issue_toc")
    head = toc and page.single("div", toc, "heading")
    require(head and _href(page.single("a", head, "cover")) == issue["url"], "wrong C&RL News cover")
    published = page.single("div", head, "published")
    value = published and page.single("span", published, "value")
    require(value and page.text(published) == "Published: " + page.text(value), "missing C&RL News date")
    day = date.fromisoformat(page.text(value))
    # OJS sometimes labels digitisation with a date decades after the printed
    # issue. It stays separate from the issue date and cannot date a website.
    require(day.isoformat() == page.text(value) and day.strftime("%Y-%m") >= issue["published"][:7],
            "wrong C&RL News date")
    return toc, day.isoformat()


def _article(page, item, ordinal, issue, day):
    heading = page.single("h3", item, "title")
    article = heading and page.single("a", heading)
    match = _ARTICLE.fullmatch(_href(article))
    if not match or not _COLUMN.fullmatch(page.text(article)):
        return None
    label = "article-" + match[1]
    if article.attrs.get("id") != label or page.text(heading) != page.text(article):
        return None
    meta = page.single("div", item, "meta")
    pages = meta and page.single("div", meta, "pages")
    span = pages and re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*)", page.text(pages))
    if not span or int(span[1]) > int(span[2]):
        return None
    galleys = page.single("ul", item, "galleys_links")
    files = galleys and [a for a in page.find("a", galleys) if a.has("obj_galley_link") and page.text(a) == "HTML"]
    if not files or len(files) != 1:
        return None
    link, = files
    href = _href(link)
    view = _VIEW.fullmatch(href)
    if (not view or view[1] != match[1] or link.start not in page.closed or not link.has("file")
            or link.has("pdf") or link.attrs.get("aria-labelledby") != label):
        return None
    return dict(url=href, href=href, index=issue["url"], index_sha256=page.sha256, issue=issue,
                title=page.text(article), title_position=list(article.pos), position=list(link.pos),
                article_url=match[0], article_id=match[1], galley_id=view[2], pages=page.text(pages),
                ordinal=ordinal, published=issue["published"], publication_date=day, year=issue["year"],
                discrepancy=day[:7] not in issue["published"].split("/"), rank=3)


def parse_issue(issue, body):
    """Bind each Internet Resources HTML link to its own dated issue and article."""
    page = _JournalPage(body)
    toc, day = _issue_header(page, issue)
    sections = page.single("div", toc, "sections")
    require(sections, "missing C&RL News sections")
    rows = []
    for section in page.find("div", sections):
        if not section.has("section") or section.start not in page.closed:
            continue
        heading = page.single("h2", section)
        listing = page.single("ul", section, "cmp_article_list")
        if not heading or page.text(heading) != "Contents" or not listing or not listing.has("articles"):
            continue
        items = [t for t in page.find("div", listing) if t.has("obj_article_summary")]
        for ordinal, item in enumerate(items, 1):
            if item.start not in page.closed or any(t.has("obj_article_summary") for t in page.find("div", item)):
                continue
            row = _article(page, item, ordinal, issue, day)
            if row:
                rows.append(row)
    return rows


def parse_view(view, body):
    """Only the matching HTML viewer can witness a downloadable original."""
    page = _JournalPage(body)
    expected = _VIEW.fullmatch(view["url"])
    title = view["title"]
    article = _ARTICLE.fullmatch(view["article_url"])
    issue = view["issue"]
    require(expected and article and expected[1] == article[1] == view["article_id"]
            and expected[2] == view["galley_id"] and view["href"] == view["url"]
            and view["index"] == issue["url"] and view["year"] == issue["year"] in YEARS
            and view["published"] == issue["published"]
            and _COLUMN.fullmatch(title), "invalid C&RL News article")
    require(not page.find("base") and page.title() == "View of " + title + " | " + _NAME,
            "wrong C&RL News viewer title")
    header = page.single("header", None, "header_view")
    link = header and page.single("a", header, "title")
    back = header and page.single("a", header, "return")
    require(link and back and _href(link) == _href(back) == article[0] and page.text(link) == title
            and page.text(back) == "Return to Article Details", "wrong C&RL News article return")
    container = page.single("div", None, "galley_view")
    frame = container and page.single("iframe", container)
    require(frame and page.frames == 1 and container.attrs.get("id") == "htmlContainer"
            and frame.attrs.get("name") == "htmlFrame" and "srcdoc" not in frame.attrs
            and "onload" not in frame.attrs and frame.attrs.get("title") == "HTML of " + title,
            "wrong C&RL News viewer frame")
    href = (frame.attrs.get("src") or "").strip()
    download = _DOWNLOAD.fullmatch(href)
    require(download and download.groups() == expected.groups(), "wrong C&RL News download")
    return dict(url=href, href=href, index=view["url"], index_sha256=page.sha256,
                position=list(frame.pos), title=title, view=view, year=view["year"],
                published=view["published"], publication_date=view["publication_date"],
                discrepancy=view["discrepancy"], origin_family="crln", rank=3)
