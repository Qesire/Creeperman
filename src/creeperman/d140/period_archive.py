"""Ariadne's issue-indexed article archive. Years describe carriers only.

The issue calendar is from https://ariadne.ac.uk/sitemap.xml (2026-12-27,
SHA-256 8e9e30202aae475c747ecd06c709800a1e1eb0f02d1c0f4becbd77a8557a9566).
Its issue and article years agree within each group. Index dates do not
establish the year of any linked site. The sitemap generates no requests.
"""
from __future__ import annotations

from html.parser import HTMLParser
import re
from urllib.parse import urljoin

from .common import require

_ORIGIN = "https://ariadne.ac.uk"
ROOT = _ORIGIN + "/articles/"
# Only the printed extensionless article routes confirmed in the catalog.
# Old .html paths and case-mismatched slugs require separate review.
ROUTE = (r"/issue/([1-9]|[12][0-9])/[a-z0-9][a-z0-9_-]*/?", 2, "R", "reference", "ariadne", "uk")
_URL = re.compile(re.escape(_ORIGIN) + ROUTE[0])
_YEARS = {n: year for year, first, last in (
    (1996, 1, 6), (1997, 7, 12), (1998, 13, 18),
    (1999, 19, 22), (2000, 23, 25), (2001, 26, 29)
) for n in range(first, last+1)}


class _Contents(HTMLParser):
    """Bind article links to their issue headings before generic extraction."""

    def __init__(self):
        super().__init__()
        self.titles, self.headings, self.issns = [], [], []
        self.tag = self.issue = None
        self.parts = []
        self.toc = False

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "meta" and fields.get("name") == "citation_issn":
            self.issns.append(fields.get("content"))
        if tag in ("title", "h1", "h2"):
            self.tag, self.parts = tag, []
        if tag == "ul":
            self.toc = fields.get("class") == "toc"
        if tag == "a" and fields.get("href"):
            href = fields["href"]
            try:
                url = urljoin(ROOT, href)
            except ValueError:
                return
            match = _URL.fullmatch(url.replace("http://", "https://", 1))
            if match:
                require(self.toc and self.tag == "h2" and self.issue == int(match[1])
                        and _ORIGIN + href == url, "wrong Ariadne issue link")

    def handle_data(self, data):
        if self.tag:
            self.parts.append(data)

    def handle_endtag(self, tag):
        if tag == "ul":
            self.toc, self.issue = False, None
        if tag != self.tag:
            return
        label = " ".join("".join(self.parts).split())
        if tag == "title":
            self.titles.append(label)
        elif tag == "h1":
            self.headings.append(label)
        elif not self.toc:
            issue = re.fullmatch(r"Issue ([1-9][0-9]?)", label)
            self.issue = int(issue[1]) if issue else None
        self.tag = None


def check_index(text):
    page = _Contents()
    page.feed(text)
    page.close()
    require(page.titles == ["Articles - Ariadne"] and page.issns == ["1361-3200"]
            and page.headings == ["Articles"], "wrong Ariadne article archive")


def years(url, label):
    match = _URL.fullmatch(url)
    return (_YEARS[int(match[1])],) if match and label.strip() else ()
