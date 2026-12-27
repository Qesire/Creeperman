"""Internet-on-a-Disk carrier discovery from Richard Seltzer's own archive."""
from __future__ import annotations

import hashlib
import re

from .common import require
from .publisher_directories import _Page

ROOT = "https://www.seltzerbooks.com/ioad.html"
_TITLE = "Internet-on-a-Disk"
_ISSUE = re.compile(r"https://www\.seltzerbooks\.com/news([0-9]{2})\.html")
# The index has gaps and double issues. This calendar checks the link's
# visible stamp. It never supplies a URL or fills a missing year. No. 34
# reads only "February 2" and cannot be dated from the surrounding issues.
_CALENDAR = {
    "15": "January/February 1996", "16": "May/June 1996", "17": "July 1996", "18": "September 1996",
    "19": "February 1997", "20": "April 1997", "21": "August 1997",
    "22": "June 1998", "23": "July 1998", "24": "August 1998", "25": "September -October 1998",
    "26": "December 1998", "27": "January - February 1999", "28": "March 1999", "29": "September 1999",
    "30": "October 1999", "31": "November 1999", "32": "December 1999",
    "33": "January 2000", "35": "March 2000", "36": "April 2000", "37": "May 2000", "38": "June 2000",
    "39": "July 2000", "40": "August 2000", "41": "September 2000", "42": "October 2000",
    "43": "November 2000", "44": "December 2000", "45": "January/February 2001", "46": "May 2001",
    "47": "September 2001", "48": "October 2001", "49": "November-December 2001",
}


def issue(url):
    match = _ISSUE.fullmatch(url or "")
    return match[1] if match and match[1] in _CALENDAR else None


class _Index(_Page):
    """Do not let an unclosed anchor capture the next issue's printed year."""

    def __init__(self, raw):
        self.closed = set()
        super().__init__(raw)

    def handle_endtag(self, tag):
        if tag == "a" and self.stack and self.stack[-1][0] == tag:
            link = self.stack[-1][1]
            if link:
                self.closed.add(link.start)
        super().handle_endtag(tag)


def candidates(body):
    """Require the publication, number and full date in the same visible link."""
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp1252")
    page = _Index(text.encode("utf-8"))
    require(page.title() == _TITLE, "wrong Internet-on-a-Disk archive")
    digest = hashlib.sha256(body).hexdigest()
    found, conflicts = {}, set()
    for link in page.find("a"):
        href = link.attrs.get("href") or ""
        # Some of the archive's absolute links are still HTTP. Only the
        # transport changes, and the original href stays in the witness.
        url = "https:"+href[5:] if href.startswith("http:") else href
        number = issue(url)
        title = page.text(link)
        if not number or link.start not in page.closed or not title:
            continue
        heading, _, published = title.partition(", ")
        if heading != f"{_TITLE} #{number}" and not (number == "30" and heading == "Internet-on-Disk #30"):
            continue
        if published != _CALENDAR[number]:
            conflicts.add(url)
            continue
        year = int(published[-4:])
        found.setdefault(url, dict(url=url, rank=2, year=year, years=[year], published=published,
                                   index=ROOT, index_sha256=digest, position=list(link.pos), title=title, href=href))
    return [row for url, row in found.items() if url not in conflicts]
