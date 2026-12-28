"""Publisher's archive of editorial reviews. One broad decade, no issue years."""
import re
from urllib.parse import urljoin

from .index_leads import _Index
from .web_columns import _href

ROOT = "https://netcontrol.net/english/"
_DESCRIPTION = ("Short notes on the sites we liked, written in the 1990s. "
                "Each one keeps the page as it was then.")


def candidates(url, body):
    if url != ROOT:
        return []
    page = _Index(body)
    if (page.ambiguous or page.title() != "English reviews | NetControl"
            or _DESCRIPTION not in [page.text(p) for p in page.find("p")]):
        return []
    headers = [page.text(h) for h in page.find("h1")]
    count = re.fullmatch(r"([1-9][0-9]{0,4}) reviews in English", headers[0]) if len(headers) == 1 else None
    if not count:
        return []
    rows = {}
    for a in page.find("a"):
        href = _href(page, a)
        title = page.text(a)
        if title and re.fullmatch(r"/english/[a-z0-9]+\.shtml", href):
            rows[href] = dict(url=urljoin(ROOT, href), title=title, href=href, rank=2,
                              position=list(a.pos), index=ROOT, index_sha256=page.sha256,
                              collection_coverage="1990-1999")
    # Do not extend the series to an unrelated anchor or a partial redirect page.
    return list(rows.values()) if len(rows) == int(count[1]) else []
