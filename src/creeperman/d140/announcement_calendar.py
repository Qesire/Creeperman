"""Dated announcement lists discovered on the Delorie archive.

Follow the displayed series, year, month, day and timestamp anchors. A day
identifies the carrier only. The search form and personal mail links are
never acquisition targets.
"""
from datetime import date, time
import re
from urllib.parse import urljoin

from ..core import YEARS
from .common import require
from .dated_archive import _ArchivePage

ROOT = "https://www.delorie.com/archives/"
ROOTS = {"delorie": ROOT}
HOPS = {"delorie": 5}
_BROWSE = ROOT+"browse.cgi"
_HREF = "browse.cgi?p="
_SERIES = {"djgpp-announce", "cygwin-announce"}


def _valid(parts):
    if not parts or parts[0] not in _SERIES or len(parts) > 5:
        return False
    if len(parts) == 1:
        return True
    if not re.fullmatch(r"[0-9]{4}", parts[1]) or int(parts[1]) not in YEARS:
        return False
    if any(not re.fullmatch(r"[0-9]{2}", item) for item in parts[2:4]):
        return False
    try:
        date(int(parts[1]), int(parts[2]) if len(parts) > 2 else 1, int(parts[3]) if len(parts) > 3 else 1)
        if len(parts) == 5:
            if not re.fullmatch(r"[0-9]{2}:[0-9]{2}:[0-9]{2}", parts[4]):
                return False
            time.fromisoformat(parts[4])
    except ValueError:
        return False
    return True


def remaining(url):
    if url == ROOT:
        return 5
    if url.startswith(ROOT+_HREF):
        parts = url[len(ROOT+_HREF):].split("/")
        if _valid(parts):
            return 5-len(parts)
    return None


def category(name, url):
    if name == "delorie" and remaining(url) == 0:
        return url[len(ROOT+_HREF):].split("/")[0], "us"
    return None


def parse(name, url, body):
    require(name == "delorie" and remaining(url), "wrong announcement calendar")
    page = _ArchivePage(body)
    prefix = [] if url == ROOT else url[len(ROOT+_HREF):].split("/")
    if prefix:
        require(page.title() == "Mail Archives: "+"/".join(prefix)
                and [b.attrs.get("href") for b in page.find("base")] == [_BROWSE],
                "wrong announcement calendar heading")
    else:
        require(not page.find("base") and any(page.text(h) == "Browse" for h in page.find("h2")),
                "missing announcement list")
    children, found, conflicts = {}, {}, set()
    rows = {}
    if len(prefix) == 4:
        for row in page.rows():
            cells = page.find("td", row)
            if len(cells) != 2:
                continue
            links, labels = page.find("a", cells[0]), page.find("b", cells[1])
            if len(links) == len(labels) == 1 and page.text(labels[0]):
                rows[links[0].start] = page.text(labels[0])
    for tag in page.find("a"):
        href = tag.attrs.get("href") or ""
        if (not href.startswith(_HREF) or tag.start not in page.closed or "ping" in tag.attrs
                or any(k.startswith("on") for k in tag.attrs)):
            continue
        parts = href[len(_HREF):].split("/")
        if parts[:-1] != prefix or not _valid(parts) or page.text(tag) != parts[-1]:
            continue
        target = urljoin(url, href)
        if len(parts) < 5:
            children[target] = None
        elif tag.start in rows:
            title = rows[tag.start]
            item = dict(index=url, index_sha256=page.sha256, href=href, url=target, title=title,
                        position=list(tag.pos), year=int(parts[1]),
                        rank=2 if re.search(r"\b(?:web|www|urls?|sites?|links?|on-?line)\b", title, re.I) else 1)
            if found.setdefault(target, item)["title"] != title:
                conflicts.add(target)
    return list(children), sorted((v for k, v in found.items() if k not in conflicts), key=lambda r: -r["rank"])
