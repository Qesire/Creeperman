"""Find witnessed project announcements in the Python mailing-list archive.

HyperKitty dates the *last activity* of a discussion. The archive month
scopes the original we retrieve. No external website inherits that date.
"""
from __future__ import annotations

from datetime import date
import re
from urllib.parse import urljoin, urlsplit

from ..core import YEARS, url_host
from .common import require
from .crln_archive import _JournalPage, _href
from .publisher_directories import _MONTHS

_SITE = "https://mail.python.org"
_LIST = "/archives/list/python-announce-list@python.org/"
ROOTS = {"pymail": _SITE + _LIST.replace("@", "%40") + "2000/12/"}
HOPS = {"pymail": 1}
_MONTH = re.compile(re.escape(_LIST) + r"([0-9]{4})/([1-9]|1[012])/")
_THREAD = re.compile(re.escape(_LIST) + r"thread/([A-Z2-7]{32})/")
_PAGE = re.compile(r"page=([2-9]|[1-9][0-9]+)")
_SHORT = "Jan. Feb. March April May June July Aug. Sept. Oct. Nov. Dec.".split()
_RESOURCES = re.compile(r"\b(?:Python-URL|(?:web|home) ?(?:sites?|pages?)|resources?|"
                        r"(?:news and |weekly )links|link collection|online directory)\b", re.I)
_ANNOUNCE = re.compile(r"^(?:\[?(?:ann|announce(?:ment)?|module|package|release)\b)|"
                       r"\b(?:released?|available|now open source|version [0-9]|v?[0-9]+\.[0-9]+)\b", re.I)
_REPLY = re.compile(r"^(?:re|fw|fwd):", re.I)
_BINARY = re.compile(r"\.(?:tar|gz|tgz|zip|bz2|exe|rpm|msi|deb)$", re.I)


class _Archive(_JournalPage):
    """Keep only the marked pagination control from HyperKitty navigation."""
    def handle_starttag(self, tag, attrs):
        if tag == "nav":
            if dict(attrs).get("aria-label") != "Page navigation":
                attrs = [*attrs, ("hidden", None)]
            tag = "_pager"
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        super().handle_endtag("_pager" if tag == "nav" else tag)


def _months(page, url, current):
    menu = page.single("ul", None, "dropdown-menu")
    if not menu or menu.attrs.get("aria-labelledby") != "navbarMonthsListDrop":
        return
    year = None
    for row in page.find("li", menu):
        link = page.single("a", row)
        if row.has("dropdown-header"):
            heading = re.fullmatch(r"----- ([0-9]{4}) -----", page.text(link)) if link else None
            year = int(heading[1]) if heading and row.start in page.closed else None
            continue
        if year not in YEARS or row.start not in page.closed or not link or not link.has("dropdown-item"):
            continue
        path = _MONTH.fullmatch(_href(link))
        if (path and int(path[1]) == year and page.text(link) == _MONTHS[int(path[2])-1]
                and (year, int(path[2])) != current):
            yield urljoin(url, _href(link))


def _older(page, url, number):
    pager = page.single("_pager", None)
    if not pager:
        require(number == 1, "missing archive page number")
        return []
    current = [s for s in page.find("span", pager) if s.attrs.get("aria-current") == "true"]
    require(len(current) == 1 and current[0].start in page.closed and page.text(current[0]) == str(number),
            "wrong archive page number")
    # The numbered shortcuts and page-count selector never authorize probes.
    return [urljoin(url, _href(a)) for a in page.find("a", pager)
            if a.start in page.closed and a.has("page-link") and page.text(a) == "Older →"
            and _href(a) == f"?page={number+1}"]


def _linked(page, body):
    # HyperKitty auto-links the message text. Neither the sender, attachment
    # nor an external URL in a different message can qualify this subject.
    for link in page.find("a", body):
        href = _href(link)
        if link.start not in page.closed or not href or not page.text(link):
            continue
        try:
            if url_host(href) != "mail.python.org" and not _BINARY.search(urlsplit(href).path):
                return True
        except (ValueError, UnicodeError):
            continue
    return False


def _item(page, url, row, year, month):
    subject = page.single("a", row, "thread-title")
    when = page.single("span", row, "thread-date")
    body = page.single("div", row, "thread-email-content")
    path = _THREAD.fullmatch(_href(subject))
    if (not path or not when or not body or subject.attrs.get("name") != path[1]
            or subject.end > when.start or when.end > body.start):
        return None
    text = page.text(when)
    stamp = re.fullmatch(r"([A-Za-z]+\.?) ([1-9]|[12][0-9]|3[01]), ([0-9]{4})", text)
    if (not stamp or stamp[1] not in (_MONTHS[month-1], _SHORT[month-1]) or int(stamp[3]) != year
            or not (when.attrs.get("title") or "").startswith(text+", ")):
        return None
    try:
        activity = date(year, month, int(stamp[2]))
    except ValueError:
        return None
    title = page.text(subject)
    excerpt = page.single("span", body, "expander")
    if not excerpt or _REPLY.match(title) or not _linked(page, excerpt):
        return None
    if _RESOURCES.search(title):
        rank = 3
    elif re.search(r"\bforum\b", title, re.I):
        rank = 2
    elif _ANNOUNCE.search(title):
        rank = 2 if _RESOURCES.search(page.text(excerpt)) else 1
    else:
        return None
    href = _href(subject)
    return dict(index=url, index_sha256=page.sha256, href=href, url=urljoin(url, href),
                position=list(subject.pos), title=title, year=year, last_activity=activity.isoformat(), rank=rank)


def parse(name, url, body):
    """Expand the month menu at the root once. Within a month only go forward."""
    require(name == "pymail" and isinstance(url, str) and isinstance(body, bytes), "wrong announcement index")
    parts = urlsplit(url)
    path = _MONTH.fullmatch(parts.path.replace("%40", "@"))
    query = _PAGE.fullmatch(parts.query)
    require(path and int(path[1]) in YEARS and (not parts.query or query) and not parts.fragment
            and url.startswith(_SITE+"/") and parts.geturl() == url,
            "wrong announcement month URL")
    year, month = map(int, path.groups())
    label = f"{_MONTHS[month-1]} {year}"
    page = _Archive(body)
    heading = page.single("h2", None)
    require(heading and page.text(heading) == label and not page.find("base")
            and page.title() == f"Mailman 3 {label} - Python-announce-list - python.org",
            "wrong announcement month")
    children = _older(page, url, int(query[1]) if query else 1)
    if url == ROOTS[name]:
        children.extend(_months(page, url, (year, month)))
    found, conflicts = {}, set()
    pagers = page.find("_pager")
    for row in page.find("div"):
        if (not row.has("thread") or row.start not in page.closed or row.start < heading.end
                or any(nav.start < row.start < nav.end for nav in pagers)):
            continue
        item = _item(page, url, row, year, month)
        if item:
            prior = found.setdefault(item["url"], item)
            if prior["title"] != item["title"] or prior["last_activity"] != item["last_activity"]:
                conflicts.add(item["url"])
    return list(dict.fromkeys(children)), sorted((r for k, r in found.items() if k not in conflicts),
                                                key=lambda r: -r["rank"])


def category(name, url):
    if name == "pymail" and url.startswith(_SITE) and _THREAD.fullmatch(url[len(_SITE):]):
        return "announcements", "us"
    return None
