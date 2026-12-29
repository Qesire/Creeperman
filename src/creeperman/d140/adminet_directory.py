"""Dated website-list suggestions from the French AdmiNet What's New archive.

Daily lists mix websites, press stories, bulletins and other links. Restrict
review suggestions to a single named site's own homepage under a dated heading.
All other addresses remain ordinary undated observations.
"""
from __future__ import annotations

from datetime import date
import hashlib
import re
import unicodedata

from . import historical_indexes
from .common import require
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page


RECIPE = "adminet-dated-list-v1"
_PUBLISHER = re.compile(r"https?://(?:www\.)?(?:admi\.net|adminet\.com)/?", re.I)
_STAMP = re.compile(r"([A-Za-z]{3}), ([0-9]{1,2}) ([A-Za-z]{3}) ([0-9]{4})")
_HOME = re.compile(r"https?://([a-z0-9.-]+)(?::[0-9]+)?/?", re.I | re.ASCII)


class _Lists(_Page):
    def __init__(self, body):
        self.closed = set()
        # Some issues nest a redundant TITLE opener. Python versions differ
        # on whether its text is RCDATA. Mask only this exact nested opener
        # and preserve every byte offset, newline and original input hash.
        markup = re.sub(br"(?i)(<title>\s*)<title>(?=[^<>]+</title>)",
                        br"\1       ", body)
        super().__init__(markup.decode("latin1").encode())
        self.sha256 = hashlib.sha256(body).hexdigest()

    def handle_endtag(self, tag):
        # AdmiNet omits </li> throughout. Require explicit ends for anchors
        # and lists, so a malformed closing boundary cannot supply a title.
        if tag in ("a", "ul"):
            for name, item in reversed(self.stack):
                if name == tag:
                    if item:
                        self.closed.add(item.start)
                    break
        super().handle_endtag(tag)


def _masthead(page, year, month, dl):
    name = _MONTHS[month-1]
    title = page.title()
    # The earliest volumes use a short date such as Jan-96.
    if not re.fullmatch(r"AdmiNet - What(?:'s New| is new \?)(?: -)? Archives? "
                        rf"(?:{name}|{name[:3]})(?: {year}|-{year%100:02d})", title, re.I):
        return None
    heads = [t for t in page.tags[:dl.start] if t.tag in ("h2", "b") and t.end <= dl.start
             and page.text(t) in ("What's new on AdmiNet ?", "What is new on AdmiNet ?")]
    if len(heads) != 1:
        return None
    links = page.find("a", heads[0])
    if (len(links) == 1 and links[0].start in page.closed and page.text(links[0]) == "AdmiNet"
            and _PUBLISHER.fullmatch(links[0].attrs.get("href") or "")):
        return title, f"{heads[0].tag} {heads[0].at} {page.text(heads[0])}"


def _heading(page, ul, year, month):
    """Bind exactly the immediately preceding daily heading to this UL."""
    prefix = page.tags[max(0, ul.start-6):ul.start]
    names = [tag.tag for tag in prefix]
    if names == ["table", "tr", "td", "b", "font", "p"]:
        table, _, _, _, marker, paragraph = prefix
        if (any(t.end != paragraph.start for t in prefix[:-1]) or page.text(table) != page.text(marker)
                or _norm("".join(page.parts[table.text_end:ul.text_start]))):
            return None
        stamp = page.text(marker)
    elif names[-2:] == ["dt", "dd"] or names[-3:] == ["dt", "img", "dd"]:
        marker = prefix[-2] if names[-2] == "dt" else prefix[-3]
        if _norm("".join(page.parts[prefix[-1].text_start:ul.text_start])):
            return None
        stamp = _norm("".join(page.parts[marker.text_start:prefix[-1].text_start]))
    else:
        return None
    m = _STAMP.fullmatch(stamp)
    if not m or m[3] != _MONTHS[month-1][:3] or int(m[4]) != year:
        return None
    try:
        day = date(year, month, int(m[2]))
    except ValueError:
        return None
    if m[1] == historical_indexes.DAYS[day.weekday()][:3]:
        return day, marker, stamp


def _brand(name):
    # Only compare the printed brand. Never rewrite the link or its host.
    folded = unicodedata.normalize("NFD", name.casefold())
    return "".join(s for s in folded if s.isalnum())


def _site_name(title, href, hostname):
    name = re.split(r"\s*:\s+|\s+[-/]\s+|\s+\(", title, maxsplit=1)[0]
    if re.search(r"\b(?:Reuters|AFP|press release|communiqué de presse)\b", title[len(name):], re.I):
        return None
    host = hostname.lower().rstrip(".")
    stem = host.removeprefix("www.")
    if name.casefold().rstrip("/") in (host, stem, href.casefold().rstrip("/")):
        return name
    if re.match(r"^(?:www\.|https?://)", name, re.I):
        return None
    identifier = _brand(name)
    if identifier and identifier == _brand(stem.split(".")[0]):
        return name


def _listing(page, url, head, day, marker, stamp, row, stop, text_end):
    # The daily lists also link articles from a publisher's bare root.
    # Require a site identity, not a word somewhere in a headline, and
    # exclude attribution fields such as [Reuters] and (Reuters).
    if stop != row.start+2:
        return None
    link = page.tags[row.start+1]
    if (link.tag != "a" or link.start not in page.closed or link.end != stop
            or _norm("".join(page.parts[row.text_start:link.text_start]))):
        return None
    suffix = _norm("".join(page.parts[link.text_end:text_end]))
    if suffix and not re.fullmatch(r"\((?:[a-z]{2})?\)", suffix):
        return None
    href = link.attrs.get("href") or ""
    home = _HOME.fullmatch(href)
    title = page.text(link)
    if not home or _PUBLISHER.fullmatch(href) or not title or _ERROR.fullmatch(title):
        return None
    name = _site_name(title, href, home[1])
    if not name:
        return None
    issue, banner = head
    return _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(), issue=issue,
                  listing=title, site_label=name, suffix=suffix, date_location=marker.at,
                  entry_location=f"li {row.at}, a[href] {link.at}",
                  date_basis=f"{issue}, {banner}, {marker.tag} {marker.at} {stamp}")


def entries(url, body):
    require(isinstance(body, bytes), "AdmiNet directory requires original bytes")
    route = historical_indexes.route("adminet", url)
    if not route:
        return []
    year = (1900 if route[1].startswith("9") else 2000) + int(route[1])
    page = _Lists(body)
    # Some volumes wrap the entire archive in a second DL.
    sections = page.find("dl")
    if (not sections or len(sections) > 2 or (len(sections) == 2 and
            (sections[1].start != sections[0].start+1 or sections[1].end > sections[0].end))):
        return []
    dl = sections[-1]
    head = _masthead(page, year, int(route[2]), dl)
    if not head:
        return []
    result = []
    last = dl.start
    for ul in page.find("ul", dl):
        if ul.start < last:
            continue
        last = ul.end
        heading = _heading(page, ul, year, int(route[2]))
        if not heading or ul.start not in page.closed or page.find("ul", ul):
            continue
        rows = page.find("li", ul)
        for i, row in enumerate(rows):
            following = rows[i+1] if i+1 < len(rows) else None
            stop = min(row.end, following.start if following else ul.end)
            end = min(row.text_end, following.text_start if following else ul.text_end)
            item = _listing(page, url, head, *heading, row, stop, end)
            if item:
                result.append(item)
    return result
