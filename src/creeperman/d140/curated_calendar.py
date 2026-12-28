"""Find dated editions of librarians' and subject directories in paid indexes.

Selectors describe a carrier date only. Neither a link in a weekly edition
nor a site currently in a subject index inherits that edition's year.
"""
from datetime import date
import re
from urllib.parse import urljoin, urlsplit

from ..core import YEARS
from .dated_archive import _UNRELATED
from .index_leads import _Index
from .publisher_directories import _MONTHS
from .web_columns import _href

_JUICE = re.compile(r"https://libr[.]org/juice/tocvol([1-4])[.]html")
_RBA = "https://www.rba.co.uk/tfttr/archives/archives.html"
_FAIR = "https://clintonwhitehouse5.archives.gov/textonly/OMB/procurement/fair-index.html"
_BOOKMARKS = "https://faculty.trinity.edu/rjensen/bookurl.htm"
_SCHOOLS = "https://nshdpi.ca/IS/wwwschools/nschools.html"
_CANADA = "https://publications.gc.ca/site/eng/supplementaryChecklist/archivedIssues.html"
_LOOK = "https://www.lookaround123.com/labkmrks.htm"
_ANNUAL = {
    "/lanubkmk.htm": "1998 Listings",
    "/la99bkmk.htm": "1999 Listings",
    "/la00bkmk.htm": "2000 Update",
}
_TITLES = {
    _BOOKMARKS: "Links to Bob Jensen's New Webjen/bookmarks",
    _FAIR: "The Federal Activities Inventory",
    _SCHOOLS: "Nova Scotia Schools Online",
    _LOOK: "LOOK AROUND ... bookmarks - main page",
    _CANADA: "Archived Supplementary Checklist issues - Government of Canada Publications - Canada.ca",
}
_BENTON = re.compile(r"https://www[.]benton[.]org/archive/(199[789]|200[01])(0[1-9]|1[012])")
_GOLD = re.compile(r"https://goldsheetlinks[.]com/gsn20[0-9]{2}[.]htm")
_UPLINK = {
    "https://thescoop.org/uplink/topics/technology.html": "Technology",
    "https://thescoop.org/uplink/": "Browse Articles",
}
_GUIDE = re.compile(r"\b(?:web ?sites|sites|web links|cyberguides|resources)\b", re.I)
_RESOURCES = re.compile(r"\b(?:web ?sites|(?:web|online) (?:resources|sources|links|tools)|URLs)\b", re.I)
_MONTH = {m.lower(): i for i, m in enumerate(_MONTHS, 1)}
_QUARTER = ("January 1 - March 31", "April 1 - June 30", "July 1 - September 30", "October 1 - December 31")
_LINK = re.compile(r"(?:https?://[a-z0-9.-]+/)?[a-zA-Z0-9._/-]+")


def supports(base):
    """A known index with no valid selections must not fall back to looser rules."""
    return (base == _RBA or base in _TITLES or base in _UPLINK
            or any(pattern.fullmatch(base) for pattern in (_JUICE, _BENTON, _GOLD)))


def _supplement(path, label):
    edition = re.fullmatch(r"/site/eng/supplementaryChecklist/issues/([0-9]{4})/"
                           r"([0-9]{2})-([0-9]{2})-Supp-eng[.]html", path)
    item = re.fullmatch(r"ARCHIVED—([0-9]{2})-([0-9]{2})-Supp "
                        r"\(([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})\)", label)
    if not edition or not item or not (month := _MONTH.get(item[3].lower())):
        return
    if edition[1] == item[5] and edition[2] == item[1] == item[5][-2:] and edition[3] == item[2] != "00":
        year = int(item[5])
        return year, date(year, month, int(item[4])).isoformat()


def _library(vol, path, label):
    prefix = "Number " if vol == "1" else vol + ":"
    label = label.removesuffix(" - Intellectual Freedom Supplement")
    item = re.fullmatch(r"Library Juice " + prefix + r"([1-9][0-9]?)( Supplement(?: [12])?)?, "
                        r"([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})", label)
    if not item or not (month := _MONTH.get(item[3].lower())):
        return
    issue = item[1] if vol == "1" else vol+"."+item[1]
    if item[2]:
        issue += ".sup" + item[2].removeprefix(" Supplement").strip()
    year = int(item[5])
    if year == 1997 + int(vol) and path == f"/juice/issues/vol{vol}/LJ_{issue}.html":
        return year, date(year, month, int(item[4])).isoformat()


def _business(path, label):
    issue = re.fullmatch(r"Issue No[.] ([1-9][0-9]?), (July/August|[A-Za-z]+) (1999|200[01])", label)
    link = re.fullmatch(r"/tfttr/archives/([0-9]{4})/([a-z]+)([0-9]{4})[.]shtml", path)
    if not issue or not link or not issue[3] == link[1] == link[3]:
        return
    months = issue[2].lower().split("/")
    slugs = {m[:3] for m in months} | set(months)
    if "september" in months:
        slugs.add("sept")
    if link[2] not in slugs or months[-1] not in _MONTH:
        return
    return int(issue[3]), "/".join(f"{issue[3]}-{_MONTH[m]:02}" for m in months)


def _federal(page, link, path, label):
    match = re.fullmatch(r"/textonly/OMB/procurement/fair([12])agencycontact[.]html", path)
    if not match or label != "List of Agency Web-sites":
        return
    ordinal = {"1": "First", "2": "Second"}[match[1]]
    row = " ".join("".join(page.lines[link.line]).split())
    if row.startswith(f"{label} for {ordinal} Year 2000 Inventory Release,") and row.count(label) == 1:
        return 2000, "2000"


def _quarter(page, link, path, label):
    item = re.fullmatch(r"/rjensen/Webjen/book(98|99|00|01)[Qq]([1-4])[.]htm", path)
    if not item or label != link.attrs["href"]:
        return
    year = ("19" if item[1][0] == "9" else "20") + item[1]
    text = " ".join("".join(page.lines[link.line]).split())
    quarter = _QUARTER[int(item[2]) - 1]
    if text == f"Quarter {item[2]}: {quarter}, {year} go to {label}":
        return int(year), f"{year}-Q{item[2]}"


def _digest(period, path, label):
    stem = "/content/communications-related-headlines-"
    heading = re.match("Communications(?:-related| Related) Headlines for ", label)
    if not path.startswith(stem) or not heading:
        return
    year, month = int(period[1]), int(period[2])
    text = label[heading.end():]
    numeric = re.fullmatch(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{2}|[0-9]{4})", text)
    if numeric:
        if int(numeric[1]) != month or numeric[3] not in (period[1][-2:], period[1]):
            return
        day = int(numeric[2])
        slug = text.replace("/", "")
    else:
        full = re.fullmatch(r"([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4})", text)
        if not full or _MONTH.get(full[1].lower()) != month or full[3] != period[1]:
            return
        day = int(full[2])
        slug = text.lower().replace(",", "").replace(" ", "-")
    if path in (stem + slug, stem + slug + "-0", stem + slug + "-1"):
        return year, date(year, month, day).isoformat()


class _Cards(_Index):
    """Do not use a date or summary from a truncated or adjacent article."""

    def handle_endtag(self, tag):
        if self.stack and self.stack[-1][0] == tag and self.stack[-1][1]:
            self.closed.add(self.stack[-1][1].start)
        super().handle_endtag(tag)


def _uplink(page, link, path, label):
    edition = re.fullmatch(r"/uplink/article/([0-9]{4})-([a-z]+)-[a-z0-9]+(?:-[a-z0-9]+)*[.]html", path)
    if not edition or int(edition[1]) not in YEARS or not label or link.start < 2:
        return
    card, head = page.tags[link.start - 2:link.start]
    if (card.tag != "article" or not card.has("article-card") or card.start not in page.closed
            or head.tag != "h2" or not head.has("article-card__title") or head.start not in page.closed
            or head.end != link.end or page.text(head) != label or page.find("article", card)):
        return
    meta = [tag for tag in page.find("div", card) if tag.has("article-card__meta")]
    dates = [tag for tag in page.find("span", card) if tag.has("date")]
    if (len(meta) != 1 or len(dates) != 1 or meta[0].start not in page.closed or dates[0].start not in page.closed
            or not head.end == meta[0].start < dates[0].start < meta[0].end):
        return
    printed = re.fullmatch(r"([A-Za-z]+(?:/[A-Za-z]+)?) ([0-9]{4})", page.text(dates[0]))
    if not printed or printed[2] != edition[1] or printed[1].lower().replace("/", "") != edition[2]:
        return
    months = [_MONTH.get(name.lower()) for name in printed[1].split("/")]
    # Exclude cross-year issues whose day and starting year are ambiguous.
    if None in months or months[-1] - months[0] != len(months) - 1:
        return
    summaries = [tag for tag in page.find("p", card) if tag.has("article-card__summary")]
    if len(summaries) != 1 or summaries[0].start not in page.closed or summaries[0].start < meta[0].end:
        return
    # The archive's editorial summary signals potential. Only the issue
    # imprint establishes the date of the article.
    if not (_GUIDE.search(label) or _RESOURCES.search(page.text(summaries[0]))
            or re.search(r"\bon the (?:world wide web|web|internet)\b", label, re.I)):
        return
    return int(edition[1]), "/".join(f"{edition[1]}-{month:02}" for month in months)


def candidates(base, body, *, hosts=()):
    """Accept only visible same-service anchors tied to the printed edition."""
    if not supports(base):
        return []
    volume = _JUICE.fullmatch(base)
    period = _BENTON.fullmatch(base)
    topic = _UPLINK.get(base)
    page = _Cards(body) if topic else _Index(body)
    title = page.title()
    # NARA preserved the original title and wrapped this inventory in
    # its own banner. Require the two independently printed titles to agree.
    if base == _FAIR and [page.text(tag) for tag in page.find("title")] == [_TITLES[_FAIR]] * 2:
        title = _TITLES[_FAIR]
    if (page.ambiguous or not title or _UNRELATED.search(title)
            or (topic and title != topic + " — Uplink Archive")
            or (volume and not re.match(r"Library Juice TOC['’]s, V[.]\s*" + volume[1] + r"\b", title, re.I))
            or (base in _TITLES and title != _TITLES[base])
            or (period and title != f"{_MONTHS[int(period[2])-1]} {period[1]} | Benton Institute for Broadband & Society")
            or (base == _RBA and not re.fullmatch(r"Tales from the Terminal Room\s*-\s*Archives", title, re.I))
            or (_GOLD.fullmatch(base) and title != "GOLDSHEET/COINSHEET/OILSHEET News")):
        return []
    found, conflicts = {}, set()
    host = urlsplit(base).hostname
    end = 0
    for a in page.find("a"):
        nested, end = a.start < end, max(a.end, end)
        href = _href(page, a)
        if nested or not _LINK.fullmatch(href) or ".." in href or "//" in href.split("://")[-1]:
            continue
        site = urlsplit(urljoin(base, href))
        if base == _BOOKMARKS:
            if site.netloc != "cs.trinity.edu" or not {host, site.netloc}.issubset(hosts):
                continue
        elif site.netloc != host:
            continue
        stamp, label = None, page.text(a)
        if volume or period or base == _CANADA:
            try:
                if volume:
                    stamp = _library(volume[1], site.path, label)
                elif period:
                    stamp = _digest(period, site.path, label)
                else:
                    stamp = _supplement(site.path, label)
            except ValueError:
                continue
        elif base == _RBA:
            stamp = _business(site.path, label)
        elif base == _FAIR:
            stamp = _federal(page, a, site.path, label)
        elif base == _BOOKMARKS:
            stamp = _quarter(page, a, site.path, label)
        elif base == _LOOK:
            if label == _ANNUAL.get(site.path):
                stamp = int(label[:4]), label[:4]
        elif base == _SCHOOLS:
            census = re.fullmatch(r"April (199[89]|200[01]): List of [1-9][0-9]{2} "
                                  r"Nova Scotia P-12 Schools With Websites", label)
            if census and site.path == f"/IS/wwwschools/school{census[1][-2:]}.html":
                stamp = int(census[1]), census[1] + "-04"
        elif topic:
            stamp = _uplink(page, a, site.path, label)
        elif re.fullmatch(r"(?:199[89]|200[01])", label) and site.path == f"/gsn{label}.htm":
            stamp = int(label), label
        if not stamp or stamp[0] not in YEARS:
            continue
        url = site._replace(scheme="https").geturl()
        if url == base or len(url) > 512:
            continue
        if url in found and found[url]["published"] != stamp[1]:
            conflicts.add(url)
        rank = 3 if base == _SCHOOLS or (topic and _GUIDE.search(label)) else 2
        found.setdefault(url, dict(url=url, year=stamp[0], published=stamp[1], rank=rank, title=label, index=base,
                                   href=href, position=list(a.pos), index_sha256=page.sha256))
    rows = [row for url, row in found.items() if url not in conflicts]
    if period:
        # Benton republishes identical daily digests under numbered CMS
        # aliases. Prefer the printed unsuffixed link, then -0, then -1.
        def alias_order(row):
            return 2 if row["url"].endswith("-1") else 1 if row["url"].endswith("-0") else 0

        issues = {}
        for row in rows:
            earlier = issues.get(row["published"])
            if not earlier or alias_order(row) < alias_order(earlier):
                issues[row["published"]] = row
        return list(issues.values())
    return rows
