"""Dated reviews and publication archives. Edition dates apply to the originals only."""
import re

from .common import require
from .crln_archive import _JournalPage
from .publisher_directories import _MONTHS
from .web_columns import _href

_ORIGINS = {"legaline": "https://www.legaline.com/", "coverxml": "https://xml.coverpages.org/"}
ROOTS = {"legaline": _ORIGINS["legaline"]+"articles.html", "coverxml": _ORIGINS["coverxml"]+"newsLinks.html"}
HOPS = dict.fromkeys(ROOTS, 1)

# Validate the publication's irregular permalinks against the month and section.
# A blank or Windows-local link cannot supply a URL. Never generate these from a date.
_ISSUES = {
    1996: "family.htm west.htm bareth.htm citation.htm bankrupt.htm dispute.htm best96.htm "
          "tortlaw.htm searchin.htm - nonlegal.htm environm.htm",
    1997: "marketin.htm newtools.htm real.htm lexnex.htm 10must.htm jury.htm securiti.htm "
          "ethics.htm wexis.htm jobfind.htm freestuff.htm estate.htm",
    1998: "offthe.htm bestof.htm lglnews.html col38.html col39.html col40.html col41.html "
          "Column42.htm Column43.htm CLEsites.htm Column45.htm Dec98.htm",
    1999: "jan99.htm feb99.htm march99.htm - - - - - - oct1999.htm nov1999.htm dec1999.htm",
    2000: "Jan2000.htm feb2000.htm March2000.htm april2000.htm mayonline.htm june2000column.htm "
          "july2000column.htm aug2000column.htm sept2000column.htm oct2000column.htm nov2000column.htm dec2000column.htm",
    2001: "jan2001column.htm feb2001column.htm March2001column.html April2001column.html - June2001column.html "
          "- Aug2001column.html Sept2001column.html Oct2001column.html Nov2001column.html Dec2001column.html",
}
_EDITION = {path: (year, month) for year, issues in _ISSUES.items()
            for month, path in enumerate(issues.split(), 1) if path != "-"}
_REVIEW = re.compile(r"\b(?:sites?|best|resources?|review\w*|must|top)\b", re.I)
_PERIOD = re.compile(r"(news|xmlPapers|xmlnews)(1999|200[01])(Q[1-4]|H[12])\.html")
_SPANS = {"Q1": (1, 3), "Q2": (4, 6), "Q3": (7, 9), "Q4": (10, 12), "H1": (1, 6), "H2": (7, 12)}


def _cover_edition(path):
    """Return publication label, covered years and exact period for the observed filename."""
    if early := re.fullmatch(r"sgmlnew(9[6-8])\.html", path):
        year = 1900 + int(early[1])
        return f"SGML/XML News for {year}", [year], str(year)
    if path == "xmlPapers1997.html":
        return "XML Articles and Papers 1996 - 1997", [1996, 1997], "1996/1997"
    if path == "xmlPapers1998.html":
        return "XML Articles and Papers 1998", [1998], "1998"
    match = _PERIOD.fullmatch(path)
    if not match:
        return None
    kind, year, span = match.groups()
    if span.startswith("H") != (year == "1999" and kind != "news"):
        return None
    first, last = _SPANS[span]
    label = f"{_MONTHS[first-1]} - {_MONTHS[last-1]} {year}"
    if kind == "news":
        label = "SGML/XML News " + label
    elif kind == "xmlPapers":
        label = "XML Articles and Papers " + label
    return label, [int(year)], f"{year}-{first:02d}/{year}-{last:02d}"


def category(name, url):
    if name == "legaline" and url.startswith(_ORIGINS[name]) and url[len(_ORIGINS[name]):] in _EDITION:
        return "legal-online", "us"
    if name == "coverxml" and url.startswith(_ORIGINS[name]) and _cover_edition(url[len(_ORIGINS[name]):]):
        return "cover-pages", "global"
    return None


def _legaline(page):
    require(page.title() == "Law Office of Robert J. Ambrogi > Articles", "wrong legal.online archive")
    section = None
    for row in page.tags:
        if row.tag == "div" and row.attrs.get("align", "").lower() == "center":
            heading = page.single("b", row)
            section = page.text(row) if (row.start in page.closed and heading
                                         and page.text(row) == page.text(heading)) else None
        if row.tag != "li" or row.start not in page.closed:
            continue
        link = page.single("a", row)
        href = _href(page, link)
        origin = "http://www.legaline.com/" if href.startswith("http:") else _ORIGINS["legaline"]
        path = href.removeprefix(origin)
        if path not in _EDITION or not (title := page.text(link)):
            continue
        year, month = _EDITION[path]
        label = _MONTHS[month-1] + (f" {year}" if year <= 1998 else "")
        if section == str(year) and page.text(row).removesuffix(" .") == label + ": " + title:
            yield link, path, [year], f"{year}-{month:02d}", 3 if _REVIEW.search(title) else 2


def _coverxml(page):
    require(page.title() == "Cover Pages: Cover Pages News Channels", "wrong Cover Pages archive")
    for row in page.find("li"):
        if row.start not in page.closed:
            continue
        link = page.single("a", row)
        href = _href(page, link)
        path = href.removeprefix("http://xml.coverpages.org/")
        edition = _cover_edition(path)
        if not edition:
            continue
        expected, years, published = edition
        label = page.text(link)
        normalized = re.sub(r", ([0-9]{4})$", r" \1", label.replace("SGML and XML News.", "SGML/XML News"))
        if re.sub(r" *- *", " - ", normalized) != expected:
            continue
        if path.startswith("xmlnews"):
            if page.text(row) not in ("XML Industry News "+label, "XML Industry News "+label+"."):
                continue
        elif page.text(row) != label:
            continue
        yield link, path, years, published, 2 if path.startswith("xmlPapers") else 3


def parse(name, url, body):
    require(name in ROOTS and url == ROOTS[name] and isinstance(body, bytes), "wrong web journal index")
    page = _JournalPage(body)
    require(not page.find("base") and page.single("title", None), "ambiguous web journal index")
    found, conflicts = {}, set()
    for link, path, years, published, rank in (_legaline(page) if name == "legaline" else _coverxml(page)):
        # Only a matched same-host legacy link may use HTTPS for retrieval.
        target = _ORIGINS[name] + path
        item = dict(index=url, index_sha256=page.sha256, href=link.attrs["href"], url=target,
                    position=list(link.pos), title=page.text(link), years=years, published=published, rank=rank)
        if len(years) == 1:
            item["year"] = years[0]
        prior = found.setdefault(target, item)
        if prior["title"] != item["title"] or prior["published"] != published:
            conflicts.add(target)
    return [], sorted((r for k, r in found.items() if k not in conflicts), key=lambda r: -r["rank"])
