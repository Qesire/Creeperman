"""Offline manual triage of LinuxFr dispatches, never a target-year proposal.

The caller verifies the index receipt and the complete article evidence group.
The dispatch date belongs only to the dispatch, including on restored pages.
"""
from functools import lru_cache
import re

from ..core import YEARS, url_host
from . import linuxfr_archive as archive
from .publisher_directories import _norm


_SITE = re.compile(r"(?:(?:le|la|ce|cette) )?(?:site|portail|page (?:de garde|d['’]accueil))\b", re.I)
_OPINION = re.compile(r"\b(?:jolie?s?|très intéressante?|bien (?:fait|conçu|documenté)e?|"
                      r"excellente?|remarquable|riche en|vaut le détour|ergonomique)\b", re.I)
_AWARD = re.compile(r"\b(?:prix|palmarès|récompens\w*|décerne\w*|lauréat\w*|awards?|"
                    r"site (?:de la semaine|du (?:jour|mois)|de l['’]année))\b", re.I)
_HOME = re.compile(r"https?://[A-Za-z0-9.-]+/?")


# Consecutive dispatches often share the same index. Keep the cache local and bounded.
@lru_cache(maxsize=2)
def _page(raw):
    return archive._Archive(raw)


def _dispatch(index_url, raw, article_url):
    match = archive._PAGE.fullmatch(index_url.removeprefix(archive._HOST))
    if not index_url.startswith(archive._HOST + "/") or not match or int(match[1]) < 2:
        return None
    page = _page(raw)
    mains = [t for t in page.find("main") if t.attrs.get("id") == "contents"]
    current = {page.text(s) for nav in page.pagers if nav.start in page.closed
               for s in page.find("span", nav) if s.has("current")}
    if (len(mains) != 1 or mains[0].start not in page.closed or page.find("base")
            or page.title() != "Les dépêches - LinuxFr.org" or current != {match[1]}):
        return None
    found = []
    for article in page.find("article", mains[0]):
        if not (article.has("news") and article.has("hentry")):
            continue
        entry = archive._entry(page, article)
        if entry and archive._HOST + entry[1] == article_url:
            found.append((article, page.text(entry[0]), entry[2]))
    if len(found) != 1 or found[0][2].year not in YEARS:
        return None
    article, title, day = found[0]
    header, = page.find("header", article)
    bodies = [t for t in page.find("div", article) if t.has("entry-content")
              and t.attrs.get("itemprop") == "articleBody" and t.start >= header.end]
    if len(bodies) != 1 or bodies[0].start not in page.closed:
        return None
    body, = bodies
    links = page.find("a", body)
    if len(links) != 1 or links[0].start not in page.closed:
        return None
    return page, title, day, body, links[0]


def screen(index_url, index_body, article_url, records):
    """Match one named, appraised homepage to one raw native observation."""
    dispatch = _dispatch(index_url, index_body, article_url)
    if not dispatch:
        return []
    page, title, day, body, link = dispatch
    href, label = link.attrs.get("href") or "", page.text(link)
    if not _HOME.fullmatch(href) or any(k.startswith("on") or k in ("ping", "rel") for k in link.attrs):
        return []
    try:
        host = url_host(href)
    except ValueError:
        return []
    if (host == "linuxfr.org" or host.endswith(".linuxfr.org")
            or label not in (host, href, href.rstrip("/"), href.rstrip("/") + "/")):
        return []
    # The title must name the subject, not merely mention the word "site".
    name = host.removeprefix("www.").rsplit(".", 1)[0]
    if not (re.search(r"(?<![\w.@-])" + re.escape(host) + r"(?![\w.-])", title, re.I)
            or re.search(r"\b(?:site|portail) (?:de )?" + re.escape(name) + r"(?![\w.-])", title, re.I)):
        return []
    text, _, note = page.text(body).partition("NdM")
    if (not _SITE.match(text) or not _OPINION.search(text) or _AWARD.search(title + " " + text)
            or (note and re.findall(r"initialement publiée le (\d+/\d+/\d+)", note) != [day.strftime("%d/%m/%Y")])):
        return []
    prefix = _norm("".join(page.parts[body.text_start:link.text_start]))
    if len(prefix) < 12 or "NdM" in prefix:
        return []
    matches = [r for r in records if r.get("kind") == "html_reference"
               and r.get("raw_reference") == href and r.get("anchor_text") == label]
    if len(matches) != 1:
        return []
    row, = matches
    pos = row.get("position")
    if not (row.get("tag") == "a" and row.get("attribute") == "href" and row.get("locator") == "document"
            and row.get("source_original_url") == article_url and row.get("origin_family") == "datedarchive"
            and row.get("reference_role") == "navigation" and not row.get("rewrite")
            and row.get("hostname") == host and row.get("original_url") == href
            and row.get("year_evidence_for_target") is False and row.get("observed_year") is None
            and (row.get("extraction") or {}).get("status", "accepted") == "accepted"
            and isinstance(pos, list) and len(pos) == 2 and all(type(n) is int for n in pos)
            and pos[0] > 0 and pos[1] == link.pos[1]
            and _norm(row.get("context_before") or "").endswith(prefix[-64:])):
        return []
    return [dict(hostname=host, href=href, published=day.isoformat(), title=title, anchor_text=label,
                 position=list(pos), index_position=list(link.pos), index_url=index_url,
                 index_sha256=page.sha256, article_url=article_url, review_only=True,
                 reason="named homepage appraised in dispatch body, matching literal anchor and context")]
