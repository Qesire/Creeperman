"""Extract research leads from explicitly identified English Wikipedia revisions."""
from __future__ import annotations

import re
from urllib.parse import urlencode, urlsplit

from .core import timestamp_year, url_host

PAGE_SIZE = 5
FIRST_YEAR, LAST_YEAR = 1996, 2001
YEAR = re.compile(r"(?<!\d)(\d{4})(?!\d)")
WAYBACK = re.compile(r"^/web/(\d{14})(?:id_)?/(https?://.+)$", re.I)


def endpoint(query, page):
    params = {"action": "query", "format": "json", "formatversion": 2, "generator": "search",
              "gsrsearch": query, "gsrnamespace": 0, "gsrlimit": PAGE_SIZE, "prop": "revisions",
              "rvprop": "ids|timestamp|content", "rvslots": "main", "maxlag": 5}
    if page > 1:
        params.update(gsroffset=(page - 1) * PAGE_SIZE, **{"continue": "gsroffset||"})
    return "https://en.wikipedia.org/w/api.php?" + urlencode(params)


def _param(template, *keys):
    for key in keys:
        if template.has(key):
            value = str(template.get(key).value).strip()
            if value:
                return value
    return ""


def _date_hint(text):
    years = set(YEAR.findall(text))
    if len(years) == 1:
        year = int(years.pop())
        if FIRST_YEAR <= year <= LAST_YEAR:
            return year
    return None


def extract_references(content):
    import mwparserfromhell
    from .source_frontier import safe_url

    tree = mwparserfromhell.parse(content)
    templates = tree.filter_templates()
    flagged = set()
    for tag in tree.filter_tags(matches=lambda tag: str(tag.tag).strip().lower() == "ref"):
        if not tag.contents:
            continue
        inside = tag.contents.filter_templates()
        cites = [t for t in inside if _param(t, "url")]
        dead = any(t.name.matches(("dead link", "deadlink")) for t in inside)
        # A maintenance marker can refer to any link in a multi-link note.
        if dead and len(cites) == 1 and len(tag.contents.filter_external_links()) == 1:
            flagged.add(id(cites[0]))
    for ordinal, t in enumerate(templates, 1):
        name = " ".join(str(t.name).strip().lower().replace("_", " ").split())
        if not (name.startswith("cite ") or name == "citation"):
            continue
        original = safe_url(_param(t, "url"))
        status = _param(t, "url-status", "dead-url", "deadurl").casefold()
        explicit_dead = status in {"dead", "yes", "y"} or (not status and id(t) in flagged)
        if not original or not explicit_dead:
            continue
        try:
            hostname = url_host(original)
        except (ValueError, TypeError):
            continue
        cited_date = _param(t, "date", "year")
        year = _date_hint(cited_date)
        archive = safe_url(_param(t, "archive-url", "archiveurl"))
        capture_hint = None
        if archive and urlsplit(archive).hostname == "web.archive.org":
            match = WAYBACK.fullmatch(urlsplit(archive).path)
            if match:
                target = match[2] + (("?" + urlsplit(archive).query) if urlsplit(archive).query else "")
                try:
                    if target == original and FIRST_YEAR <= timestamp_year(match[1]) <= LAST_YEAR:
                        capture_hint = match[1]
                except ValueError:
                    pass
        if year is None and capture_hint is None:
            continue
        yield {"url": original, "title": _param(t, "title")[:500], "hostname": hostname,
               "template_ordinal": ordinal, "dead_annotation": status or "dead link",
               "citation_date": cited_date, "citation_year_hint": year, "archive_locator": archive,
               "archive_timestamp_hint": capture_hint, "observed_year": None,
               "qualification": "not_evaluated", "date_semantics": "reference_metadata"}


def parse(data, page):
    if not isinstance(data, dict) or "error" in data or "warnings" in data:
        raise ValueError("Wikipedia search failed or returned warnings")
    pages = data.get("query", {}).get("pages")
    if pages is None and data.get("batchcomplete") is True and "query" not in data:
        pages = []
    if not isinstance(pages, list):
        raise ValueError("missing Wikipedia pages")
    from .source_frontier import resource
    rows = []
    for hit in pages:
        if hit.get("ns") != 0 or hit.get("missing"):
            continue
        revisions = hit.get("revisions", [])
        if not revisions:
            continue
        for revision in revisions:
            slot = revision.get("slots", {}).get("main", {})
            if slot.get("contentmodel") != "wikitext" or not isinstance(slot.get("content"), str):
                continue
            rev_id = revision["revid"]
            if type(rev_id) is not int or rev_id < 1:
                raise ValueError("invalid Wikipedia revision identity")
            permanent = "https://en.wikipedia.org/wiki/Special:PermanentLink/" + str(rev_id)
            for ref in extract_references(slot["content"]):
                url, title = ref.pop("url"), ref.pop("title")
                identity = f"{rev_id}/template/{ref['template_ordinal']}"
                rows.append(resource("historical_reference_seed", identity, url=url, title=title,
                                     revision_url=permanent, revision_id=rev_id, page_id=hit["pageid"],
                                     revision_timestamp=revision["timestamp"], page_title=hit["title"], **ref))
    # Each request is one bounded generator search. Only follow the documented
    # next page when the server reports the exact continuation we can reproduce.
    next_page = data.get("continue", {})
    full = next_page.get("gsroffset") == page * PAGE_SIZE and next_page.get("continue") == "gsroffset||"
    return rows, [], full
