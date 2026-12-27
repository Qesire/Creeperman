"""Private C&RL News manual checks, never an authority for dates of websites.

Input is a verified parse_view item, its verified HTML and the ordered native
observation rows (not envelopes). Observation numbers are one-based within that
list. HTML positions are one-based line, zero-based Unicode column. Byte ranges
are half-open in the unmodified UTF-8 original, including both paragraph tags.
"""
from __future__ import annotations

import hashlib
import re
from datetime import date

from creeperman.core import YEARS, url_host
from creeperman.d140 import crln_archive as cr


_BODY = re.compile(r"crln\.([0-9]+)\.([0-9]+)\.([0-9]+)")
_ACCESS = re.compile(r"\bAccess\s*:", re.I)
_WEB = re.compile(r"https?\s*[:./]", re.I)
_URL = re.compile(r"https?://([a-z0-9.-]+)(?:/[a-z0-9._~/%+=&?#-]*)?", re.I | re.ASCII)
_SUFFIX = re.compile(r"[a-z]{2}|com|edu|org|net|gov|mil|int|biz|aero|info|name|coop|museum")
_BULLET = "•"


class _Article(cr._JournalPage):
    def __init__(self, body):
        self.ends = {}
        self.html_lines = body.decode("utf-8").split("\n")
        self.offsets = [0]
        for line in self.html_lines:
            self.offsets.append(self.offsets[-1] + len(line.encode("utf-8")) + 1)
        super().__init__(body)

    def handle_endtag(self, tag):
        if tag == "p" and self.stack and self.stack[-1][0] == tag and self.stack[-1][1]:
            self.ends[self.stack[-1][1].start] = self.getpos()
        super().handle_endtag(tag)

    def byte_offset(self, pos):
        line, col = pos
        return self.offsets[line-1] + len(self.html_lines[line-1][:col].encode("utf-8"))


def _header(page, item):
    view = item["view"]
    issue = view["issue"]
    article = cr._DOWNLOAD.fullmatch(item["url"])
    expected = cr._VIEW.fullmatch(view["url"])
    detail = cr._ARTICLE.fullmatch(view["article_url"])
    series = "Vol. {volume} No. {number} ({year})".format(**issue)
    edition = cr._edition(series, issue["title"])
    span = re.fullmatch(r"([1-9][0-9]*)-([1-9][0-9]*)", view["pages"])
    if not (article and expected and detail and article.groups() == expected.groups()
            == (view["article_id"], view["galley_id"]) and detail[1] == article[1]
            and item["origin_family"] == "crln" and item["url"] == item["href"]
            and item["index"] == view["url"] == view["href"]
            and cr._ISSUE.fullmatch(issue["url"]) and view["index"] == issue["url"] == issue["href"]
            and item["year"] == view["year"] == issue["year"] in YEARS
            and edition and all(issue[k] == v for k, v in edition.items())
            and item["published"] == view["published"] == issue["published"]
            and item["publication_date"] == view["publication_date"]
            and item["discrepancy"] == view["discrepancy"]
            and span and int(span[1]) <= int(span[2]) and page.title() == "ACRL"
            and not page.find("base") and not page.frames):
        return None
    # Some OJS dates are digitisation dates. They never replace a printed issue.
    stamp = date.fromisoformat(item["publication_date"]).isoformat()
    if (stamp != item["publication_date"] or stamp[:7] < item["published"][:7]
            or item["discrepancy"] != (stamp[:7] not in item["published"].split("/"))):
        return None
    body = page.single("body", None)
    identity = body and _BODY.fullmatch(body.attrs.get("id") or "")
    if not identity or tuple(map(int, identity.groups())) != (issue["volume"], issue["number"], int(span[1])):
        return None
    mast = page.single("h1", body)
    heads = page.find("h2", body)
    if not (mast and page.text(mast) in (cr._NAME, "Association of College & Research Libraries")
            and heads and heads[0].start in page.closed and mast.end <= heads[0].start
            and page.text(heads[0]) == item["title"] == view["title"] and cr._COLUMN.fullmatch(item["title"])):
        return None
    return body, heads[0]


def _address(field):
    """Never delete a hyphen, guess a character or concatenate adjacent word fragments."""
    text = field.removesuffix("■").rstrip().removesuffix(".")
    if not _WEB.match(text) or len(_WEB.findall(text)) != 1:
        return None, None, "unclear_address_boundary"
    # Only remove spaces beside printed URL separators. In particular, an
    # apparent end-of-line hyphen may be either typography or actual data.
    if re.search(r"-\s|\s-|(?<![.:/])\s+(?![\s.:/])|\.\s+[A-Z][a-z]+$", text):
        return None, None, "ambiguous_word_break"
    candidate = "".join(text.split())
    match = _URL.fullmatch(candidate)
    if (not match or match[1].endswith(".") or re.search(r"%(?![0-9a-fA-F]{2})", candidate)
            or not _SUFFIX.fullmatch(match[1].lower().split(".")[-1])):
        return None, None, "uncertain_spelling"
    try:
        host = url_host(candidate)
    except ValueError:
        return None, None, "invalid_printed_host"
    if host == "acrl.org" or host.endswith(".acrl.org"):
        return None, None, "journal_host"
    return candidate, host, "printed_address" if text == candidate else "spaces_at_separators"


def _match(records, source, url, host, start, stop):
    hits = []
    if url:
        for line, row in enumerate(records, 1):
            ext = row.get("extraction") or {}
            pos, nodes = row.get("position"), ext.get("text_nodes")
            if not (row.get("kind") in ("text_url", "literal_www") and row.get("origin_family") == "crln"
                    and row.get("source_original_url") == source and row.get("hostname") == host
                    and row.get("locator") == "document" and row.get("reference_role") == "visible_text"
                    and row.get("observed_year") is None and row.get("year_evidence_for_target") is False
                    and ext.get("channel") == "html_visible_text" and ext.get("status") == "accepted"
                    and pos == ["visible_character", ext.get("character_start")] and type(pos[1]) is int
                    and nodes and all(start <= tuple(n["html_position"]) < stop for n in nodes)
                    and _ACCESS.search(row.get("line_context") or "")):
                continue
            value = row.get("reference_value")
            if not value:
                continue
            if row.get("original_url") == value == url:
                hits.append(("exact", line, pos))
            elif url.startswith(value) or (row["kind"] == "literal_www" and url.split("://")[1].startswith(value)):
                hits.append(("host_only", line, pos))
    return hits[0] if len(hits) == 1 else ("none", None, None)


def _name(page, p, text):
    """Keep the visible lead verbatim, distinguishing typography from prose."""
    lead = text.removeprefix(_BULLET).lstrip()
    bold = page.find("strong", p)
    if bold and bold[0].start in page.closed:
        name = page.text(bold[0]).removeprefix(_BULLET).strip()
        # Some earlier articles have bold headings without bullets.
        if (name and lead.startswith(name) and not _ACCESS.search(name)
                and (text.startswith(_BULLET) or name.endswith("."))):
            return name, "bold_heading"
    if text.startswith(_BULLET) and not bold:
        # In the plain-text layout only report an introductory phrase;
        # it is not a canonical site name.
        label, sep, rest = lead.partition(". ")
        if sep and rest and rest[0].isupper() and not _ACCESS.search(label) and not label.endswith("."):
            return label + ".", "bullet_lead"
    return None, None


def screen(body: bytes, item: dict, records: list[dict]) -> list[dict]:
    """One row per explicit named editorial entry. No inferred target year."""
    page = _Article(body)
    header = _header(page, item)
    if not header:
        return []
    container, title = header
    # Digitised files can append another article after this column's notes.
    stop_at = min((h.start for h in page.within(container) if h.start > title.start
                   and (h.tag in ("h1", "h2") or (h.tag == "h3" and page.text(h).casefold()
                        in ("further reading", "references", "bibliography")))), default=container.end)
    rows = []
    for number, p in enumerate(page.find("p", container), 1):
        if p.start >= stop_at:
            break
        if p.start < title.end or p.start not in page.ends or page.find("p", p):
            continue
        text = page.text(p)
        markers = list(_ACCESS.finditer(text))
        if not markers or text.count(_BULLET) > int(text.startswith(_BULLET)):
            continue
        listing, basis = _name(page, p, text)
        if not listing:
            continue
        field = text[markers[0].end():].strip()
        if not _WEB.search(field):
            continue
        stop = page.ends[p.start]
        first, end = page.byte_offset(p.pos), page.byte_offset(stop) + 4
        segment = body[first:end]
        if not segment.lower().endswith(b"</p>"):
            continue
        if len(markers) != 1 or re.search(rb"<(?!/?(?:strong|em|u|i|b|p)>)[^>]+>", segment[segment.find(b">")+1:], re.I):
            url, host, reason = None, None, "complex_entry"
        else:
            url, host, reason = _address(field)
        grade = "unresolved" if not url else "literal" if reason == "printed_address" else "whitespace"
        match, line, pos = _match(records, item["url"], url, host, p.pos, stop)
        rows.append(dict(review_only=True, grade=grade, reason=reason, hostname=host, url=url,
                         source_url=item["url"], source_sha256=page.sha256, title=item["title"],
                         published=item["published"], publication_date=item["publication_date"],
                         discrepancy=item["discrepancy"], pages=item["view"]["pages"],
                         listing=listing, listing_basis=basis,
                         access=field if url else field[:128], access_truncated=not url and len(field) > 128,
                         paragraph=number, html_position=list(p.pos),
                         byte_range=[first, end], paragraph_sha256=hashlib.sha256(segment).hexdigest(),
                         match=match, observation_line=line, position=pos))
    return rows
