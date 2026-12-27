"""Review candidates from UKOLN's 24 October 1997 university link survey.

Only the displayed source sites of the measured links are in scope. Retain a
selector for each occurrence so each can be joined to the undated HTML stream.
No trust, annual admission or site activity beyond the crawl is implied.
"""
from __future__ import annotations

from .common import require
from .publisher_directories import _Page, _entry, _norm

URL = "https://www.ukoln.ac.uk/web-focus/webwatch/reports/hei-links-oct1997/report.html"
RECIPE = "webwatch-hei-v1"
_TITLE = "Analysis of Links From Universities and Colleges Institutional Home Pages"
_CRAWL = ("On the evening of Friday, 24th October 1997 the WebWatch project, based at UKOLN, "
          "ran a robot which retrieved HTML elements from institutional home pages of UK "
          "University and Colleges, as defined by the HESA list [1]. "
          "The robot successfully accessed 158 resources.")
_CATEGORIES = (
    "JISC Services",
    "Other Academic Services and Projects",
    "Commercial and Non-Commercial Software and Hardware Organisations",
    "Other Computer Organisations",
    "Non-Computer Organisations",
)
_CAPTIONS = {f"Table {i} - Links To {name} From Institutional Home Pages": i
             for i, name in enumerate(_CATEGORIES, 1)}


class _Survey(_Page):
    """The 1997 report omits every cell and row end tag, including the headers."""

    def handle_starttag(self, tag, attrs):
        if tag in ("tr", "td", "th"):
            # Close the previous cell or row at this source token. Do not
            # reserialize the HTML: the selector uses the original line/column.
            closing = ("tr",) if tag == "tr" else ("td", "th")
            for opened, _ in reversed(self.stack):
                if opened in closing:
                    self.handle_endtag(opened)
                    break
                if opened in ("table", "tr"):
                    break
        super().handle_starttag(tag, attrs)


def _background(page):
    if page.title() != _TITLE:
        return None
    headings = page.find("h1")
    sections = [h for h in headings if page.text(h) == "Background"]
    if len(sections) != 1:
        return None
    section = sections[0]
    end = next((h for h in headings if h.start > section.start), None)
    if not end or page.text(end) != "Analysis of Links":
        return None
    text = _norm("".join(page.parts[section.text_end:end.text_start]))
    stamp = next((p for p in page.find("p") if section.end <= p.start < end.start), None)
    if (stamp and text.startswith(_CRAWL) and text.count("ran a robot") == 1
            and page.text(stamp).startswith(_CRAWL)):
        return stamp, end
    return None


def _links(page, table):
    rows = page.find("tr", table)
    if not rows or page.find("table", table):
        return
    captions = page.find("caption", table)
    if len(captions) != 1 or captions[0].end > rows[0].start:
        return
    caption = page.text(captions[0])
    number = _CAPTIONS.get(caption)
    if not number:
        return
    # Spanning cells can displace the website column of subsequent rows.
    if any("rowspan" in t.attrs or "colspan" in t.attrs for t in page.within(table)):
        return
    headers = [t for t in page.within(rows[0]) if t.tag in ("td", "th")]
    expected = ["Resource and Nos. of Links" if number == 5 else "Service and Nos. of Links", "Linked from"]
    if number >= 3:
        expected.append("Comment")
    if [page.text(h) for h in headers] != expected:
        return
    for row in rows[1:]:
        cells = page.find("td", row)
        if len(cells) != len(headers) or page.find("th", row):
            continue
        field = cells[1]
        links = page.find("a", field)
        if len(links) != 1:
            continue
        link = links[0]
        href = link.attrs.get("href")
        # A disagreement is local to this occurrence. Never recover either
        # spelling from the unlinked text or a different row in the survey.
        if not href or page.text(link) != href:
            continue
        parts = page.text(field).split('"')
        if (len(parts) == 3 and parts[0].rstrip() == href and parts[1].strip()
                and "://" not in parts[1] + parts[2]):
            yield caption, row, field, link


def entries(url, body):
    """Return publisher-style proposals. The path alone cannot date a website."""
    require(isinstance(body, bytes), "WebWatch evidence needs original bytes")
    if url != URL:
        return []
    page = _Survey(body)
    bounds = _background(page)
    if not bounds:
        return []
    stamp, analysis = bounds
    limit = next((h.start for h in page.find("h1") if h.start > analysis.start), len(page.tags))
    result = []
    for table in page.find("table"):
        if not (analysis.start < table.start < table.end <= limit):
            continue
        for caption, row, field, link in _links(page, table):
            entry = _entry(page, url, link, RECIPE, 1997,
                           edition="1997-10-24", issue=page.title(), listing=page.text(field),
                           table=caption, role="linked_from",
                           entry_location=f"table {table.at}, tr {row.at}, Linked from {field.at}, a[href] {link.at}",
                           date_basis=f"Background p {stamp.at}: {_CRAWL}")
            if entry:
                result.append(entry)
    return result
