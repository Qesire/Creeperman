"""Review suggestions from INTERNET Watch's dated Site of the Day feature.

Only the address printed under the named selection is a candidate. References
inside the review, banner ads and publisher navigation stay undated.
"""
from __future__ import annotations

import re

from .common import require
from .publisher_directories import _entry, _ERROR, _norm, _Page
from .watch_periods import daily_issue as issue


RECIPE = "watch-today-v1"
_TITLE = "ウォッチャーが選ぶ今日のサイト"
_DATE = re.compile(r"([－−])([0-9]{4})年([0-9]{1,2})月([0-9]{1,2})日\1")


class _Review(_Page):
    def __init__(self, body):
        self.closed = set()
        self.positions = {}
        super().__init__(body)

    def handle_data(self, data):
        index = len(self.parts)
        super().handle_data(data)
        if len(self.parts) > index and _DATE.fullmatch(_norm(data)):
            self.positions[index] = "%d:%d" % self.getpos()

    def handle_endtag(self, tag):
        # Do not mistake a boundary recovered at </body> or EOF for a
        # complete address field, e.g. when the original is truncated.
        if tag in ("a", "h2", "h3"):
            for name, item in reversed(self.stack):
                if name == tag:
                    if item:
                        self.closed.add(item.start)
                    break
        super().handle_endtag(tag)


def _stamp(page, day, heading):
    back = [a for a in page.find("a") if page.text(a) == "バックナンバー"]
    if len(back) != 1:
        return None
    archive = back[0]
    title, = page.find("title")
    if (not title.end <= archive.start < archive.end <= heading.start
            or archive.start not in page.closed or not archive.attrs.get("href")
            or _TITLE not in map(_norm, page.parts[title.text_end:archive.text_start])):
        return None
    # Require the whole field between archive navigation and the selection
    # heading. The same date in an ad or a paragraph cannot supply the stamp.
    start, end = archive.text_end, heading.text_start
    stamp = _norm("".join(page.parts[start:end]))
    match = _DATE.fullmatch(stamp)
    if match and tuple(map(int, match.groups()[1:])) == (day.year, day.month, day.day):
        for i in range(start, end):
            if i in page.positions and _norm(page.parts[i]) == stamp:
                return stamp, page.positions[i]


def entries(url, body):
    require(isinstance(body, bytes), "Watch daily review requires original bytes")
    day = issue(url)
    if not day:
        return []
    try:
        page = _Review(body)
    except UnicodeDecodeError:
        return []
    names, fields = page.find("h2"), page.find("h3")
    if page.title() != _TITLE or len(names) != 1 or len(fields) != 1:
        return []
    name, field = names[0], fields[0]
    listing = page.text(name)
    if (not listing or _ERROR.fullmatch(listing) or page.find("a", name)
            or name.start not in page.closed or field.start not in page.closed
            or name.end > field.start or _norm("".join(page.parts[name.text_end:field.text_start]))
            or any(t.tag == "a" for t in page.tags[name.end:field.start])):
        return []
    date_field = _stamp(page, day, name)
    links = page.find("a", field)
    if not date_field or len(links) != 1:
        return []
    link = links[0]
    printed = page.text(link)
    if (link.start not in page.closed or not printed or not printed.isascii()
            or printed != page.text(field) or printed != link.attrs.get("href")
            or re.search(r"[\x00-\x20\x7f]", printed) or re.match(r"https?://[^/?#]*@", printed, re.I)):
        return []
    stamp, position = date_field
    item = _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(), issue=_TITLE,
                  listing=listing, displayed_url=printed, date_location=position,
                  entry_location=f"h2 {name.at}, h3 {field.at}, a[href] {link.at}",
                  date_basis=f"{_TITLE} {position} {stamp}")
    if not item or item["selector"]["hostname"] == "internet.watch.impress.co.jp":
        return []
    return [item]
