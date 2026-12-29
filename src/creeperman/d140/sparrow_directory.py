"""Golden House-Sparrow daily selections, one dated list entry at a time."""
from collections import Counter
from datetime import date
import hashlib
import re

from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page

RECIPE = "sparrow-daily-selection-v1"
BASE = "https://www.hedweb.com/"
ISSUES = {BASE + "sotdfile.htm": 1996, BASE + "siteoday/sotdfile.htm": 1997,
          **{BASE + f"siteoday/{y}.htm": y for y in range(1998, 2002)}}


class _Daily(_Page):
    def __init__(self, raw):
        self.closed = set()
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            text = raw.decode("latin1")
        super().__init__(text.encode())
        self.sha256 = hashlib.sha256(raw).hexdigest()

    def handle_endtag(self, tag):
        if tag == "a":
            for name, item in reversed(self.stack):
                if name == tag:
                    if item:
                        self.closed.add(item.start)
                    break
        super().handle_endtag(tag)


def entries(url, body):
    year = ISSUES.get(url)
    if not year:
        return []
    page = _Daily(body)
    title = "Site Of The Day Archives: 1996" if year == 1996 else "The Golden House Sparrow: Site Of The Day"
    heads = [t for t in page.find("h1") if page.text(t).upper() == "THE GOLDEN HOUSE-SPARROW AWARD"]
    volumes = [t for t in page.find("h1") if re.fullmatch(
        r"SITE OF THE DAY\s*:\s*\d{4} ARCHIVE", page.text(t), re.I)]
    if page.title() != title or len(heads) != 1 or page.find("base"):
        return []
    if volumes:
        if len(volumes) != 1 or str(year) not in page.text(volumes[0]):
            return []
        header = volumes[0]
    elif year == 1996:
        header = heads[0]
    else:
        return []
    candidates, frequency = [], Counter()
    month = bucket = None
    for row in page.tags[header.end:]:
        if row.tag in ("h1", "h2"):
            name = page.text(row).title()
            month = name if row.tag == "h2" and name in _MONTHS else None
            bucket = None
        if row.tag == "ul" and month:
            bucket = row
        if row.tag != "li" or not bucket or row.start >= bucket.end:
            continue
        # The publisher omits </li>. Use the next list element as the boundary.
        stop = min(row.end, bucket.end)
        end = min(row.text_end, bucket.text_end)
        links = []
        for tag in page.tags[row.start+1:stop]:
            if tag.tag in ("li", "h1", "h2", "ul", "hr"):
                end = min(end, tag.text_start)
                break
            if tag.tag == "a":
                links.append(tag)
        if len(links) != 1:
            continue
        anchor = links[0]
        prefix = _norm("".join(page.parts[row.text_start:anchor.text_start]))
        m = re.fullmatch(r"([0-9]{1,2}) " + month + r"\s*:", prefix, re.I)
        if not m or anchor.start not in page.closed or anchor.text_end > end:
            continue
        try:
            day = date(year, _MONTHS.index(month)+1, int(m[1]))
        except ValueError:
            continue
        frequency[day] += 1
        name = page.text(anchor)
        if (not name or _ERROR.fullmatch(name) or page.within(anchor)
                or _norm("".join(page.parts[anchor.text_end:end]))):
            continue
        item = _entry(page, url, anchor, RECIPE, year, listing=name, edition=day.isoformat(),
                      date_basis=f"{title}, {page.text(header)} {header.at}, {month}, {prefix} at {row.at}",
                      entry_location=f"li {row.at}, a {anchor.at}")
        if item and item["selector"]["hostname"].removeprefix("www.") not in ("hedweb.com", "house-sparrow.com"):
            candidates.append((day, item))
    return [item for day, item in candidates if frequency[day] == 1]
