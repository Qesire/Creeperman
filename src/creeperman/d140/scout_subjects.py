"""Review suggestions from Wisconsin's separately published subject Scout Reports.

The issue path, subject title, printed date and an explicit listing must
agree. This module neither extends the general Scout release nor settles a
hostname-year. A reviewer must still bind the original and parser selectors.
"""
from __future__ import annotations

from collections import Counter
from datetime import date
import re

from . import publisher_directories as pd
from .common import require


RECIPE = "scout-subject-v1"
_SUBJECTS = {
    "se": r"Science & Engineering",
    "be": r"Business & Economics",
    "ss": r"Social Sciences(?: & Humanities)?",
}
_ISSUE = re.compile(re.escape(pd.SCOUT) + r"(se|be|ss)/(199[7-9]|200[01])/([0-9]{2})([0-9]{2})")


# Editorial section banners, excluding the publisher's own announcements,
# subscription instructions and team credits.
_SECTIONS = {"research", "learning resources", "general interest", "current awareness",
             "new data", "in the news"}
_ITEM = re.compile(r"([1-9][0-9]*)(?:_[1-9][0-9]*)?")


def _grouped(label, heading, listing):
    # In The News lists numbered titles. In New Publications the editor
    # also prints several individually named resources under one name.
    # Conference cards sometimes print sponsor and event on separate lines.
    return (re.match(r'^(?:[1-9][0-9]*[.] |")', listing)
            or re.match(r"^(?:Two|Three|Four|Five|Six|Seven|Eight|Nine|Ten)\b", label, re.I)
            or heading.casefold() == "conferences"
            and re.search(r"\b(conference|symposium|meeting|workshop)\b", listing, re.I))


def entries(url, body):
    """Return dated proposals with source coordinates in the unmodified HTML."""
    require(isinstance(body, bytes), "subject report needs original bytes")
    match = _ISSUE.fullmatch(url)
    if not match:
        return []
    subject = match[1]
    try:
        edition = date(*map(int, match.groups()[1:]))
    except ValueError:
        return []
    page = pd._Page(body)
    stamp = rf"{pd._MONTHS[edition.month - 1]} 0?{edition.day}[.,]\s*{edition.year}"
    title = page.title()
    if not re.fullmatch(rf"The Scout Report for {_SUBJECTS[subject]} - {stamp} \| Internet Scout", title, re.I):
        return []
    bodies = [tag for tag in page.tags if tag.has("field-name-body")]
    if len(bodies) != 1:
        return []
    tags = page.within(bodies[0])
    dates = [tag for tag in tags if tag.has("publication_date")]
    if not dates:
        dates = [tag for tag in tags if tag.tag in ("h2", "h3")][:1]
    if len(dates) != 1 or not re.fullmatch(stamp, page.text(dates[0]), re.I):
        return []
    masthead = dates[0]
    names = Counter((tag.attrs.get("name") or "").lstrip("#") for tag in tags if tag.tag == "a")
    lines = [pd._norm("".join(parts)) for parts in page.lines]
    result = []
    banner = marker = heading = parent = None
    section_name = ""
    last_field = -1
    for tag in tags:
        if tag.start < masthead.end:
            continue
        if tag.tag == "img":
            section_name = pd._norm(tag.attrs.get("alt") or "")
            banner = tag if section_name.casefold() in _SECTIONS else None
            marker = heading = parent = None
        if not banner:
            continue
        if tag.tag in ("strong", "b") and (marker is None or heading is None):
            heading = tag
        if tag.tag != "a":
            continue
        name = (tag.attrs.get("name") or "").lstrip("#")
        href = tag.attrs.get("href") or ""
        if name or href.lower() in ("#contents", "#top"):
            # A sub-item such as 17_1 has a plain-text label in its own
            # paragraph. Only its immediately preceding numbered group can
            # supply the heading, never an unrelated earlier item.
            item = _ITEM.fullmatch(name)
            if item and names[name] == 1 and name == item[1]:
                parent = name
                marker = tag
                if heading and heading.end <= tag.start:
                    heading = None
            elif item and names[name] == 1 and item[1] == parent and heading:
                marker = tag
            else:
                marker = heading = parent = None
            last_field = -1
            continue
        if not (marker and heading and href):
            continue
        title_line = max(heading.line, marker.line)
        label = lines[title_line]
        group = page.text(heading)
        if (not label or not group or pd._ERROR.fullmatch(label) or pd._ERROR.fullmatch(group)
                or group not in lines[heading.line]):
            continue
        if page.text(tag) != href or lines[tag.line] != href:
            continue
        # The URL must immediately follow its title. Grouped reviews can
        # have consecutive titled address pairs, ending at the first gap.
        if tag.line == title_line + 1:
            listing = label
        elif (last_field != title_line + 1
              and tag.line == (last_field if last_field >= 0 else title_line) + 2):
            listing = lines[tag.line-1]
            if not listing or pd._ERROR.fullmatch(listing):
                continue
            if last_field < 0 and not _grouped(label, group, listing):
                continue
        else:
            continue
        if re.match(r"https?://", listing, re.I):
            continue
        entry = pd._entry(page, url, tag, RECIPE, edition.year,
                          edition=edition.isoformat(), subject=subject, issue=title,
                          section=section_name, item=marker.attrs["name"], listing=listing,
                          group=group, item_title=label,
                          entry_location=(f"section {banner.at}, item {marker.at}, heading {heading.at}, "
                                          f"a[href] {tag.at}"),
                          date_basis=f"{title}, masthead {masthead.at} {page.text(masthead)} and issue path {url}")
        if entry:
            last_field = tag.line
            result.append(entry)
    return result
