"""Per-listing dates in the archived Birzeit University Complete Guide.

The mirror marks obsolete links and rewrites some URLs to local copies.
Never undo a rewrite. Only a matching printed address and original external
href can identify the website. Directory dates apply to individual reviews.
"""
from __future__ import annotations

from datetime import date, datetime
import hashlib
import re

from .common import require
from .ncsa_directory import _match
from .publisher_directories import _entry, _ERROR, _MONTHS, _norm, _Page

RECIPE = "birzeit-guide-v1"
_BASE = "https://palestineonline.net"
_DIR = "/sites/birzeit.edu/links/"
ROOT = _BASE + _DIR + "index.html"
_CATEGORIES = {
    "anr": "Academic & Research",
    "anc": "Arts & Culture",
    "bnc": "Business & Economy",
    "gns": "Government & Services",
    "hr": "Human Rights",
    "ind": "Industry & Products",
    "inc": "Internet & Computers",
    "nnm": "News & Media",
    "om": "Online Memorials",
    "ona": "Organisations & Associations",
    "ph": "Personal Homepages",
    "pp": "Political Parties",
    "snu": "Schools & Universities",
    "ti": "Tourist Information",
}
ROUTE = (re.escape(_DIR) + "(" + "|".join(_CATEGORIES) + r")\.html",
         3, "A5", "directory", "birzeit-guide", "global")
_CATEGORY = re.compile(re.escape(_BASE) + ROUTE[0])


def check_index(text):
    page = _Page(text.encode())
    bodies = page.find("body")
    require(page.title() == "The Complete Guide to Palestine's Websites" and len(bodies) == 1
            and bodies[0].attrs.get("data-wayback-url") ==
            "https://web.archive.org/web/20000815060916id_/http://www.birzeit.edu:80/links/"
            and "CATEGORY INDEX:" in page.text(bodies[0]), "wrong Birzeit guide")


def _label(text):
    # The navigation bar breaks long category labels with BRs.
    return "".join(text.casefold().split()).replace("&", "and")


def years(url, label):
    category = _CATEGORY.fullmatch(url)
    if category and _label(label) == _label(_CATEGORIES[category[1]]):
        # Capture year of the directory index only. A listing has its own date.
        return (2000,)
    return ()


_CAPTURE = re.compile(r"https://web\.archive\.org/web/([0-9]{14})id_/"
                      r"http://www2?\.birzeit\.edu(?::80)?/links/([a-z]+)\.html")
_FIELD = re.compile(r"(Added to Complete Guide|Review (?:last )?updated):? "
                    r"([0-9]{1,2}) ([A-Za-z]+) ([0-9]{4})\b", re.I)


def _dates(text, captured):
    stamps = {}
    for part in range(2):
        m = _FIELD.match(text)
        if not m or m[3] not in _MONTHS:
            return None
        try:
            day = date(int(m[4]), _MONTHS.index(m[3])+1, int(m[2]))
        except ValueError:
            return None
        key = "added" if m[1].lower().startswith("added") else "reviewed"
        if key in stamps or day > captured:
            return None
        stamps[key] = day
        text = text[m.end():]
        if text in ("", "."):
            break
        sep = re.match(r"(?: / |[.,]? )", text)
        if not sep or part:
            return None
        text = text[sep.end():]
    if len(stamps) == 2 and stamps["added"] > stamps["reviewed"]:
        return None
    # A later edit can replace the original address. Preserve both dates
    # in the witness but only propose the observed edition of the review.
    day = stamps.get("reviewed") or stamps["added"]
    if 1996 <= day.year <= 2001:
        return day, {k: d.isoformat() for k, d in stamps.items()}


def _listing(page, field):
    links = page.find("a", field)
    if len(links) != 1:
        return None
    link, = links
    name = _norm("".join(page.parts[field.text_start:link.text_start]))
    href = link.attrs.get("href") or ""
    address = page.text(link)
    if (not name.endswith(":") or not name[:-1].strip() or _ERROR.fullmatch(name[:-1].strip())
            or _norm("".join(page.parts[link.text_end:field.text_end]))
            or not re.match(r"https?://", href, re.I) or not href.isascii() or len(href) > 16384
            or re.search(r"[\x00-\x20\x7f]", href) or re.match(r"https?://[^/?#]*@", href, re.I)
            or not _match(href, address)):
        return None
    return name[:-1].strip(), link, address


def entries(url, body):
    require(isinstance(body, bytes), "Birzeit directory requires original bytes")
    match = _CATEGORY.fullmatch(url)
    if not match:
        return []
    try:
        page = _Page(body)
    except UnicodeDecodeError:
        page = _Page(body.decode("latin1").encode())
        page.sha256 = hashlib.sha256(body).hexdigest()
    bodies = page.find("body")
    if (len(bodies) != 1 or _label(page.title()) != _label("Complete Guide - "+_CATEGORIES[match[1]])):
        return []
    original = bodies[0].attrs.get("data-wayback-url") or ""
    stamp = _CAPTURE.fullmatch(original)
    if not stamp or stamp[2] != match[1]:
        return []
    try:
        captured = datetime.strptime(stamp[1], "%Y%m%d%H%M%S").date()
    except ValueError:
        return []
    # A listing starts in a bold name/address field and ends with the
    # review's bold date and 'Top of page' link. Never cross this boundary.
    result = []
    listing = field = None
    for tag in page.within(bodies[0]):
        if tag.tag in ("h3", "h4") and "NO LONGER" in page.text(tag).upper():
            break
        if tag.tag == "b":
            if page.text(tag) == "CATEGORY INDEX:":
                break
            current = _listing(page, tag)
            if current:
                listing, field = current, None
            elif listing and not field and _FIELD.match(page.text(tag)):
                field = tag
            else:
                listing = field = None
            continue
        if tag.tag == "a" and listing and tag.start == listing[1].start:
            continue
        # Some academic reviews display a local Golden Olive badge before
        # their text. Its link and artwork never receive the review date.
        if (tag.tag == "a" and listing and not field and tag.attrs.get("href") == _DIR+"goldeno.html"
                and not page.text(tag) and tag.end == tag.start+2 and page.tags[tag.start+1].tag == "img"
                and page.tags[tag.start+1].attrs.get("src") in
                (_DIR+"images/goldeno98.gif", _DIR+"images/tree2.gif")):
            continue
        if tag.tag not in ("a", "h2", "h3", "h4", "hr", "p", "br"):
            continue
        if (tag.tag == "a" and listing and field and field.end == tag.start
                and tag.attrs.get("href") == "#top" and page.text(tag) == "Top of page."
                and not _norm("".join(page.parts[field.text_end:tag.text_start]))):
            dates = _dates(page.text(field), captured)
            if dates:
                day, stamps = dates
                name, link, address = listing
                entry = _entry(page, url, link, RECIPE, day.year, edition=day.isoformat(), issue=page.title(),
                               listing=name, displayed_url=address, guide_dates=stamps, mirror_original=original,
                               entry_location=f"review a[href] {link.at}", date_location=field.at,
                               date_basis=f"{page.title()}, b {field.at} {page.text(field)}")
                if entry:
                    result.append(entry)
        listing = field = None
    return result
