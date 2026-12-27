"""Catalogs link to indexes. No press release or monthly contents URL is a website record."""
from __future__ import annotations

from html.parser import HTMLParser
import re

from .common import require

WEBBY = {
    "webby98": (1998, "1998-webby-awards-unveil-winners", "1998 Webby Awards Unveil Winners"),
    "webby00": (2000, "stars-turn-out-to-honor-the-best-web-sites-of-the-year-at-the-webby-awards-2000",
                "Stars Turn Out to Honor the Best Web Sites of the Year at The Webby Awards 2000"),
}
DLIB = {"dlib98": 1998, "dlib99": 1999, "dlib00": 2000, "dlib01": 2001}
PRESS = "https://www.webbyawards.com/press/press-releases/"
ARCHIVE = "https://www.dlib.org/"
CATALOGS = {"webby": PRESS, **{"dlibyear"+k[-2:]: ARCHIVE+f"back{y}.html" for k, y in DLIB.items()}}
# Allowlist only. Each child requires an observed, same-edition catalog entry.
MONTHS = "January February March April May June July August September October November December".split()
PAGES = {k: PRESS+str(year)+"/" for k, (year, _, _) in WEBBY.items()}
ISSUES = {}
for family, year in DLIB.items():
    for number, month in enumerate(MONTHS, 1):
        if number == 8:  # Combined July/August issue.
            continue
        key = family if number == 1 else family+f"{number:02d}"
        path = f"dlib/{month.lower()}{year%100:02d}/{number:02d}"
        PAGES[key] = ARCHIVE+path+"contents.html"
        ISSUES[key] = (family, number, "July/August" if number == 7 else month)


def original_pattern(family):
    paths = [PAGES[k][len(ARCHIVE)-1:].replace("contents.html", "clips.html")
             for k, (base, _, _) in ISSUES.items() if base == family]
    return "|".join(map(re.escape, paths))


class _Catalog(HTMLParser):
    def __init__(self, key):
        super().__init__()
        self.key = key
        self.pages = set()
        self.paragraph = self.capture = None

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "p":
            self.paragraph = [] if fields.get("class") == "archive" else None
        if tag in ("option", "a"):
            self.capture = None
            field = "href" if tag == "a" else "value"
            if len(fields) == len(attrs) and fields.get(field):
                self.capture = tag, fields[field], []

    def handle_data(self, text):
        if self.capture:
            self.capture[2].append(text)
        elif self.paragraph is not None:
            self.paragraph.append(text)

    def handle_endtag(self, tag):
        if tag == "p":
            self.paragraph = None
        if not self.capture or self.capture[0] != tag:
            return
        _, url, text = self.capture
        self.capture = None
        label = " ".join("".join(text).split())
        if self.key == "webby":
            for key, (year, _, _) in WEBBY.items():
                if tag == "option" and url == PAGES[key] and label == str(year):
                    self.pages.add(key)
        elif self.paragraph is not None and tag == "a" and label == "Full Contents":
            header = " ".join("".join(self.paragraph).split())
            for key, (family, number, month) in ISSUES.items():
                if self.key != "dlibyear"+family[-2:] or ARCHIVE+url != PAGES[key]:
                    continue
                year = DLIB[family]
                issue = "7/8" if number == 7 else str(number)
                if re.fullmatch(rf"{month} {year} [–-] Volume {year-1994} Issue {issue} \[", header):
                    self.pages.add(key)


def children(key, text):
    require(key in CATALOGS, "unknown archive")
    parser = _Catalog(key)
    parser.feed(text)
    parser.close()
    return parser.pages
