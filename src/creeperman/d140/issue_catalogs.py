"""Catalogs link to indexes. No press release or monthly contents URL is a website record."""
from __future__ import annotations

from html.parser import HTMLParser
import re

from .common import require
from .publisher_directories import _Page

WEBBY = {
    "webby98": (1998, "1998-webby-awards-unveil-winners", "1998 Webby Awards Unveil Winners"),
    "webby00": (2000, "stars-turn-out-to-honor-the-best-web-sites-of-the-year-at-the-webby-awards-2000",
                "Stars Turn Out to Honor the Best Web Sites of the Year at The Webby Awards 2000"),
}
DLIB = {"dlib98": 1998, "dlib99": 1999, "dlib00": 2000, "dlib01": 2001}
PRESS = "https://www.webbyawards.com/press/press-releases/"
# A nomination list is a separate discovery lead. Never add it to WEBBY,
# which also defines the two approved winner-review originals.
WEBBY_NOMINEES = PRESS+"the-webby-awards-2000-reveal-nominees-for-the-best-web-sites-of-the-year/"
_NOMINEES_TITLE = "The Webby Awards 2000 Reveal Nominees for the Best Web Sites of the Year"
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


class IssueContents(_Page):
    def __init__(self, body):
        self.closed = set()
        super().__init__(body)

    def handle_endtag(self, tag):
        # The shared parser recovers unclosed tags at EOF. An unfinished
        # or nested anchor cannot witness an editorial label.
        if tag == "a":
            anchors = [item for name, item in self.stack if name == "a"]
            if len(anchors) == 1 and anchors[0]:
                self.closed.add(anchors[0].start)
        super().handle_endtag(tag)


def webby_nominees(text, index_hash):
    """Bind the nomination release to the publisher's selected 2000 edition."""
    page = IssueContents(text.encode())
    selected = [(tag.attrs.get("value"), page.text(tag)) for tag in page.find("option")
                if "selected" in tag.attrs]
    if (page.title() != "2000 | The Webby Awards" or selected != [(PAGES["webby00"], "2000")]
            or page.find("base")):
        return None
    for li in page.find("li"):
        links = page.find("a", li)
        if len(links) != 1:
            continue
        link = links[0]
        if (link.start in page.closed and link.has("load-inline")
                and link.attrs.get("href") == WEBBY_NOMINEES and page.text(link) == _NOMINEES_TITLE):
            return dict(origin_family="webbynominees", index=PAGES["webby00"], index_sha256=index_hash,
                        position=list(link.pos), href=link.attrs["href"], title=page.text(link),
                        url=WEBBY_NOMINEES, rank=2, years=[2000])
    return None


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
