"""Identify observed LWN issues by edition. Outbound links are discovery leads."""
from __future__ import annotations

from datetime import date
import re

from .common import require
from .publisher_directories import _MONTHS, _Page


ROOT = "https://lwn.net/archives/"
# Early issues had a single page. From September 1998 the archive lists
# both a front page and an aggregate edition. Select only the latter.
_PATH = (r"/(?:1998/0[1-8][0-3][0-9]/|"
         r"(?:1998/(?:09|1[0-2])|(?:1999|200[01])/(?:0[1-9]|1[0-2]))[0-3][0-9]/bigpage\.php3)")
ROUTE = (_PATH, 2, "R", "software-text", "linux-weekly-news", "global")
_ISSUE = re.compile(re.escape("https://lwn.net") + _PATH)
_DAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()


def check_index(text):
    page = _Page(text.encode())
    titles = page.find("h1")
    require(page.title() == "LWN.net Archives" and len(titles) == 1
            and page.text(titles[0]) == "Welcome to the LWN.net Archives!"
            and any(page.text(h) == "One Big Page" for h in page.find("th")), "wrong LWN archive")


def years(url, label):
    if not _ISSUE.fullmatch(url):
        return ()
    _, _, _, year, stamp, _ = url.split("/")
    try:
        day = date(int(year), int(stamp[:2]), int(stamp[2:]))
    except ValueError:
        return ()
    # An exceptional Wednesday issue exists. Verify the actual weekday
    # printed in the link, instead of assuming a Thursday publication.
    prefix = f"{_DAYS[day.weekday()]}, {_MONTHS[day.month-1]} "
    expected = (f"{prefix}{day.day}, {year}", f"{prefix}{day.day:02d}, {year}")
    return (day.year,) if " ".join(label.split()) in expected else ()
