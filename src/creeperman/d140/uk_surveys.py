"""UKOLN's dated institutional search engine surveys. Survey rows need review."""
import hashlib
from urllib.parse import urljoin

from .common import require
from .publisher_directories import _Page

ROOT = "https://www.ukoln.ac.uk/web-focus/surveys/uk-he-search-engines/"
_EDITIONS = {"January 2000": "jan2000", "August 2000": "aug2000",
             "January 2001": "jan2001", "June 2001": "jun2001"}
_ISSUES = {ROOT+"survey-"+slug+".html": when for when, slug in _EDITIONS.items()}


def issue(url):
    return _ISSUES.get(url)


def candidates(body):
    page = _Page(body.decode("latin1").encode())
    require(page.title() == "UKOLN - UK Web Focus - Survey of Search Engines on UK University Web Sites",
            "wrong institutional survey index")
    found = {}
    for dt in page.find("dt"):
        if dt.end >= len(page.tags):
            continue
        dd = page.tags[dt.end]
        links = page.find("a", dd)
        if dd.tag != "dd" or len(links) != 1 or page.text(links[0]) != "[Survey]":
            continue
        a, = links
        href = a.attrs.get("href")
        if not href or not href.startswith(("survey-", ROOT, ROOT.replace("https:", "http:"))):
            continue
        url = urljoin(ROOT, href).replace("http://", "https://", 1)
        edition = issue(url)
        if edition and page.text(dt) == f"Survey data ({edition})":
            found[url] = dict(url=url, rank=3, year=int(edition[-4:]), index=ROOT,
                              index_sha256=hashlib.sha256(body).hexdigest(), href=href,
                              position=list(a.pos), title=page.text(dt))
    return list(found.values())
