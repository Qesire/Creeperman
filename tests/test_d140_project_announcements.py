"""HyperKitty archive witnesses. Synthetic threads and no HTTP."""
import hashlib

import pytest

from creeperman.d140.project_announcements import HOPS, ROOTS, category, parse
from creeperman.d140 import source_tree

ROOT = ROOTS["pymail"]
HOST = "https://mail.python.org"
LIST = "/archives/list/python-announce-list@python.org/"
TITLE = "<title>Mailman 3 December 2000 - Python-announce-list - python.org</title><h2>December 2000</h2>"
MONTHS = f"""<ul class=dropdown-menu aria-labelledby=navbarMonthsListDrop>
<li class=dropdown-header><a>----- 2001 -----</a></li>
<li><a class=dropdown-item href="{LIST}2001/1/">January</a></li>
<li><a class=dropdown-item href="{LIST}2001/1/">January</a></li>
<li><a class=dropdown-item href="{LIST}2001/2/">January</a></li>
<li><a class=dropdown-item href="{LIST}2000/2/">February</a></li>
<li><a class=dropdown-item href="{LIST}2001/3/?page=3">March</a></li>
<li class=dropdown-header><a>----- 2000 -----</a></li>
<li><a class=dropdown-item href="{LIST}2000/12/">December</a></li>
<li hidden><a class=dropdown-item href="{LIST}2000/11/">November</a></li>
<li class=dropdown-header><a>----- 1996 -----</a></li>
<li><a class=dropdown-item href="{LIST}1996/4/">April</a></li>
<li class=dropdown-header><a>----- 1995 -----</a></li>
<li><a class=dropdown-item href="{LIST}1995/4/">April</a></li>
</ul>"""
PAGER = """<nav aria-label="Page navigation">
<span class=page-link aria-current=true>1</span>
<a href="?page=2" class=page-link>2</a>
<a href="?page=3" class=page-link>3</a>
<a href="?page=2" class=page-link>Older &rarr;</a>
</nav>"""
LINK = '<a href="https://project.example.org/" rel=nofollow>https://project.example.org/</a>'


def _thread(key, title, description=""):
    return f"""<div class=thread>
<a name="{key*32}" href="{LIST}thread/{key*32}/" class=thread-title>{title}</a>
<span class=thread-date title="Dec. 7, 2000, 3 a.m.">Dec. 7, 2000</span>
<div class=thread-email-content><span class=expander>{description} {LINK}</span></div>
</div>"""


ITEM = _thread("A", "Python-URL! weekly links")


def test_root_calendar_agrees_with_its_year_and_month_and_never_returns_to_self():
    assert HOPS["pymail"] == 1
    children, rows = parse("pymail", ROOT, (TITLE+MONTHS+PAGER).encode())
    assert not rows
    assert children == [ROOT+"?page=2", HOST+LIST+"2001/1/", HOST+LIST+"1996/4/"]
    # A witnessed child only continues its own month, even if the global
    # menu appears again. A numbered shortcut never substitutes for Older.
    january = TITLE.replace("December 2000", "January 2001")
    assert parse("pymail", children[1], (january+MONTHS+PAGER).encode())[0] == [children[1]+"?page=2"]
    last = PAGER.replace("true>1", "true>2").replace("Older", "Newer")
    assert parse("pymail", children[0], (TITLE+MONTHS+last).encode()) == ([], [])


@pytest.mark.parametrize("href", ["?page=1", "?page=3", "?page=2&count=20", "?page=2#x",
                                  "//elsewhere.example/?page=2", LIST+"2000/11/?page=2"])
def test_no_paging_guess_or_cross_month_shortcut(href):
    pager = PAGER.replace("?page=2", href)
    assert parse("pymail", ROOT, (TITLE+pager).encode()) == ([], [])


def test_witnesses_rank_resource_roundups_then_project_sites_then_linked_releases():
    body = (TITLE+"\n"+ITEM+_thread("B", "[Module] Example 1.0")
            +_thread("C", "ANNOUNCE: project", "Project home page")+ITEM).encode()
    children, (guide, project, module) = parse("pymail", ROOT, body)
    assert not children
    path = LIST+"thread/"+"A"*32+"/"
    assert guide == dict(index=ROOT, index_sha256=hashlib.sha256(body).hexdigest(), position=[3, 0],
                         href=path, url=HOST+path, title="Python-URL! weekly links",
                         year=2000, last_activity="2000-12-07", rank=3)
    assert project["rank"] == 2 and module["rank"] == 1
    assert all(item["url"].startswith(HOST+LIST+"thread/") for item in (guide, project, module))
    assert category("pymail", guide["url"]) == ("announcements", "us")
    leaf = source_tree.classify(dict(format="html", contract="directory-pymail-v1", provider="python",
                                     origin_family="pymail", source_url=guide["url"]))
    assert (leaf.series, leaf.rank, leaf.role, leaf.year) == ("pymail", "R", "reference", None)
    for url in (ROOT, guide["url"]+"?x", guide["url"].replace("A", "1"), HOST+path.replace("list@", "other@"),
                guide["url"].replace("mail.python.org", "example.org")):
        assert category("pymail", url) is None


@pytest.mark.parametrize("bad", [
    ITEM.replace("Dec. 7", "Dec. 32"), ITEM.replace("Dec.", "Nov."), ITEM.replace("2000", "2001"),
    ITEM.replace("Dec. 7", "Dec. 8", 1), ITEM.replace('name="A', 'name="B'), ITEM.replace("thread/A", "thread/1"),
    ITEM.replace(LIST, "//example.org"+LIST), ITEM.replace("<a name", "<a onclick='x' name"),
    ITEM.replace("</a>", "", 1), ITEM.replace(LINK, "")+LINK, ITEM.replace(LINK, "<span hidden>"+LINK+"</span>"),
    ITEM.replace("project.example.org", "mail.python.org"), ITEM.replace('org/"', 'org/archive.zip"'),
    ITEM.replace("Python-URL! weekly links", "General question"), ITEM.replace("Python-URL!", "Re: Python-URL!"),
    "<nav>"+ITEM+"</nav>", "<footer>"+ITEM+"</footer>", ITEM+ITEM.replace("Dec. 7", "Dec. 8"),
])
def test_only_a_complete_consistent_reference_bearing_thread_is_an_original(bad):
    assert parse("pymail", ROOT, (TITLE+bad).encode()) == ([], [])


@pytest.mark.parametrize("url,page", [
    (ROOT.replace("mail.python.org", "other.example.org"), TITLE),
    (ROOT.replace("announce", "other"), TITLE), (ROOT.replace("2000", "2002"), TITLE.replace("2000", "2002")),
    (ROOT+"?page=1", TITLE), (ROOT+"?page=2", TITLE), (ROOT+"?page=2", TITLE+PAGER),
    (ROOT+"#footer", TITLE), (ROOT, TITLE.replace("December", "November")),
    (ROOT, TITLE+'<base href="https://example.org/">'),
])
def test_reject_wrong_archive_edition_or_unconfirmed_current_page(url, page):
    with pytest.raises(ValueError):
        parse("pymail", url, (page+ITEM).encode())
