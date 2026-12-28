"""Verify dated navigation and article links on publisher calendars."""
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
import pytest

from creeperman.d140.technology_archives import parse

CB = "https://www.computerbase.de"
AT = "https://atmarkit.itmedia.co.jp"
CBCAL = CB + "/2001-06/"
ATCAL = AT + "/news/backnumber/2001/01.html"
CBPATH = "/news/apps/neue-version-des-mozilla-browsers.3990/"
ATPATH = "/news/200101/31/websphere.html"
CBROW = f"""
<li><time class="ticker__date" datetime="2001-06-30T19:38:00+02:00">19:38</time>
<div class="ticker__body">
<a class="ticker__article-link" href="{CBPATH}">
<span class="ticker__article-context">News<span>:</span></span>
<span class="ticker__article-heading">Neue Version des Mozilla Browsers</span></a>
<a class="ticker__comment-link" href="/forum/threads/comments.51747/">3</a>
</div></li>"""
CBPAGE = f"""
<title>Archiv Juni 2001 - ComputerBase</title><main id="content">
<h1>Archiv Juni 2001</h1>
<div class="ticker-group">Samstag, 30. Juni 2001</div>
<ul class="ticker">{CBROW}</ul></main>"""
ATPAGE = f"""
<title>2001年1月のニュース一覧 − ＠IT</title>
<div id="centercol"><h1>2001年1月のニュース一覧</h1>
<div id="newsindex"><h2>2001/1/31</h2>
<a href="{ATPATH}"><img src="/news/200101/31/news.jpg"></a>
<ul><li><a href="{ATPATH}">WebSphere Commerce Suite</a></li></ul>
</div></div>"""


def run(name, page, url):
    return list(parse(name, BeautifulSoup(page, "html.parser"), url))


def test_witnessed_shapes():
    assert run("computerbase", CBPAGE, CBCAL) == [
        (CB + CBPATH, "2001-06-30", "Neue Version des Mozilla Browsers")]
    assert run("atmarkit", ATPAGE, ATCAL) == [
        (AT + ATPATH, "2001-01-31", "WebSphere Commerce Suite")]


@pytest.mark.parametrize("old,new", [
    ("Samstag", "Montag"),
    ("30. Juni", "29. Juni"),
    ("2001-06-30", "2001-06-31"),
    ("T19:38", "T19:39"),
    ("2001-06-30", "2000-06-30"),
    ("Juni 2001 -", "Juli 2001 -"),
    ("<li>", "<li hidden>"),
    ("<time ", '<time style="display:none" '),
    ("ticker__article-link", "ticker__comment-link"),
    ("</li>", '<time class="ticker__date">17:39</time></li>'),
])
def test_german_rejects_wrong_date_or_structure(old, new):
    assert not run("computerbase", CBPAGE.replace(old, new), CBCAL)


@pytest.mark.parametrize("old,new", [
    ("2001/1/31", "2001/1/32"),
    ("2001/1/31", "2001/1/30"),
    ("2001/1/31", "2001/2/31"),
    ("2001年1月", "2001年2月"),
    ("</h2>", "</h2><h2>unrelated</h2>"),
    ("<li>", '<li aria-hidden="true">'),
    ("<ul>", "<div>new section</div><ul>"),
    ("</li>", '<a href="/news/200101/31/sunforte.html">Other</a></li>'),
    ("WebSphere Commerce Suite", ""),
])
def test_japanese_rejects_unbound_items(old, new):
    assert not run("atmarkit", ATPAGE.replace(old, new), ATCAL)


@pytest.mark.parametrize("name,host,body,url,article", [
    ("computerbase", CB, CBPAGE, CBCAL, CBPATH),
    ("atmarkit", AT, ATPAGE, ATCAL, ATPATH),
])
def test_no_url_confusion(name, host, body, url, article):
    assert run(name, body.replace(article, host + article), url) == run(name, body, url)
    for href in ["//other.example" + article, host + ".example" + article,
                 "http://" + urlsplit(host).netloc + article, article + "?ref=x",
                 article + "#comments", "/../x" + article, " " + article]:
        assert not run(name, body.replace(article, href), url)
    assert not run(name, '<base href="https://other.example/">' + body, url)
    assert not run(name, body, url + "#last")
    assert not run(name, body, url.replace(host, "https://another.example"))
    assert not run(name, body, url.replace("2001", "2002"))
    assert not run("unknown", body, url)


def test_conflicting_links_are_not_selected():
    repeated = CBPAGE.replace(CBROW, CBROW + CBROW)
    assert run("computerbase", repeated, CBCAL) == run("computerbase", CBPAGE, CBCAL)
    conflict = CBPAGE.replace(CBROW, CBROW + CBROW.replace("Mozilla", "Other"))
    assert not run("computerbase", conflict, CBCAL)


def test_archives_reject_foreign_year_label_and_unwitnessed_neighbors():
    page = """<title>Archiv - ComputerBase</title><main id="content"><h1>Archiv</h1>
    <ul class="archive-index"><li class="archive-index__group">
    <h2 class="archive-index__group-title">2001</h2>
    <ul class="archive-index__group-months">
    <li><a href="/2001-06/">Juni 2001</a></li>
    <li><a href="/2001-07/">Mai 2001</a></li>
    <li><a href="/2000-06/">Juni 2000</a></li>
    <li><a href="//other.example/2001-08/">August 2001</a></li></ul></li></ul></main>"""
    assert run("computerbase", page, CB + "/archiv/") == [(CBCAL, None, "Juni 2001")]
    menu = """<div id="bknum-menu"><dl>
    <dd><a href="/news/backnumber/2001/01.html">1月</a></dd>
    <dd><a href="/news/backnumber/2001/03.html">2月</a></dd>
    <dd><a href="/news/backnumber/2001/06.html">6月</a></dd>
    <dd><a href="/news/backnumber/2002/12.html">2002年</a></dd>
    </dl></div>"""
    assert run("atmarkit", ATPAGE.replace("<h1>", menu + "<h1>"), ATCAL)[1:] == [
        (AT + "/news/backnumber/2001/06.html", None, "2001年6月")]
