"""Publication dates and continuation links must be present on the paid index."""
from hashlib import sha256

import pytest

pytest.importorskip("bs4")
from creeperman.d140 import publication_calendar as calendar


_PERL = "https://www.perl.com/authors/mark-jason-dominus/page/2/"
_NEXT = "https://www.perl.com/authors/mark-jason-dominus/page/3/"
_PATH = "/pub/1999/10/p5pdigest/THISWEEK-19991031.html/"
_ARTICLE = f"""<article>
<a href="{_PATH}" rel="bookmark" title="Link to This Week on p5p 1999/10/31">
<h2 class="blog-post-title">This Week on p5p 1999/10/31</h2></a>
<p class="blog-post-meta">Nov 3, 1999 by <a href="/authors/mark-jason-dominus">Mark-Jason Dominus</a></p>
<a class="moretag" href="https://www.perl.com{_PATH}">Read it</a></article>"""
_AUTHOR = f"""<head><title>Mark-Jason-Dominus - Page 2</title>
<link rel="canonical" href="{_PERL}"><link rel="next" href="{_NEXT}"></head>
{_ARTICLE}
<nav id="nav-below"><div class="older">
<a href="/authors/mark-jason-dominus/page/3/">&laquo; Older Posts</a></div></nav>"""

_SE1 = "https://se1direct.co.uk/issues/years/2000"
_ISSUE = '<li><a href="/issues/001">Issue 1 - 10 April 2000</a></li>'
_LONDON = f"""<title>2000 archive | SE1 Direct</title>
<main id="main"><h1>2000 archive</h1><div class="years">
<a href="/issues/years/2001">2001</a><a href="/issues/years/2002">2002</a></div>
<ul class="issue-list">{_ISSUE}</ul></main>"""


def test_perl_uses_byline_and_requires_printed_navigation():
    articles, siblings = calendar.parse(_PERL, _AUTHOR.encode())
    assert siblings == [_NEXT]
    assert len(articles) == 1
    assert articles[0]["url"] == "https://www.perl.com"+_PATH
    assert articles[0]["published"] == "1999-11-03"
    assert articles[0]["index_sha256"] == sha256(_AUTHOR.encode()).hexdigest()
    for old, new in [(_NEXT, "https://example.com/"), ("Older Posts", "Sponsors"), ("page/3/", "page/4/")]:
        changed = _AUTHOR.replace(old, new).encode()
        expected = dict(articles[0], index_sha256=sha256(changed).hexdigest())
        assert calendar.parse(_PERL, changed) == ([expected], [])


@pytest.mark.parametrize("old,new", [
    ("Nov 3", "Feb 30"), ("Nov 3, 1999", "Nov 3, 2002"), ("Nov 3", "Aug 3"),
    ("by <a", "updated <a"), ("Mark-Jason Dominus", "Another Author"),
    ("https://www.perl.com/pub", "https://example.com/pub"), ("<article>", "<article hidden>"),
    ("rel=\"bookmark\"", 'rel="nofollow"'), ("THISWEEK-19991031", "../THISWEEK-19991031"),
    ("<article>", "<article><p class='blog-post-meta'>Nov 2, 1999 by Mark-Jason Dominus</p>"),
])
def test_perl_rejects_unbound_dates_and_targets(old, new):
    assert calendar.parse(_PERL, _AUTHOR.replace(old, new).encode()) == ([], [_NEXT])


def test_london_preserves_zero_padded_url_and_rejects_conflicting_dates():
    rows, siblings = calendar.parse(_SE1, _LONDON.encode())
    assert siblings == [_SE1[:-1]+"1"]
    assert [(r["url"], r["published"]) for r in rows] == [("https://se1direct.co.uk/issues/001", "2000-04-10")]
    extra = _ISSUE.replace("10 April", "15 April")
    assert calendar.parse(_SE1, _LONDON.replace(_ISSUE, _ISSUE+extra).encode()) == ([], siblings)


@pytest.mark.parametrize("old,new", [
    ("Issue 1", "Issue 2"), ("issues/001", "issues/1"), ("issues/001", "issues/001?new=1"),
    ("April 2000", "April 2001"), ("10 April", "31 April"), ("<li>", "<li aria-hidden='true'>"),
    ("/issues/001", "https://example.com/issues/001"), ("issue-list", "navigation"),
])
def test_london_rejects_unmatched_issue_links(old, new):
    assert not calendar.parse(_SE1, _LONDON.replace(old, new).encode())[0]


@pytest.mark.parametrize("root,html", [(_SE1, _LONDON), (_PERL, _AUTHOR)])
def test_wrong_index_location(root, html):
    for other in [root+"?bad=1", root.replace("https:", "http:"), root.replace("2000", "2001").replace("page/2", "page/3")]:
        assert calendar.parse(other, html.encode()) == ([], [])
    assert calendar.parse(root, ("<base href='https://example.org/'>"+html).encode()) == ([], [])


_MONTH = "https://www.steevithak.com/1999/12/"
_POST = _MONTH+"31/a-post/"
_SIDEBAR = "https://www.steevithak.com/2001/03/"
_WEBLOG = f"""<meta charset="utf-8">
<title>December | 1999 | Steevithak of the Internet</title>
<h1 class="page-title">Monthly Archives: <span>December 1999</span></h1>
<div id="content"><article class="post"><header class="entry-header">
<h1 class="entry-title"><a rel="bookmark" href="{_POST}">A post</a></h1>
<div class="entry-meta"><a rel="bookmark" href="{_POST}"><time class="entry-date"
datetime="1999-12-31T18:33:00-06:00">31 December, 1999</time></a></div>
</header></article></div>
<nav><div class="nav-previous"><a href="{_MONTH}page/2/"><span>←</span> Older posts</a></div></nav>
<aside class="widget_archive"><ul><li><a href="{_SIDEBAR}">March 2001</a></li>
<li><a href="https://www.steevithak.com/2002/04/">April 2002</a></li></ul></aside>"""


def test_steev_local_publication_and_monthly_archives():
    rows, more = calendar.parse(_MONTH, _WEBLOG.encode())
    assert [(r["url"], r["published"]) for r in rows] == [(_POST, "1999-12-31")]
    assert set(more) == {_SIDEBAR, _MONTH+"page/2/"}
    second = _WEBLOG.replace("Internet</title>", "Internet | Page 2</title>").replace("March 2001", "March 1999")
    assert calendar.parse(_MONTH+"page/2/", second.encode())[1] == []
    assert calendar.parse(_MONTH, second.encode()) == ([], [])


@pytest.mark.parametrize("old,new", [
    ("31 December, 1999", "20 December, 1999"), ("T18:33", "T26:33"),
    ("1999-12-31", "2000-12-31"), ("31/a-post", "30/a-post"),
    (_POST, "https://example.org/1999/12/31/a-post/"), ("December 1999", "November 1999"),
    ("entry-title", "entry-content"), ("<header", "<header hidden"),
])
def test_steev_requires_agreeing_article_and_calendar_dates(old, new):
    assert not calendar.parse(_MONTH, _WEBLOG.replace(old, new).encode())[0]


_FM = "https://followmehere.com/2000/03/"
_FM_PAGE = ("""<meta charset="utf-8">
<title>March | 2000 | Follow Me Here…</title>
<h1 class="page-title">Monthly Archives: <span>March 2000</span></h1>
<div id="content"><article class="post" id="post-877"><header class="entry-header">
<h1 class="entry-title"><a rel="bookmark" href="https://followmehere.com/2000/03/31/877/"></a></h1>
<div class="entry-meta"><a rel="bookmark" href="https://followmehere.com/2000/03/31/877/">
<time class="entry-date" datetime="2000-03-31T23:24:00-05:00">31 Mar 00</time></a></div>
</header></article></div>
<div><table><caption>March 2000</caption></table>
<nav class="wp-calendar-nav"><span><a href="https://followmehere.com/2000/02/">« Feb</a></span>
<span><a href="https://followmehere.com/2000/04/">Apr »</a></span></nav></div>""")


def test_fmhere_requires_post_id_and_preserves_date_without_a_headline():
    rows, more = calendar.parse(_FM, _FM_PAGE.encode())
    assert [(r["url"], r["published"]) for r in rows] == [(_FM+"31/877/", "2000-03-31")]
    assert rows[0]["title"] == "Follow Me Here… 31 Mar 00 post-877"
    assert set(more) == {"https://followmehere.com/2000/02/", "https://followmehere.com/2000/04/"}
    for old, new in [("post-877", "post-88"), ("31 Mar 00", "31 Mar 01"), ("/877/", "/876/"),
                     ("/877/", "/another/"), ("31 Mar 00", "1 Apr 00")]:
        assert calendar.parse(_FM, _FM_PAGE.replace(old, new).encode()) == ([], more)


def test_fmhere_month_navigation_is_bound_to_visible_calendar():
    for old, new in [("2000/04/", "2001/04/"), ("Apr »", "Dec »"),
                     ("2000/04/", "2000/05/"), ("https://followmehere.com/2000/04/", "https://example.org/")]:
        assert calendar.parse(_FM, _FM_PAGE.replace(old, new).encode())[1] == ["https://followmehere.com/2000/02/"]
    assert calendar.parse(_FM, _FM_PAGE.replace("<caption>March", "<caption>May").encode())[1] == []
