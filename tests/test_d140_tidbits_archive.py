"""Weekly issues must be bound to their own archive and article links."""
import hashlib

import pytest

from creeperman.d140.tidbits_archive import ROOT, parse

BASE = "https://tidbits.com/issues/"
NEWER = BASE + "page/90/"
OLDER = BASE + "page/92/"
ISSUE = BASE + "483/"
GUIDE = "https://tidbits.com/1999/05/31/internet-guide/"
OTHER = "https://tidbits.com/1999/05/31/new-machines/"
PAGER = f"""<nav class="c-pagination">
<a href="{BASE}">Newest</a><a href="{NEWER}">Newer</a>
<a href="{OLDER}">Older</a><a href="{BASE}page/123/">Oldest</a></nav>"""


def _header(url, label, stamp="1999-05-31T12:00:00-04:00", visible="31 May 1999", kind="teaser"):
    return f"""<header class="c-{kind}__header">
<time datetime="{stamp}">{visible}</time>
<a href="{url}#discussion">Comments</a>
<h1><a href="{url}">{label}</a></h1></header>"""


ARCHIVE_ROW = _header(ISSUE, "TidBITS#483/31-May-99")
MASTHEAD = _header(ISSUE, "TidBITS#483/31-May-99", kind="post")
ARTICLE = _header(GUIDE, "Internet &amp; directories")


def test_archive_follows_both_adjacent_pages_and_only_verified_issues():
    # Real archive pages contain two matching <title>s, unpadded display
    # dates, a zero-padded abbreviated issue label and full ISO timestamps.
    head = f'<title>Weekly Issues</title><title>Weekly Issues</title><link rel="canonical" href="{ROOT}">'
    spring = _header(BASE + "474/", "TidBITS#474/01-Apr-99", "1999-04-01T12:00:00-05:00", "1 April 1999")
    body = head + ARCHIVE_ROW * 2 + spring + ARTICLE + PAGER * 2
    children, items = parse(ROOT, body.encode())
    assert children == [ISSUE, BASE + "474/", NEWER, OLDER]
    assert not items
    assert parse(ROOT, ARCHIVE_ROW.encode()) == ([ISSUE], [])


@pytest.mark.parametrize("change", [
    ("c-pagination", "unrelated"), ("<nav", "<nav hidden"),
    ("<a ", "<a onclick='x' "), ("<a ", "<a ping='x' "),
    ("page/90/", "page/92/"), ("Newer", "Older"), ("page/90/", "page/90/?src=x"),
    ("page/90/", "page/89/"), ("tidbits.com", "example.org"), ("</nav>", ""),
])
def test_unwitnessed_or_wrong_pagination_does_not_escape(change):
    menu = f'<nav class="c-pagination"><a href="{NEWER}">Newer</a></nav>'
    body = ARCHIVE_ROW + menu.replace(*change)
    assert parse(ROOT, body.encode()) == ([ISSUE], [])


@pytest.mark.parametrize("year,other,allowed", [(1996, 1995, NEWER), (2001, 2002, OLDER)])
def test_stop_only_when_valid_edition_crosses_window(year, other, allowed):
    def entry(n, value):
        return _header(BASE + f"{n}/", f"TidBITS#{n}/01-Jan-{value % 100:02}",
                       f"{value}-01-01T12:00:00-05:00", f"1 January {value}")
    inside, outside = entry(100, year), entry(101, other)
    assert parse(ROOT, (inside + PAGER).encode()) == ([BASE + "100/", NEWER, OLDER], [])
    assert parse(ROOT, (inside + outside + PAGER).encode()) == ([BASE + "100/", allowed], [])
    with pytest.raises(ValueError):
        parse(ROOT, (outside + PAGER).encode())
    with pytest.raises(ValueError):
        parse(BASE + "101/", outside.replace("c-teaser__", "c-post__").encode())


def test_article_bound_to_bytes_and_same_day_issue_prioritises_guides():
    body = (MASTHEAD + _header(OTHER, "New machines") + ARTICLE + PAGER).encode()
    children, (guide, other) = parse(ISSUE, body)
    assert children == []
    assert guide == dict(index=ISSUE, index_sha256=hashlib.sha256(body).hexdigest(),
                         published="1999-05-31", year=1999, url=GUIDE, href=GUIDE,
                         position=[10, 4], rank=2, title="Internet & directories")
    assert other["url"] == OTHER and other["rank"] == 1
    assert parse(ISSUE, (MASTHEAD + ARTICLE * 2).encode())[1][0]["url"] == GUIDE
    assert len(parse(ISSUE, (MASTHEAD + ARTICLE * 2).encode())[1]) == 1


def test_publisher_local_day_is_preserved_across_utc_midnight():
    body = (MASTHEAD + ARTICLE).replace("12:00:00-04:00", "23:55:00-04:00").encode()
    children, (row,) = parse(ISSUE, body)
    assert children == [] and row["published"] == "1999-05-31"


@pytest.mark.parametrize("change", [
    ("1999-05-31", "1999-05-30"), ("31 May 1999", "1 June 1999"),
    ("1999-05-31", "1999-02-31"), ("T12:00:00", "Tbad"),
    ("/05/31/", "/05/30/"), ("tidbits.com", "example.org"),
    ("/internet-guide/", "/internet-guide/?full-text=true"),
    ("<h1><a ", "<h1><a onclick='x' "), ("</header>", ""),
    ("</a></h1>", "</h1>"), ("c-teaser__header", "sidebar"),
])
def test_invalid_article_reference_ignored(change):
    assert parse(ISSUE, (MASTHEAD + ARTICLE.replace(*change)).encode()) == ([], [])


@pytest.mark.parametrize("url,body", [
    (BASE + "482/", MASTHEAD), (ISSUE + "?full-text=true", MASTHEAD),
    (ISSUE, MASTHEAD.replace("#483/", "#480/")), (ISSUE, MASTHEAD * 2),
    (ISSUE, MASTHEAD.replace("/31-May-99", "/31-May-98")),
    (ROOT, ARCHIVE_ROW.replace("31-May-99", "30-May-99") + PAGER),
    (ROOT, f'<link rel="canonical" href="{NEWER}">' + ARCHIVE_ROW),
    (ROOT, '<base href="https://example.org/">' + ARCHIVE_ROW),
])
def test_unverified_or_mismatched_page_is_rejected(url, body):
    with pytest.raises(ValueError):
        parse(url, body.encode())
