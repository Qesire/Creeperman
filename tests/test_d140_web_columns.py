"""Dated press and newsletter witnesses remain reference leads."""
import hashlib

import pytest

from creeperman.d140 import web_columns as columns

GUARDIAN = columns.ROOTS["guardian"]
OLDER = "https://www.theguardian.com/theguardian/technologyguardian/1999/jun/17/all"
STORY = "https://www.theguardian.com/technology/1999/jun/24/onlinesupplement1"
EDITION = ('<title>Technology Guardian | Technology | The Guardian</title>'
           '<div class="fc-container__header__title"><span class="fc-today__sub">24 June 1999</span></div>\n')
CARD = ('<div class="fc-item__content"><h3 class="fc-item__title">'
        f'<a data-link-name="article" href="{STORY}">Web watch</a></h3></div>')
BLOG = columns.ROOTS["attivo"]
JAN = BLOG+"01/"
ISSUE = JAN+"ixt-guida-geocities-in-italiano-111998.html"
HEAD = "<title>Il Disinformatico: 1998</title>"
POST = ('<div class="date-outer"><h2 class="date-header">1998/01/01</h2>'
        f'<h3 class="post-title"><a href="{ISSUE}">[IxT] Guida a Geocities</a></h3></div>')


def test_guardian_retains_the_calendar_and_original_position():
    pager = (f'<div class="pagination"><a rel="prev" href="{OLDER}">Older</a>'
             f'<a rel="next" href="{OLDER}">Newer</a>'
             f'<a rel="next" href="{GUARDIAN.replace("24/all", "25/altdate")}">Newer</a></div>')
    body = (EDITION + CARD + CARD + pager).encode()
    children, articles = columns.parse("guardian", GUARDIAN, body)
    assert children == [OLDER]
    assert articles == [dict(index=GUARDIAN, index_sha256=hashlib.sha256(body).hexdigest(),
                             position=[2, CARD.index("<a ")], title="Web watch", url=STORY, href=STORY,
                             year=1999, published="1999-06-24", rank=3)]
    assert columns.category("guardian", STORY) == ("technology-guardian", "uk")
    for bad in (GUARDIAN, STORY+"#next", STORY.replace("/24/", "/31/"), STORY.replace("1999", "2002")):
        assert columns.category("guardian", bad) is None
    with pytest.raises(ValueError):
        columns.parse("guardian", OLDER, body)


@pytest.mark.parametrize("card", [
    CARD.replace("/24/", "/25/"), CARD.replace("www.", "other."), CARD.replace("<a ", "<a onclick='x' "),
    CARD.replace("<h3 ", "<h3 hidden "), CARD.replace("Web watch", "Music"), CARD.replace("</a>", ""),
    CARD + CARD.replace("Web watch", "Web directory"),
])
def test_guardian_rejects_stale_hidden_and_conflicting_entries(card):
    assert columns.parse("guardian", GUARDIAN, (EDITION+card).encode()) == ([], [])


def test_newsletter_archive_skips_complete_months_and_follows_only_observed_links():
    older = "https://attivissimo.blogspot.com/1997/12/"
    def month(url, text, count):
        return (f'<a class="post-count-link" href="{url}">{text}</a>'
                f'<span class="post-count">({count})</span>')

    widget = ('<aside><div id="BlogArchive1" class="widget BlogArchive">'
              + month(JAN, "gennaio", 1) + month(older, "dicembre", 8)
              + month(BLOG+"02/", "gennaio", 1) + month(older.replace("1997", "2002"), "dicembre", 4)
              + month(JAN+"?q=1", "gennaio", 2) + '</div></aside>')
    children, rows = columns.parse("attivo", BLOG, (HEAD+POST+widget).encode())
    assert children == [older]
    assert [r["url"] for r in rows] == [ISSUE]
    assert columns.category("attivo", ISSUE) == ("ixt", "it")
    assert columns.category("attivo", JAN) is None
    partial = widget.replace("(1)", "(2)")
    assert columns.parse("attivo", BLOG, (HEAD+POST+POST+partial).encode())[0] == [JAN, older]
    monthly = HEAD.replace("1998", "gennaio 1998") + POST + widget
    children, rows = columns.parse("attivo", JAN, monthly.encode())
    assert children == []
    assert [r["published"] for r in rows] == ["1998-01-01"]
    with pytest.raises(ValueError):
        columns.parse("attivo", BLOG, monthly.encode())


@pytest.mark.parametrize("post", [
    POST.replace("01/01", "02/30"), POST.replace("1998/01/01", "1998/02/01"),
    POST.replace("ixt-", "other-"), POST.replace("[IxT]", "[Ad]"), POST.replace(".html", ".html#anchor"),
    "<aside>"+POST+"</aside>", POST.replace("href", "ping='tracker' href"),
    POST + POST.replace("1998/01/01", "1998/01/04"),
])
def test_newsletter_requires_a_consistent_issue_and_day(post):
    assert columns.parse("attivo", BLOG, (HEAD+post).encode()) == ([], [])


def test_one_original_seen_in_two_editions_creates_only_one_reference_task(tmp_path):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree
    from creeperman.d140.common import database, decode
    from test_d140_feed_fairness import _specialist

    hub = _specialist(tmp_path, "attivo")
    for url, heading in ((BLOG, HEAD), (JAN, HEAD.replace("1998", "gennaio 1998"))):
        _, entries = columns.parse("attivo", url, (heading+POST).encode())
        with database(hub.path, write=True) as db:
            hub.register(db, directory_feed.prepare(hub, "attivo", "attivo", entries[0]))
    with database(hub.path) as db:
        (row,) = db.execute("SELECT description FROM tasks")
        task = decode(row[0])
    assert task["source_url"] == ISSUE
    assert source_tree.classify(task).role == "reference"
