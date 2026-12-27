"""Per-article evidence for linked Web competition reports and site reviews."""
import hashlib

import pytest

from creeperman.d140 import site_awards as awards

EV = awards.ROOTS["evolt"]
HEADING = "<title>article archive | evolt.org</title>\n"
STORY = ('<div class="node"><div class="postinfo">01 September 1999, in '
         '<a href="/categories/News">News</a></div>'
         '<h2><a href="/node/404">Australian Internet Awards</a></h2>'
         '<div class="node-summary">Web winners <a href="/node/404">Read more »</a></div></div>')
PH = awards.ROOTS["philweb"]
PAGE4 = "https://philwebawardsarchive.org/page/4/"
INDEX = ('<title>PHILIPPINE WEB AWARDS ARCHIVES - Page 3 of 4 - annual reports</title>'
         f'<link rel="canonical" href="{PH}"><link rel="next" href="{PAGE4}">')
AWARD = "https://philwebawardsarchive.org/the-4th-philippine-web-awards-2001/"
LABEL = "The 4th Philippine Web Awards (2001)"
REVIEW = "https://philwebawardsarchive.org/the-1998-philippine-web-awards-revisited/"


def article(url=AWARD, title=LABEL, stamp="November 16, 2001"):
    # Two unclosed layout divs are present on the actual publisher pages.
    return ('<article class="post excerpt"><div><div><span class="entry-meta">'+stamp
            +'</span><h2 class="title"><a rel="bookmark" href="'+url+'" title="'+title+'">'+title
            +'</a></h2></article>')


def test_post_heading_binds_a_real_date_separately_from_the_award_year():
    child, rows = awards.parse("philweb", PH, (INDEX+article()+article()).encode())
    assert child == [PAGE4]
    assert [(r["title"], r["published"], r["rank"]) for r in rows] == [(LABEL, "2001-11-16", 3)]
    assert awards.category("philweb", rows[0]["url"]) == ("philippine-web-awards", "ph")
    head = INDEX.replace(PH, PAGE4).replace("Page 3", "Page 4")
    body = head+article(REVIEW, "The 1998 Philippine Web Awards revisited", "November 1, 1999")
    child, rows = awards.parse("philweb", PAGE4, body.encode())
    assert not child and rows[0]["url"] == REVIEW and rows[0]["year"] == 1999
    assert not awards.category("philweb", PH)
    with pytest.raises(ValueError):
        awards.parse("philweb", PAGE4, (INDEX+article()).encode())


@pytest.mark.parametrize("post", [
    article(AWARD+"#x"), article(AWARD.replace(".org", ".org.example")),
    article(title="Different awards"), article(stamp="November 16, 2000"),
    article(stamp="February 29, 2001"), article().replace("</article>", ""),
    article().replace("</a>", ""), article().replace("rel=", "hidden rel="),
])
def test_no_synthetic_award_pages_or_wrong_editions(post):
    page = INDEX.replace(PAGE4, PAGE4+"?page=4")+post
    assert awards.parse("philweb", PH, page.encode()) == ([], [])


def test_evolt_selects_dated_reviews_and_awards_with_the_witness():
    review = ('<div class="node"><div class="postinfo">29 February 2000, in '
              '<a href="/categories/Reviews-Links">Reviews &amp; Links</a></div>'
              '<h2><a href="/Review_Material">Monthly column</a></h2></div>')
    body = (HEADING+review+"\n"+STORY+STORY).encode()
    child, rows = awards.parse("evolt", EV, body)
    assert not child and len(rows) == 2
    assert rows[0] == dict(index=EV, index_sha256=hashlib.sha256(body).hexdigest(),
                           url="https://evolt.org/node/404", href="/node/404", title="Australian Internet Awards",
                           position=[3, STORY.index("<a href=\"/node")], year=1999, published="1999-09-01", rank=3)
    assert rows[1]["published"] == "2000-02-29" and rows[1]["rank"] == 2
    assert all(awards.category("evolt", row["url"]) == ("evolt", "global") for row in rows)
    assert not awards.category("evolt", EV)


@pytest.mark.parametrize("story", [
    STORY.replace("1999", "2002"), STORY.replace("01 September", "31 September"),
    STORY.replace("/node/404", "/node/405", 1), STORY.replace("/node/404", "//outside.example/node/404"),
    STORY.replace("/node/404", "/contact"), STORY.replace("/node/404", "/node/404?other"),
    STORY.replace("/categories/News", "/categories/Software"), STORY.replace("<a ", "<a onclick='open()' "),
    STORY.replace("Australian Internet Awards", "Database software"),
    STORY+STORY.replace("01 September", "03 September"),
])
def test_evolt_rejects_other_origins_unrelated_entries_and_conflicts(story):
    assert awards.parse("evolt", EV, (HEADING+story).encode()) == ([], [])


@pytest.mark.parametrize("key,body", [("evolt", HEADING+STORY), ("philweb", INDEX+article())])
def test_award_report_remains_a_reference_not_a_host_year(tmp_path, key, body):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree
    from test_d140_feed_fairness import _specialist

    hub = _specialist(tmp_path, key)
    _, rows = awards.parse(key, directory_feed.INDEXES[key], body.encode())
    task = directory_feed.prepare(hub, key, key, rows[0])[0]
    assert source_tree.classify(task).role == "reference"
