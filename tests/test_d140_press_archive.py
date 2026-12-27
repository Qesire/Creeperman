"""Synthetic Slashdot year controls, dates and story rows."""
import hashlib

import pytest

from creeperman.d140.press_archive import HOSTS, ROOTS, category, parse

ROOT = ROOTS["slashdot"]
MENU = "//slashdot.org/archive.pl?op=bytime&keyword=&year="
DAY = '<nav class="abdb"><div class="archive_breaks before"><span>May  1 1999</span></div></nav>'
STORY = "//news.slashdot.org/story/99/05/01/1648226/web-resources"


def anchor(url, label):
    return f'<a href="{url.replace("&", "&amp;")}">{label}</a>'


def story(title="Web resources", href=STORY):
    return anchor(href, title) + '<span class="cmntcnt"><span>3 comments</span></span><br>'


def archive(rows="", *, year=1999, number=15, years="", pages="", day=DAY):
    return f"""<title>Chronological Story Archive on Slashdot</title>
<ul id="story_archive_opts_year">
<li class="active">{anchor(MENU + str(year), year)}</li>{years}</ul>
<h1>Slashdot Stories for {year}</h1>
{day}
{rows}
<div id="archpagin">Page:
<span class="active tcenter">{number}<span></span></span>
{pages}</div>"""


def test_only_the_adjacent_visible_years_and_pager_arrows_are_followed():
    years = "".join(f"<li>{anchor(MENU + str(y), y)}</li>" for y in (2002, 2001, 2000, 1998, 1997))
    pages = "".join(anchor(MENU + "1999&page=" + str(n), label) for n, label in
                    [(14, "← 14"), (16, "16 →"), (16, "16 →"), (20, "20 →"), (15, "← 15")])
    pages += anchor(MENU.replace("keyword=", "keyword=new") + "1999&page=14", "← 14")
    body = archive(years=years, pages=pages).encode()
    children, items = parse("slashdot", ROOT, body)
    assert not items
    assert children == ["https:" + MENU + end for end in ("1999&page=14", "1999&page=16", "2000", "1998")]


def test_parameter_order_alias_and_annual_page_alias_never_rebuy_a_page():
    pages = anchor(MENU + "1999&page=15", "← 15") + anchor(MENU + "1999&page=17", "17 →")
    body = archive(number=16, pages=pages).encode()
    assert parse("slashdot", "https:" + MENU + "1999&page=16", body) == (["https:" + MENU + "1999&page=17"], [])
    pages = anchor(MENU + "2000&page=1", "← 1")
    body = archive(year=2000, number=2, pages=pages).encode()
    assert parse("slashdot", "https:" + MENU + "2000&page=2", body) == (["https:" + MENU + "2000"], [])


def test_filtered_ranked_and_deduplicated_by_story_with_original_position():
    rows = "\n".join([
        story("New printer", STORY.replace("web-resources", "printer")),
        story("Recipe for fresh bread", STORY.replace("web-resources", "recipe")),
        story("Linux 2.2.8 Released", STORY.replace("web-resources", "linux")),
        story("Guide to Linux", STORY.replace("web-resources", "guide")),
        story(), story(), story("Weekend Quickies", STORY.replace("web-resources", "quickies")),
        story("One article on CNN.com", STORY.replace("web-resources", "article")),
    ])
    body = archive(rows).encode()
    children, items = parse("slashdot", ROOT, body)
    assert not children
    assert [r["rank"] for r in items] == [3, 3, 2, 1]
    assert items[0] == dict(title="Web resources", url="https:" + STORY, href=STORY,
                            index=ROOT, index_sha256=hashlib.sha256(body).hexdigest(),
                            position=[10, 0], year=1999, published="1999-05-01", rank=3)
    assert all(category("slashdot", item["url"]) == ("web-news", "us") for item in items)
    assert category("slashdot", ROOT) is None
    assert category("other", "https:" + STORY) is None


@pytest.mark.parametrize("host", HOSTS)
def test_explicit_sections_share_the_apex_archive(host):
    href = STORY.replace("news.slashdot.org", host)
    _, (row,) = parse("slashdot", ROOT, archive(story("New search engine", href)).encode())
    assert row["url"] == "https:" + href
    assert row["rank"] == 3


@pytest.mark.parametrize("bad", [
    STORY.replace("news.", "other."), STORY.replace("news.", "other.news."),
    STORY.replace("slashdot.org", "slashdot.org.example"), STORY.replace("news.", "user@"),
    STORY.replace("news.", "www."), STORY.replace("/story/", "/stories/"), STORY.replace("1648226", "123"),
    STORY.replace("99/05/01", "99/02/29"), STORY.replace("99/05/01", "95/05/01"),
    STORY.replace("/05/", "/13/"), STORY + "/more", STORY + "#comments", STORY + "?id=22", STORY + ".zip",
])
def test_unrecognized_hosts_unsafe_links_and_invalid_dates_never_become_originals(bad):
    assert parse("slashdot", ROOT, archive(story(href=bad)).encode()) == ([], [])
    assert category("slashdot", "https:" + bad) is None


@pytest.mark.parametrize("rows", [
    story().replace("href=", "onclick='click()' href="), story().replace("href=", "ping='//test' href="),
    story().replace("</a>", ""), story().replace("cmntcnt", "links"), story().replace("<br>", ""),
    story().replace("99/05/01", "99/04/30"), story().replace("99/05/01", "98/05/01"),
    f"<aside>{story()}</aside>", f"<div hidden>{story()}</div>", f"<nav>{story()}</nav>",
])
def test_date_mismatches_navigation_and_incomplete_counters_are_not_stories(rows):
    assert parse("slashdot", ROOT, archive(rows).encode()) == ([], [])


def test_the_previous_day_footer_cannot_date_a_new_row():
    later = """<nav class="abdb"><div class="archive_breaks after"><span>May 1 1999</span></div>
<div class="archive_breaks before"><span>April 30 1999</span></div></nav>"""
    current = STORY.replace("/05/01/", "/04/30/")
    rows = later + story() + story("New portal", current)
    _, (item,) = parse("slashdot", ROOT, archive(rows).encode())
    assert item["published"] == "1999-04-30" and item["href"] == current
    assert parse("slashdot", ROOT, archive(story(), day="").encode()) == ([], [])


def test_year_boundary_and_first_page_need_explicit_next():
    href = STORY.replace("99/05/01", "00/02/29")
    body = archive(story(href=href), year=2000, number=1, day=DAY.replace("May  1 1999", "February 29 2000"))
    children, (row,) = parse("slashdot", "https:" + MENU + "2000", body.encode())
    assert not children and row["year"] == 2000 and row["published"] == "2000-02-29"
    years = "<li>" + anchor(MENU + "2002", "2002") + "</li>"
    body = archive(year=2001, number=1, years=years)
    assert parse("slashdot", "https:" + MENU + "2001", body.encode()) == ([], [])


@pytest.mark.parametrize("url,body", [
    (ROOT.replace("slashdot.org", "news.slashdot.org"), archive()),
    (ROOT + "&page=15", archive()), (ROOT, archive(year=1998)), (ROOT, archive(number=16)),
    (ROOT, archive().replace("Stories for 1999", "Stories for 1998")),
    (ROOT, archive().replace("year=1999", "year=1998")), (ROOT, archive().replace("</div>", "")),
    (ROOT, '<base href="https://elsewhere.example/">' + archive()),
    ("https:" + MENU + "2002", archive(year=2002, number=1)),
])
def test_fail_closed_on_wrong_archive_scope_missing_controls_or_false_success(url, body):
    with pytest.raises(ValueError):
        parse("slashdot", url, body.encode())
