"""Bind each historical Watch column to its own index and visible issue date."""
from datetime import date
import hashlib

import pytest

from creeperman.d140 import watch_columns as columns


ROOT = "https://internet.watch.impress.co.jp/www/"
CATALOG = """<title>連載INDEX</title>
<a href="/www/column/joy/index.htm">JOYのおすすめ</a>
<a href="/www/column/surfusa/backno/index.htm">サオリ姉さんのSurfin'USA</a>
<a href="/www/news/backno/backno.htm">ウォッチャー金丸のNEWS Watch</a>"""
JOY = """<title>JOYのおすすめ</title>
<a href="19990928/index.htm"><strong>第19回（最終回）：1999.9.28</strong></a>
<a href="19990928/index.htm#no1">記事一覧</a>"""
SURF = """<title>サオリ姉さんのSurfin'USA -- バックナンバー</title>
<i>'98</i><table><tr><th>8月</th></tr>
<tr><td><a href="980819/index.htm">19日</a></td><td>家族会議</td></tr></table>"""
DAILY = """<title>ウォッチャー金丸のNEWS Watch</title>
<h3>'98年 バックナンバー</h3>
<table><tr><td><strong>4月</strong><br>
<table><tr><td><a href="980401.htm">1</a></td><td>2</td></tr></table>
</td></tr></table>
<a href="/www/news/backno1/backno.htm">'97年 バックナンバー(2月～12月）を見る</a>"""


def test_column_series_require_exact_navigation_label_and_href():
    assert columns.children("watchcolumn", CATALOG) == {"joy", "surfusa", "watchdaily"}
    for before, after in [("JOYの", "Other"), ("joy/index.htm", "joy/index.htm?a"),
                          ('<a href="/www/column/joy', '<a hidden href="/www/column/joy')]:
        assert columns.children("watchcolumn", CATALOG.replace(before, after)) == {"surfusa", "watchdaily"}
    assert columns.children("watchdaily", DAILY) == {"watchdaily97"}
    for before, after in [("backno1", "backno"), ("(2月", "(1月"), ("を見る", "")]:
        assert not columns.children("watchdaily", DAILY.replace(before, after))
    with pytest.raises(ValueError, match="volume"):
        columns.children("watchdaily", DAILY.replace("98年", "97年"))
    with pytest.raises(ValueError, match="columns"):
        columns.children("watchcolumn", DAILY)


def test_joy_uses_one_unfragmented_article_for_a_multi_site_column():
    raw = (JOY+'<a href="19990928/index.htm">第19回：1999.9.28</a>').encode("cp932")
    row, = columns.candidates("joy", raw)
    assert row == dict(url=ROOT+"column/joy/19990928/index.htm", year=1999, rank=3,
                       index=columns.PAGES["joy"], index_sha256=hashlib.sha256(raw).hexdigest(),
                       href="19990928/index.htm", position=[2, 0], title="第19回（最終回）：1999.9.28")
    assert columns.issue(row["url"]) == date(1999, 9, 28)
    for before, after in [("1999.9.28", "1999.9.27"), ("1999.9.28", "1999.8.28"),
                          ("19990928", "20000928"), ("19990928", "../joy/19990928"),
                          ("index.htm", "index.htm#no1"), ("<a href", "<a href='/' href")]:
        assert not columns.candidates("joy", JOY.replace(before, after).encode())


def test_surf_unique_month_year_and_day_bind_to_the_same_article_row():
    other = """<table><tr><th>1月</th></tr>
    <tr><td><a href="980121/url.htm">21日</a></td><td>作品オフィシャルサイト一覧</td></tr></table>
    <i>'97</i><table><tr><th>5月</th></tr>
    <tr><td><a href="970502/index.htm">5日</a></td><td>誤記</td></tr>
    <tr><td><a href="/www/column/surfusa/special/">7日</a></td><td>特集</td></tr>
    <tr><td><a href="970521/index.htm">21日</a></td><td>教育</td></tr></table>"""
    pick, recent, older = columns.candidates("surfusa", (SURF+other).encode("cp932"))
    assert pick["rank"] == 3 and pick["href"] == "980121/url.htm"
    assert columns.issue(pick["url"]) == date(1998, 1, 21)
    assert recent["title"] == "家族会議" and recent["rank"] == 2
    assert columns.issue(recent["url"]) == date(1998, 8, 19)
    assert older["year"] == 1997 and older["href"] == "970521/index.htm"
    for before, after in [("'98", "'97"), ("8月", "9月"), ("19日", "18日"),
                          ("<th>", "<th>1月</th><th>"), ("家族会議", ""), ("index.htm", "url.htm"),
                          ("980819", "//else.invalid/980819"), ("<td><a", "<td hidden><a")]:
        assert not columns.candidates("surfusa", SURF.replace(before, after).encode())


def test_news_year_heading_and_month_grid_are_local_to_each_day():
    row, = columns.candidates("watchdaily", DAILY.encode("cp932"))
    assert row["year"] == 1998 and row["rank"] == 1 and row["index"] == columns.CATALOGS["watchdaily"]
    assert row["url"] == ROOT+"news/backno/980401.htm" and columns.issue(row["url"]) == date(1998, 4, 1)
    for before, after in [("4月", "3月"), (">1<", ">2<"), (">1<", ">1日<"),
                          ("980401.htm", "980401.htm#top"), ("980401", "970401"),
                          ("<strong>", "<strong hidden>"), ("<td><a", "<td>2<a")]:
        assert not columns.candidates("watchdaily", DAILY.replace(before, after).encode())
    with pytest.raises(ValueError, match="volume"):
        columns.candidates("watchdaily97", DAILY.encode())


def test_news_1997_shared_table_fullwidth_month_and_one_absolute_path():
    page = """<title>ウォッチャー金丸のNEWS Watch</title><h3>'97年 バックナンバー</h3>
    <table><tr><td><strong>５月</strong><table><tr>
    <td><a href="970502.htm">2</a></td></tr></table></td>
    <td><strong>2月</strong><table><tr>
    <td><a href="970503.htm">3</a></td>
    <td><a href="/www/news/backno/970225.htm">25</a></td>
    <td><a href="/www/news/backno/970226.htm">26</a></td>
    <td><a href="970229.htm">29</a></td></tr></table></td></tr></table>"""
    may, february = columns.candidates("watchdaily97", page.encode("cp932"))
    assert may["url"] == ROOT+"news/backno1/970502.htm"
    assert february["url"] == ROOT+"news/backno/970225.htm"
    assert columns.issue(february["url"]) == date(1997, 2, 25)


@pytest.mark.parametrize("path", [
    "column/joy/19990931/index.htm", "column/joy/19990928/index.htm#no1",
    "column/joy/19980511/index.htm", "column/surfusa/backno/980212/url.htm",
    "column/surfusa/backno/980819/index.htm?mirror", "news/backno/970226.htm",
    "news/backno1/980401.htm", "news/backno1/970229.htm", "news/backno1/../backno/980401.htm",
])
def test_article_rejects_invalid_dates_and_cross_series_paths(path):
    assert columns.issue(ROOT+path) is None
    assert columns.issue(ROOT.replace("internet.", "mirror.")+"news/backno/980401.htm") is None


def test_column_feed_yields_current_articles_and_observed_continuations_together():
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed as feed, source_tree

    page = CATALOG+'<a href="/www/backno/ichioshi.htm">ウォッチャーのイチオシサイト紹介！</a>'
    first = set()
    assert feed.candidates("watchcolumn", page.encode("cp932"), next_pages=first) == []
    assert first == {"watchpick", "watchdaily", "joy", "surfusa"}
    next_pages = set()
    row, = feed.candidates("watchdaily", DAILY.encode("cp932"), next_pages=next_pages)
    assert next_pages == {"watchdaily97"}
    assert feed._family("watchdaily") == feed._family("watchdaily97") == "watchcolumns"
    leaf = source_tree.classify(dict(contract="directory-watchcolumns-v1", format="html", provider="named",
                                     source_url=row["url"], origin_family="watchcolumns"))
    assert leaf.series == "internet-watch"
