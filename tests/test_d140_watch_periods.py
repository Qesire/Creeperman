"""INTERNET Watch archive navigation and per-article date checks."""
from datetime import date
import hashlib

import pytest

from creeperman.d140 import watch_periods as watch


DAILY = """<title>ウォッチャーが選ぶ今日のサイト</title>
<p><b>12月</b></p>
<a href="2001/1226/index.htm">26日</a>　紹介するウェブサイト<br>
"""
NEWS = """<title>1999年1月の記事</title>
<strong>■1月29日</strong><br>
<a href="../article/1999/0129/guide.htm">関連リンク集</a>
"""
DIGEST = """<title>2000年2月の記事</title>
<strong>■2月29日</strong><br>
<strong><a href="../digest/backno/0002/29.htm">ダイジェストニュース 2月29日版</a></strong><br>
"""


def test_catalogs_require_actual_links_agreeing_with_edition():
    reviews = """<title>今日の注目サイト バックナンバー</title>
    <a href="9806_12.htm">'98 6月～12月のバックナンバー</a>
    <a href="9901_12.htm">'98 6月～12月のバックナンバー</a>
    <a href="https://other.example/0001_12.htm">'00 1月～12月のバックナンバー</a>
    <a href="0101_12.htm"></a>
    <a href="0201_12.htm">'02 1月～12月のバックナンバー</a>"""
    news = """<title>WWW版の過去の記事</title>
    <a href="9701.htm">1997年1月の記事</a>
    <a href="9812.htm">1998年12月の記事</a>
    <a href="199901.htm">1999年2月の記事</a>
    <a href="200112.htm">2001年12月の記事</a>
    <a href="200112.htm?mode=alt">2001年12月の記事</a>
    <a href="/www/wtoday/backno/9901_12.htm">'99 1月～12月のバックナンバー</a>"""
    assert watch.children("watchreviews", reviews) == {"watchreview1998"}
    assert watch.children("watchnews", news) == {"watchnews199701", "watchnews199812", "watchnews200112"}
    assert watch.family("watchreview1998") == watch.family("watchreviews") == "watchday"
    assert watch.family("watchnews199701") == watch.family("watchnews") == "impress"
    with pytest.raises(ValueError):
        watch.children("watchnews", reviews)
    with pytest.raises(ValueError):
        watch.children("watchreviews", news)


@pytest.mark.parametrize("encoding", ["utf-8", "cp932"])
def test_daily_anchor_preserves_raw_position_title_and_digest(encoding):
    raw = (DAILY + '<a href="2001/1226/index.htm">26日</a> 上書き不可').encode(encoding)
    row, = watch.candidates("watchreview2001", raw)
    assert row == dict(url="https://internet.watch.impress.co.jp/www/wtoday/backno/2001/1226/index.htm",
                       rank=3, year=2001, index=watch.PAGES["watchreview2001"],
                       index_sha256=hashlib.sha256(raw).hexdigest(), href="2001/1226/index.htm",
                       position=[3, 0], title="紹介するウェブサイト")
    assert watch.daily_issue(row["url"]) == date(2001, 12, 26)
    early = DAILY.replace("2001/1226", "981226")
    assert watch.candidates("watchreview1998", early.encode())[0]["year"] == 1998
    leap = DAILY.replace("2001/1226", "2000/0229").replace("12月", "2月").replace("26日", "29日")
    assert watch.candidates("watchreview2000", leap.encode())[0]["year"] == 2000


@pytest.mark.parametrize("a,b", [
    ("12月", "1月"), ("26日", "25日"), ("2001/1226", "1999/1226"), ("2001/1226", "2001/1232"),
    ("index.htm", "index.htm#fragment"), ("index.htm", "index.htm?edit=1"),
    ("2001/", "//foreign.example/2001/"), ("紹介するウェブサイト", ""),
    ("2001/1226/index.htm", "/www/article/2001/1226/topic.htm"),
    ("<a href", '<a hidden href'), ("<a href", '<a href="2001/1225/index.htm" href'),
])
def test_daily_rejects_wrong_or_ambiguous_entry(a, b):
    assert not watch.candidates("watchreview2001", DAILY.replace(a, b).encode())


def test_articles_prioritize_guides_and_screen_out_generic_news():
    raw = (NEWS + """
    <a href="../article/1999/0129/web.htm">地域情報サイトを開設</a>
    <a href="../article/1999/0129/other.htm">ソフトウェアの新製品を公開</a>
    <a href="../article/1999/0129/report.htm">ポータルサイトの調査結果を発表</a>
    <a href="../article/1999/0129/excite.htm">エキサイト、広告サービスを開始</a>
    <a href="../article/1999/0128/older.htm">旧版の関連リンク集</a>
    <a href="../wtoday/backno/1999/0129/index.htm">専門サイトを開設</a>
    <strong>■1月28日</strong><br>
    <a href="../article/1999/0129/stale.htm">関連リンク集</a>""").encode()
    guide, web = watch.candidates("watchnews199901", raw)
    assert guide["rank"] > web["rank"]
    assert guide["href"] == "../article/1999/0129/guide.htm"
    assert web["url"].endswith("/1999/0129/web.htm")
    assert watch.issue(guide["url"]) == date(1999, 1, 29)
    assert watch.daily_issue(guide["url"]) is None
    with pytest.raises(ValueError):
        watch.candidates("watchnews199902", raw)
    assert not watch.candidates("watchnews199901", NEWS.replace("■1月29日", "■2月29日").encode())


def test_short_legacy_volume_and_scope():
    old = NEWS.replace("1999", "'97").replace("'97/0129", "970129")
    row, = watch.candidates("watchnews199701", old.encode())
    assert row["year"] == 1997
    for suffix in ("?sort", "#a", ".bak"):
        assert watch.issue(row["url"] + suffix) is None
    assert watch.issue(row["url"].replace("970129", "970229")) is None
    assert watch.issue(row["url"].replace("https:", "http:")) is None
    assert watch.issue(row["url"].replace(".co.jp", ".co.jp.example.org")) is None
    assert watch.daily_issue("https://internet.watch.impress.co.jp/www/wtoday/backno/980501/index.htm") is None


@pytest.mark.parametrize("edition,encoding", [("版", "cp932"), ("最終版", "utf-8")])
def test_digest_binds_three_independent_dates_and_stays_a_lead(edition, encoding):
    from creeperman.d140 import directory_feed as feed, source_tree

    raw = (DIGEST.replace("日版", "日"+edition) + DIGEST.splitlines()[2]
           + '<a href="../article/2000/0229/guide.htm">関連リンク集</a>').encode(encoding)
    guide, row = feed.candidates("watchnews200002", raw)
    assert guide["rank"] > row["rank"]
    assert row == dict(url="https://internet.watch.impress.co.jp/www/digest/backno/0002/29.htm",
                       rank=1, year=2000, index=watch.PAGES["watchnews200002"],
                       index_sha256=hashlib.sha256(raw).hexdigest(), href="../digest/backno/0002/29.htm",
                       position=[3, 8], title="ダイジェストニュース 2月29日"+edition)
    assert watch.issue(row["url"]) == date(2000, 2, 29)
    assert watch.daily_issue(row["url"]) is None
    assert watch.issue(row["url"].replace("0002", "0102")) is None
    assert feed._family("watchnews200002") == "impress"
    leaf = source_tree.classify(dict(source_url=row["url"], provider="impress", origin_family="impress",
                                     format="html", contract="directory-impress-v1"))
    assert leaf.role == "reference" and leaf.series == "internet-watch" and leaf.year is None
    special = """<title>特集バックナンバー</title><a name="2000"></a>
    【2月29日】<a href="../digest/backno/0002/29.htm">リンク集</a>"""
    assert not feed.candidates("watchspecial", special.encode())


@pytest.mark.parametrize("a,b", [
    ("■2月29日", "■2月28日"), ("■2月29日", ""), ("ニュース 2月29日", "ニュース 2月28日"),
    ("ダイジェストニュース", "リンク集"), ("日版", "日速報"), ("0002", "0003"), ("0002", "9902"),
    ("29.htm", "28.htm"), ("29.htm", "29.htm?x"), ("29.htm", "29.htm#x"),
    ("../digest", "//foreign.example/www/digest"), ("../digest", "../link/../digest"),
    ("<a href", "<a hidden href"), ("<a href", '<a href="bad" href'),
    ("</a>", ""), ("日版", "日版<a></a>"),
    ("<title>", '<base href="https://foreign.example/"><title>'),
])
def test_digest_rejects_missing_or_conflicting_witnesses(a, b):
    assert not watch.candidates("watchnews200002", DIGEST.replace(a, b).encode())


def test_early_column_and_pick_dates_are_literal():
    from creeperman.d140 import directory_feed as feed
    columns = """<title>連載INDEX</title>
        <a href="/www/backno/ichioshi.htm">ウォッチャーのイチオシサイト紹介！</a>"""
    observed = set()
    assert not feed.candidates("watchcolumn", columns.encode(), next_pages=observed)
    assert observed == {"watchpick"}
    body = """<title>ウォッチャーのイチオシサイト紹介！ -- バックナンバー</title>
    <a href="/www/search/article/9612/0409.htm">リンク集</a><font>（96/12/4）</font>
    <a href="/www/article/980519/ichioshi.htm">サイト</a><font>（98/5/19）</font>"""
    assert [x["year"] for x in feed.candidates("watchpick", body.encode())] == [1996, 1998]
    assert not feed.candidates("watchpick", body.replace("96/12/4", "96/12/5")
                               .replace("980519", "980520").encode())
    special = """<title>特集バックナンバー</title><a name="1996"></a>
    【1月23日】<a href="/www/search/article/9601/2301.htm">検索エンジン</a>"""
    hit, = feed.candidates("watchspecial", special.encode())
    assert hit["year"] == 1996 and feed._family("watchspecial") == "impress"
    assert not feed.candidates("watchspecial", special.replace("2301", "2401").encode())
