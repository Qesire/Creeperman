"""Dated Japanese back issues are bound to a single printed issue and publisher."""
from hashlib import sha256

import pytest

pytest.importorskip("bs4")
from creeperman.d140 import publication_calendar as calendar


_MOVIN = "https://www.movin.co.jp/consulinfo/mm/bn2001.html"
_GAME = "https://www.gamecity.ne.jp/angelique/magazine/backno/backno.htm"
_HATENA = "https://magazine.hatenastaff.com/archive/2001"
_ENTRY = "https://magazine.hatenastaff.com/entry/2001/07/25/145403"
_CONSULTANT = """<title>メールマガジンバックナンバー 2001年｜転職サービスのムービン</title>
<div id="cate_contents"><div class="cate_contents_right">
<div class="cate_title"><h1>メールマガジンバックナンバー 2001年</h1></div>
<div class="cate_title_h2a"><h2>メールマガジンバックナンバー</h2></div>
<div class="p2"><ul class="list"><li><a href="28.html">vol.28　テスト</a></li></ul></div>
<div class="cate_title_h2a"><h2>年別</h2></div><div class="p2"><ul class="list2">
<li><a href="bn2001.html">2001年</a></li>
<li><a href="bn1999.html">1999年</a></li>
<li><a href="bn2000.html">1999年</a></li>
<li><a href="bn2002.html">2002年</a></li>
</ul></div></div></div>"""
_BACK = """<title>バックナンバー</title><font size="6">Backnumber Index</font>
<font size="6">2000 - 2001</font><table width="638"><tr>
<td><a href="2001/010209.htm"><font size="3">2001/2/9 Vol.55</font></a></td>
</tr></table>"""
_WEEKLY = f"""<head><title>2001-01-01から1年間の記事一覧 - 週刊はてな バックナンバー</title>
<link rel="canonical" href="{_HATENA}"></head><div id="main-inner">
<h2 class="archive-heading">2001-01-01から1年間の記事一覧</h2>
<div class="archive-entries"><section class="archive-entry">
<div class="archive-entry-header">
<div class="archive-date"><a href="{_HATENA}/07/25"><time datetime="2001-07-25" title="2001-07-25">
<span>2001</span> - <span>07</span> - <span>25</span></time></a></div>
<h1 class="entry-title"><a class="entry-title-link" href="{_ENTRY}">お知らせ</a></h1>
</div><div class="archive-entry-body">
<p class="entry-description">速報！ 第1号 発行日：2001年7月25日 発行者：有限会社はてな</p>
<span class="star-container" data-hatena-star-url="{_ENTRY}" data-hatena-star-title="お知らせ"></span>
</div></section></div></div>"""


def _html(source, encoding="utf-8"):
    return ('<meta charset="'+encoding+'">'+source).encode(encoding)


@pytest.mark.parametrize("year,volume", [(1999, 13), (2000, 14), (2001, 28)])
def test_consultant_info_keeps_only_printed_year(year, volume):
    page = _CONSULTANT.replace("2001", str(year)).replace("28", str(volume))
    root = _MOVIN.replace("2001", str(year))
    rows, more = calendar.parse(root, _html(page, "euc-jp"))
    assert [(r["url"], r["published"]) for r in rows] == [(root.rsplit("/", 1)[0]+f"/{volume}.html", str(year))]
    assert more == ([] if year == 1999 else [_MOVIN.replace("2001", "1999")])


@pytest.mark.parametrize("old,new", [
    ("vol.28", "vol.27"), ("28", "27"), ("28.html", "/special/28.html"),
    ("28.html", "https://example.org/28.html"), ("28.html", "../28.html"),
    ('class="list"', 'class="list ad-unit"'), ("<li>", '<li style="display:none">'),
    ("<h1>", '<h1 hidden>'), ("2001年｜", "2002年｜"), ("テスト", ""),
    ("<h2>メール", "<h2>広告メール"), ('href="28', 'onclick="ad()" href="28'),
])
def test_consultant_info_rejects_unbound_volumes(old, new):
    assert not calendar.parse(_MOVIN, _html(_CONSULTANT.replace(old, new)))[0]


def test_gamecity_printed_regular_and_special_on_same_day():
    extra = """<td><a href="2001/010209b.htm">2001/2/9 臨時号</a></td>
    <td><div><font><a href="2000/000114.htm">2000/1/14 創刊号</a></font></div></td>
    <td><a href="2000/000401s.htm">2000/4/1号 臨時号</a></td>
    <td><a href="2001/010910.htm">2001/9/10 - 号外 -</a></td>
    <td>2001/2/16 Vol.56</td>"""
    rows, more = calendar.parse(_GAME, _html(_BACK.replace("</tr>", extra+"</tr>"), "euc-jp"))
    assert not more
    assert [(r["url"].split("/")[-1], r["published"]) for r in rows] == [
        ("010209.htm", "2001-02-09"), ("010209b.htm", "2001-02-09"), ("000114.htm", "2000-01-14"),
        ("000401s.htm", "2000-04-01"), ("010910.htm", "2001-09-10")]
    assert rows[0]["title"].startswith("週刊ネオロマンス通信")
    assert rows[2]["title"].startswith("週刊アンジェ通信")


@pytest.mark.parametrize("old,new", [
    ("2001/010209", "2000/010209"), ("010209", "010208"), ("2/9", "2/29"), ("Vol.55", "Vol.27"),
    ("010209.htm", "010209b.htm"), ("Vol.55", "sponsored"), ('width="638"', 'width="680"'),
    ('href="2001', 'href="https://example.org/2001'), ('<tr>', '<tr aria-hidden="true">'),
    ("<td>", '<td class="sponsored">'), ("<td>", '<td><a href="/ads">advert</a>'),
    ("2000 - 2001", "2002 - 2003"), ("010209.htm", "010209.htm?next=other"),
    ("<table", '<font size="6">2002</font><table'),
])
def test_gamecity_rejects_wrong_edition_or_untrusted_grid(old, new):
    assert calendar.parse(_GAME, _html(_BACK.replace(old, new))) == ([], [])


def test_hatena_binds_original_date_to_archive_and_visible_entry():
    raw = _html(_WEEKLY)
    rows, more = calendar.parse(_HATENA, raw)
    assert not more
    assert rows == [dict(url=_ENTRY, index=_HATENA, index_sha256=sha256(raw).hexdigest(),
                         title="お知らせ", published="2001-07-25", year=2001, rank=2)]


@pytest.mark.parametrize("old,new", [
    ("2001-07-25", "2001-02-29"), ("2001年7月25日", "2001年7月24日"),
    ("有限会社はてな", "広告"), ("2001/07/25", "2002/07/25"), ("145403", "256600"),
    ('star-title="お知らせ"', 'star-title="別のタイトル"'), ("<section ", '<section hidden '),
    ('href="'+_ENTRY, 'href="https://example.org/entry/2001/07/25/145403'),
    ('star-url="'+_ENTRY, 'star-url="'+_ENTRY+"1"), ('canonical', 'next'),
    ("<h1 ", '<h1 class="entry-title"><a class="entry-title-link" href="/"></a></h1><h1 '),
    ('href="'+_ENTRY, 'rel="Sponsored" href="'+_ENTRY), ("<span>25", "<span>26"),
    ("発行日：", "発行日：2001年7月24日 発行日："),
])
def test_hatena_rejects_foreign_or_conflicting_dates_and_links(old, new):
    assert calendar.parse(_HATENA, _html(_WEEKLY.replace(old, new))) == ([], [])


@pytest.mark.parametrize("url,source", [(_HATENA, _WEEKLY), (_MOVIN, _CONSULTANT), (_GAME, _BACK)])
def test_japanese_newsletter_requires_exact_index_and_origin(url, source):
    for changed in [url+"?tag=ad", url.replace("https:", "http:"), url.replace("https://", "https://other."),
                    url.replace("2001", "2002").replace("backno.htm", "other.htm")]:
        assert not calendar.supports(changed)
        assert calendar.parse(changed, _html(source)) == ([], [])
    assert calendar.parse(url, _html('<base href="https://example.org/">'+source)) == ([], [])
