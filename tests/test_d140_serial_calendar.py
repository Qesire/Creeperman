"""Only observed publication links can yield new reference tasks."""
from hashlib import sha256

import pytest

from creeperman.d140 import serial_calendar as serial

YEAR = "https://www.schneier.com/crypto-gram/1999/"
HEAD = "<title>Issues</title><h2>Crypto-Gram: 1999 Archives</h2>"
LINK = '<a href="/crypto-gram/archives/1999/1215.html">December 15, 1999</a>'


def test_issue_calendar_bound_to_paid_page():
    raw = (HEAD+"\n"+LINK+LINK).encode()
    assert serial.candidates(YEAR, raw) == [
        dict(index=YEAR, position=[2, 0], index_sha256=sha256(raw).hexdigest(),
             href="/crypto-gram/archives/1999/1215.html", title="December 15, 1999",
             url="https://www.schneier.com/crypto-gram/archives/1999/1215.html",
             year=1999, published="1999-12-15", rank=2)]
    assert serial.candidates("https://example.org/", raw) == []


@pytest.mark.parametrize("bad", [
    LINK.replace("1215", "1214"), LINK.replace("1215", "1331"), LINK.replace("1999/", "1998/"),
    LINK.replace("/crypto", "https://other.org/crypto"), LINK.replace("href", "hidden href"),
    LINK.replace('href=', 'href="anything" href='), LINK.replace(".html", ".html?x"),
    "<base href='/'>"+LINK, '<meta http-equiv="refresh" content="0">'+LINK,
    LINK.replace("15,", "16,"), "<a>"+LINK+"</a>", LINK.removesuffix("</a>"),
])
def test_ambiguous_or_cross_origin_calendar_rejected(bad):
    assert not serial.candidates(YEAR, (HEAD+bad).encode())


def test_observatory_issue_requires_row_and_heading_and_never_opens_pdf():
    raw = b"""<title>NRAO Newsletter: Archive</title><h2>1998</h2>
    <li><a href="nraonews75.html">Issue 75</a> - 1 April 1998</li>
    <li><a href="nraonews76.html">Issue 76</a> - 1 October 1998</li>
    <li><a href="nraonews77.pdf">Issue 77</a> - 1 October 1998</li>
    <h2>2001</h2><li><a href="nraonews77.html">Issue 77</a> - 1 October 1998</li>"""
    item, = serial.candidates(serial._NRAO, raw)
    assert item["published"] == "1998-04" and item["url"].endswith("/nraonews75.html")


def test_moderated_digest_preserves_literal_nonpadded_path_but_checks_calendar():
    root = "https://catless.ncl.ac.uk/risks/19/index"
    title = "<title>The RISKS Digest Volume 19 Index</title>"
    anchor = '<a href="/Risks/19/1/">Volume 19 Issue 01 (Tuesday, 1 April 1997)</a>'
    raw = (title+anchor).encode()
    item, = serial.candidates(root, raw)
    assert item["url"] == "https://catless.ncl.ac.uk/Risks/19/1/"
    assert item["published"] == "1997-04-01"
    for a, b in (("19/1/", "19/2/"), ("Tuesday", "Monday"), ("19/1/", "20/1/"),
                 ("1997", "1970"), ("1 April", "31 April"), ("19 Index", "20 Index")):
        assert not serial.candidates(root, raw.replace(a.encode(), b.encode()))


def _items(root, markup):
    return serial.candidates(root, ("<title>"+serial._TITLES[root]+"</title>"+markup).encode())


def test_daily_calendar_handles_the_century_and_only_same_mirror_html():
    rows = _items(serial._APOD, """
    <br>December 31 1999: <a href="ap991231.html">Last evening</a><br>
    2000 February 29: <a href="ap000229.html">An eclipse</a><br>
    2001 February 29: <a href="ap010229.html">Invalid day</a><br>
    2000 March 01: <a href="ap000302.html">Wrong date</a><br>
    2001 January 01: <a href="https://example.org/ap010101.html">Another mirror</a><br>
    2000 April 04: <a href="ap000404.jpg">Image</a><br>
    1997 May 03: <a href="/astrolab/mirrors/apod_e/ap970503.html">Different series</a><br>
    2002 June 06: <a href="ap020606.html">Outside</a><br>""")
    assert [r["published"] for r in rows] == ["1999-12-31", "2000-02-29"]


def test_irt_number_and_weekday_must_match():
    good = '<div><span>1.</span> Friday 14th August 1998 - <a href=js001/>Web standards</a></div>'
    assert _items(serial._IRT, good)[0]["published"] == "1998-08-14"
    for bad in (good.replace("js001", "js002"), good.replace("Friday", "Monday"),
                good.replace("August", "April"), good.replace("14th", "32nd"),
                good.replace("14th", "14st")):
        assert not _items(serial._IRT, bad)


def test_bound_magazine_dates_and_conflicts():
    row = '<tr><td class="date">12/12/99</td><td class="text"><a href="/maps/maps_012/">Title</a></td></tr>'
    assert _items(serial._MUNDI, row)[0]["published"] == "1999-12-12"
    assert not _items(serial._MUNDI, row+row.replace("12/12", "12/13"))
    assert not _items(serial._MUNDI, row.replace("</td><td", "</td></tr><tr><td"))
    assert not _items(serial._MUNDI, row.replace("/maps/", "https://other.example.org/maps/"))
    post = ('<li><span class="date entry_date">22 June, 1999</span>'
            '<h4 class="entry_title"><a href="/sfgate021/">Tech</a></h4></li>')
    assert len(_items(serial._SF, post+post)) == 1
    assert not _items(serial._SF, post.replace("</span>", "</span></li><li>"))
    assert not _items(serial._SF, post.replace("sfgate", "other"))


def test_cmc_issue_file_has_the_printed_month():
    row = '<li>1996-apr: "<a href="/cmc/mag/1996/apr/sample.html">Sample</a>," by editors</li>'
    assert _items(serial._CMC, row)[0]["published"] == "1996-04"
    assert not _items(serial._CMC, row.replace("1996-apr", "1997-apr"))


def test_academic_year_does_not_replace_the_publication_year():
    root = "https://www1.ucsc.edu/currents/archives/99-00.html"
    row = '<a href="../99-00/05-29/index.html">May 29-June 4, 2000</a>'
    item, = _items(root, row)
    assert item["url"] == "https://www1.ucsc.edu/currents/99-00/05-29/index.html"
    assert item["published"] == "2000-05-29"
    for src, dst in (("May 29", "May 30"), ("June 4", "June 31"), ("2000", "1999"),
                     ("99-00/", "98-99/"), ("../", "../../"), ("05-29", "05-27")):
        assert not _items(root, row.replace(src, dst))


def test_bulletin_links_require_weekday_day_month_and_year():
    root = "https://bulletin.uwaterloo.ca/1999/1999.html"
    row = '<a href="dec/01we.html"> Wednesday, December 1, 1999</a>'
    item, = _items(root, row)
    assert item["published"] == "1999-12-01"
    for src, dst in (("01we", "01th"), ("01we", "08we"), ("dec/", "sep/"),
                     ("Wednesday", "Sunday"), ("1999", "1998"), ("01we", "32we")):
        assert not _items(root, row.replace(src, dst))


def test_currents_abbreviated_months_and_year_boundary():
    root = "https://www1.ucsc.edu/oncampus/currents/archives/98-99.html"
    rows = _items(root, """
    <a href="/oncampus/currents/98-99/09-28/index.html">Sept. 28-Oct. 4, 1998</a>
    <a href="/oncampus/currents/98-99/12-14/index.html">Dec. 14, 1998-Jan.3, 1999</a>
    <a href="/oncampus/currents/98-99/01-04/index.html">Jan. 4-10, 1999</a>
    <a href="/oncampus/currents/98-99/01-11/index.html">Jan. 11-17, 1998</a>
    <a href="/currents/98-99/01-18/index.html">Jan. 18-24, 1999</a>
    """)
    assert [item["published"] for item in rows] == ["1998-09-28", "1999-01-04", "1998-12-14"]


def test_daily_list_is_adjacent_to_printed_date_and_exact_month():
    root = "https://ascii.jp/archive/top/199904/"
    opening = '<div class="archives"><h3>ASCII.jp記事アーカイブ ― 1999年04月</h3>'
    listing = ('<ul><li><p class="batch_digital">デジタル</p>'
               '<a href="/elem/000/000/315/315791/">新製品</a></li></ul>')
    data = '<h4>1999/04/30</h4>'+listing
    valid = _items(root, opening+data+"</div>")
    assert [item["published"] for item in valid] == ["1999-04-30"]
    for a, b in (("04月", "05月"), ("04/30", "04/31"), ("04/30", "03/30"),
                 ("315791", "318791"), ("<ul>", "<div></div><ul>"),
                 ("<a href", "<a download href"), ("batch_digital", "promo")):
        assert not _items(root, (opening+data+"</div>").replace(a, b))
    assert not _items(root, opening+"<h4>1999/04/30</h4></div>"+listing)
    rows = _items(root, opening+data+"<h4>1999/04/28</h4>"+listing.replace("315791", "315799")
                  .replace("新製品", "検索エンジン")+"</div>")
    assert [(i["rank"], i["published"]) for i in rows] == [(3, "1999-04-28"), (2, "1999-04-30")]


def test_bump_visible_date_is_confirmed_by_both_permalink_and_time():
    root = "https://bump.net/archives/2001/"
    item = ('<li class="arc-list__item"><time datetime="2001-01-02" class="arc-list__date">Jan 2</time>'
            '<a class="arc-list__link" href="/2001/01/02/story.html">New website</a></li>')
    row, = _items(root, item)
    assert (row["published"], row["rank"]) == ("2001-01-02", 3)
    for a, b in (("Jan 2", "Feb 2"), ("2001-01-02", "2001-01-03"),
                 ("/01/02/", "/01/03/"), ("</time>", "</time></li><li>"), ("2001", "2000")):
        assert not _items(root, item.replace(a, b))


def test_lowendmac_uses_entry_metadata_and_bookmark():
    root = "https://lowendmac.com/article-index-1999/"
    entry = """<article><header class="entry-header">
    <h2 class="entry-title"><a rel="bookmark" href="/1999/web-guide/">Web guide</a></h2>
    <div class="entry-meta">A Writer – 1999.12.31 – Leave a comment</div>
    </header></article>"""
    assert _items(root, entry)[0]["published"] == "1999-12-31"
    for src, dst in (("1999.", "2001."), ("/1999/", "/2001/"), ("12.31", "11.31"),
                     ("bookmark", "category"), ("entry-meta", "summary"),
                     ("</h2>", '</h2></header><header class="entry-header">')):
        assert not _items(root, entry.replace(src, dst))


def test_evolt_requires_both_links_to_the_same_article():
    node = """<div class="node">
    <div class="postinfo">02 June 1999, in <a href="/categories/Articles">Articles</a></div>
    <h2><a href="/node/200" title="Weekly news">Weekly news</a></h2>
    <div class="node-summary">Notes. <a href="/node/200">Read more »</a></div>
    </div>"""
    recommended = node.replace("Weekly news", "Best web sites").replace("node/200", "web_sites")
    rows = _items(serial._EVOLT, node+recommended)
    assert [(r["rank"], r["url"]) for r in rows] == [
        (3, "https://evolt.org/web_sites"), (2, "https://evolt.org/node/200")]
    for src, dst in (("02 June", "31 June"), ("1999", "2002"), ("node/200", "node/201"),
                     ("Weekly news", "Different heading"), ("postinfo", "sidebar")):
        assert not _items(serial._EVOLT, node.replace(src, dst, 1))
    assert not _items(serial._EVOLT, node+node.replace("02 June", "03 June"))


def test_arts_archive_calendar_respects_section_hidden_fields_and_legacy_nav_cell():
    root = "https://www.artsjournal.com/visualarts/visualarts1299.shtml"
    markup = """<table><tr><td class="navheadermp">VISUAL ARTS ARCHIVES</td></tr>
    <tr><td width="140" class="nav"><blockquote>
      <html><head><title>Calendar title</title></head><body>
      <span class="smalltext">2001</span>
      <a class="smalllink" href="http://www.artsjournal.com/visualarts/visualarts0201.shtml">February</a>
      <a class="smalllink" href="visualarts0100.shtml">January</a>
      <a class="smalllink" href="visualarts1201.shtml">November</a>
      <a class="smalllink" href="/publishing/publishing1001.shtml">October</a>
      <span class="smalltext">1999</span>
      <a class="smalllink" href="visualarts1299.shtml">December</a>
      </body></html>
    </blockquote></td></tr></table>"""
    row, = _items(root, markup)
    assert row["published"] == "2001-02" and row["url"].startswith("https://www.artsjournal.com/")
    assert row["href"].startswith("http://")
    for src, dst in (('width="140"', 'hidden width="140"'), ("VISUAL ARTS", "MUSIC"),
                     ("<blockquote>", "<blockquote inert>"), ("<body>", "<body><base href='/'>")):
        assert not _items(root, markup.replace(src, dst))


def _calendar(root, markup):
    return ("<title>"+serial._TITLES[root]+"</title>"+markup).encode()


def test_ascii_siblings_are_observed_months_not_a_generated_range():
    root = "https://ascii.jp/archive/top/199904/"
    markup = f"""<div class="archives"><h3>ASCII.jp記事アーカイブ ― 1999年04月</h3></div>
    <div class="arcMonthIndex" onclick="{serial._SiblingIndex._TRACKING}">
     <h5>過去記事アーカイブ</h5>
     <div class="yearBox cfx"><h6>1999年</h6><ul>
      <li><a href="/archive/top/199904/">04月</a></li>
      <li><a href="/archive/top/199905/">05月</a></li>
      <li><a href="/archive/top/199905/">05月</a></li>
      <li><a href="/archive/top/199906/">07月</a></li>
      <li><a href="/archive/top/199808/">08月</a></li>
      <li><a href="https://other.net/archive/top/199909/">09月</a></li>
      <li><a href="/archive/digital/199910/">10月</a></li>
      <li><a href="/archive/top/199911/?redirect=test">11月</a></li>
     </ul></div>
     <div class="yearBox cfx"><h6>1997年</h6><ul>
      <li><a href="/archive/top/199710/">10月</a></li>
      <li><a href="/archive/top/199711/">11月</a></li>
     </ul></div>
     <div class="yearBox cfx"><h6>2002年</h6><ul>
      <li><a href="/archive/top/200201/">01月</a></li>
     </ul></div>
    </div>"""
    raw = _calendar(root, markup)
    assert serial.siblings(root, raw) == [
        "https://ascii.jp/archive/top/199905/", "https://ascii.jp/archive/top/199711/"]
    assert not serial.candidates(root, raw)
    assert not serial.siblings("https://ascii.jp/archive/top/199905/", raw)
    assert not serial.siblings("https://ascii.jp/archive/top/200202/", raw)
    for src, dst in (("_gaq.push", "location.assign"), ("<a href=", '<a onclick="open()" href='),
                     ("<a href=", "<a download href="), ('class="arcMonthIndex"', 'hidden class="arcMonthIndex"'),
                     ("<ul>", '<ul aria-hidden="true">'), ("過去記事アーカイブ", "他")):
        assert not serial.siblings(root, _calendar(root, markup.replace(src, dst)))
    assert not serial.siblings(root, b"<base href='/'>"+raw)


def test_other_year_selector_preserves_only_literal_adjacent_bump_links():
    root = "https://bump.net/archives/2000/"
    selector = """
    <nav class="arc-pager" aria-label="Other years">
    <a class="arc-pager__link arc-pager__link--prev" href="/archives/1999/">
      <span aria-hidden="true">&larr;</span> 1999</a>
    <a class="arc-pager__link arc-pager__link--next" href="/archives/2001/">2000</a>
    </nav>"""
    assert serial.siblings(root, _calendar(root, selector*2)) == ["https://bump.net/archives/1999/"]
    assert not serial.candidates(root, _calendar(root, selector))
    for src, dst in (("Other years", "News"), ("1999", "1998"), ("--prev", "--next"),
                     ("<nav", "<nav hidden"), ("1999/", "2001/")):
        assert not serial.siblings(root, _calendar(root, selector.replace(src, dst)))


def test_yearly_calendars_match_link_label_path_and_current_publication():
    root = "https://lowendmac.com/article-index-1999/"
    data = """<p><a href="/article-index-1997/">1997</a>
    <strong>| 1999 |</strong><a href="/article-index-2001/">2000</a></p>"""
    assert serial.siblings(root, _calendar(root, data)) == ["https://lowendmac.com/article-index-1997/"]
    assert not serial.siblings(root, _calendar(root, data.replace("1999", "2000")))
    news = HEAD+"""<div class="timetravel">
    <a class="earlier" href="/crypto-gram/1998/">← 1998</a>
    <a class="later" href="/crypto-gram/2001/">2001 →</a></div>"""
    assert serial.siblings(YEAR, news.encode()) == ["https://www.schneier.com/crypto-gram/1998/"]
    root = "https://bulletin.uwaterloo.ca/1999/1999.html"
    previous = """<h1>Daily Bulletin 1999</h1><h3>Previous years:
    <a href="/1995/1995.html">1995</a> <a href="/1998/1998.html">1998</a></h3>"""
    assert serial.siblings(root, _calendar(root, previous)) == ["https://bulletin.uwaterloo.ca/1998/1998.html"]
    assert not serial.siblings(root, _calendar(root, previous.replace("1999", "1997")))


def test_cross_year_calendar_interleaves_at_equal_priority_without_cutting_off_longer_years():
    entries = """
    <br>2001 June 03: <a href="ap010603.html">Third</a>
    <br>2001 June 02: <a href="ap010602.html">Second</a>
    <br>2001 June 01: <a href="ap010601.html">First</a>
    <br>2000 May 15: <a href="ap000515.html">May</a>
    <br>1999 July 01: <a href="ap990701.html">July</a>
    <br>1999 April 08: <a href="ap990408.html">Spring</a>
    <br>1998 March 02: <a href="ap980302.html">Recommended web sites</a>
    """
    rows = _items(serial._APOD, entries)
    assert [row["title"] for row in rows] == [
        "Recommended web sites", "Third", "May", "July", "Second", "Spring", "First"]


@pytest.mark.parametrize("codec", ["utf-8", "cp950"])
def test_taiwan_issues_retain_raw_digest_and_prefer_explicit_full_version(codec):
    root = "https://e-info.org.tw/2001/index.htm"
    markup = """<title>西元2001年 民國90年</title>
    <a href="../2000/index.htm">89年(2000)</a>
    <table><tr><td><a name="11">十一月份</a> (November)</td></tr>
    <tr><td><a href="11/1101/011101.htm">01<br></a> <a href="11/1101/011101A.htm">全</a></td>
    <td><a href="11/1102/011102.htm">02</a></td><td><a href="11/1102/011102A.htm">全</a></td>
    <td><a href="11/1103/011104.htm">03</a></td><td><a href="11/1104/011104.htm">05</a></td>
    <td><a href="12/1206/011206.htm">06</a></td><td><a href="11/1107/001107.htm">07</a></td>
    <td><a href="11/1131/011131.htm">31</a></td></tr></table>"""
    raw = markup.encode(codec)
    rows = serial.candidates(root, raw)
    assert [(t["published"], t["href"]) for t in rows] == [
        ("2001-11-01", "11/1101/011101A.htm"), ("2001-11-02", "11/1102/011102.htm")]
    assert all(t["index_sha256"] == sha256(raw).hexdigest() for t in rows)
    assert serial.siblings(root, raw) == ["https://e-info.org.tw/2000/index.htm"]
    assert not serial.candidates(root, markup.replace('name="11"', 'name="12"').encode(codec))
    assert not serial.candidates(root, markup.replace('name="11"', 'name="11" hidden').encode(codec))
    assert not serial.candidates(root, markup.replace("十一月份", "十月份").encode(codec))
    assert not serial.candidates(root, markup.replace("十一月份", "十月份").replace("November", "October").encode(codec))


def test_taiwan_calendar_rejects_mirrors_and_mixed_years():
    root = "https://e-info.org.tw/2000/index.htm"
    body = """
    <h3>四月</h3>
    <table><tr><td><a href="/2000/04/0417/000417.htm">17</a></td>
    <td><a href="/2000/04/0428/000428.HTM">28</a></td></tr></table>
    <h3>七月</h3>
    <table><tr><td><a href="http://e-info.org.tw/2000/07/2000-07-11.html">11</a></td>
    <td><a href="https://www.e-info.org.tw/2000/07/2000-07-12.html">12</a></td>
    <td><a href="../2001/07/0713/010713.htm">13</a></td>
    <td><a href="/2000/07/2000-06-14.html">14</a></td></tr></table>
    """
    assert [r["published"] for r in _items(root, body)] == ["2000-04-17", "2000-04-28", "2000-07-11"]


def test_linuxfocus_accepts_only_dated_original_language_articles():
    example = '<li>March2001 <a href="March2001/article205.shtml">LinuxFocus Tipp</a></li>'
    item, = _items(serial._LINUXFOCUS, example)
    assert item["published"] == "2001-03"
    for old, new in (("March2001 ", "April2001 "), ("March2001/", "March2002/"),
                     ("article205", "index"), ('href="', 'href="/English/')):
        assert not _items(serial._LINUXFOCUS, example.replace(old, new))
