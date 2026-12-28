"""Evidence for known review indexes refers to the dated carrier only."""
import hashlib

import pytest

from creeperman.d140.review_calendar import candidates

WEEK = "https://www.schindler.org/psacot/archive.htm"
SURF = "https://www.schnitzler-aachen.de/Surftipps/Inhalt03.htm"
SCOUG = "https://www.scoug.com/rg/scougtc9.html"
DE = ('<tr><td>11.01.2001</td><td><a href="2001_02.htm">WWW-Tipp der Woche 2/2001</a></td>'
      '<td><a href="2001_02.htm">Gärten</a></td></tr>').encode("latin1")
US = (b'<tr><td><a href="../os24u/1998/scoug808.2.webfoot.html">Webfoot, The Duck</a></td>'
      b'<td>8/1/1998</td><td>Web Page of the Month</td></tr>')
PS = b'<p><a href="20010226.html">Feb. 26, 2001</a></p>'


@pytest.mark.parametrize("base,body,path,stamp", [
    (SURF, DE, "Surftipps/2001_02.htm", "2001-01-11"),
    (SCOUG, US, "os24u/1998/scoug808.2.webfoot.html", "1998-08-01"),
    (WEEK, PS, "psacot/20010226.html", "2001-02-26"),
])
def test_reviewed_row_requires_date_and_literal_local_anchor(base, body, path, stamp):
    raw = b'\n'+body+body
    row, = candidates(base, raw)
    assert row["url"] == base.split("/", 3)[0]+"//"+base.split("/", 3)[2]+"/"+path
    assert row["year"] == int(stamp[:4]) and row["published"] == stamp
    assert row["index"] == base and row["index_sha256"] == hashlib.sha256(raw).hexdigest()
    assert row["position"] == [2, body.index(b'<a ')]
    for attr in [b'hidden ', b'onclick="jump()" ', b'download ', b'href="other" ']:
        assert not candidates(base, body.replace(b'<a ', b'<a '+attr))
    assert not candidates(base, b'<base href="https://another.org/">'+body)
    assert not candidates(base+'2', body)


@pytest.mark.parametrize("base,body", [
    (SURF, DE.replace(b"11.01.2001", b"11.01.2002")),
    (SURF, DE.replace(b"11.01.2001", b"31.02.2001")),
    (SURF, DE.replace(b"2001_02", b"2001_03")),
    (SURF, DE+DE.replace(b'11.01', b'10.01')),
    (WEEK, PS.replace(b'Feb.', b'Nov.')),
    (WEEK, PS.replace(b'2001', b'2002')),
    (WEEK, PS.replace(b'20010226.html', b'//example.com/20010226.html')),
    (SCOUG, US.replace(b'/1998/', b'/1999/')),
    (SCOUG, US.replace(b'../os24u', b'https://elsewhere.com/os24u')),
    (SCOUG, US.replace(b'Web Page of the Month', b'sponsored')),
    (SCOUG, US+US.replace(b'8/1/1998', b'8/2/1998')),
])
def test_rejects_conflicts_foreign_addresses_or_out_of_scope(base, body):
    assert not candidates(base, body)


def test_spanish_editorial_column_binds_month_and_half_without_inventing_day():
    nep = "https://latindex.com/nep/"
    raw = b'<a href="200109-1.htm">Sep/2001-1</a>'
    item, = candidates(nep, raw)
    assert item["published"] == "2001-09" and item["year"] == 2001
    assert item["url"] == nep+'200109-1.htm'
    for invalid in (raw.replace(b"Sep", b"Oct"), raw.replace(b"2001-1", b"2001-2"),
                    raw.replace(b"2001", b"2002"), raw.replace(b"200109",b"//bad.example/200109")):
        assert not candidates(nep, invalid)


def test_optional_row_end_in_scoug_never_joins_adjacent_dates_or_layout():
    first = US.replace(b'</tr>', b'')
    second = US.replace(b'webfoot', b'webpage').replace(b'8/1/', b'9/1/')
    rows = candidates(SCOUG, b'<table><tr><td><table>'+first+second+b'</table></td></tr></table>')
    assert [r['published'] for r in rows] == ['1998-08-01', '1998-09-01']
    assert not candidates(SCOUG, first.replace(b'8/1/1998',b'')+b'<tr><td>8/1/1998</td></tr>')


def test_cronica_requires_printed_month_and_local_archive_path():
    base = 'https://blogs.lavanguardia.com/cronica/'
    raw = b'<a href="https://blogs.lavanguardia.com/cronica/2000/12/">diciembre 2000</a>'
    item, = candidates(base, raw + raw)
    assert item['url'] == base+'2000/12/' and item['published'] == '2000-12'
    sidebar = b'<aside class="blog-leaf-sidebar"><div class="widget_archive">'+raw+b'</div></aside>'
    assert len(candidates(base, sidebar)) == 1
    assert not candidates(base, sidebar.replace(b'widget_archive', b'advert'))
    assert not candidates(base, sidebar.replace(b'<aside', b'<aside hidden'))
    for invalid in (raw.replace(b'diciembre', b'mayo'), raw.replace(b'2000', b'2002'),
                    raw.replace(b'/cronica/', b'/net-chronicles/'), raw.replace(b'blogs.', b'fake.')):
        assert not candidates(base, invalid)


def test_sources_requires_season_and_issue_in_the_same_line():
    base = 'https://sources.com/SSR/Docs/DeansDigital.htm'
    raw = b"<a href='SSR40-5-DeansDigital.htm'>Dean's Digital World: Sources 40</a> - Summer 1997<br>"
    row, = candidates(base, raw + raw)
    assert row['year'] == 1997 and row['published'] == '1997'
    for invalid in (raw.replace(b'SSR40', b'SSR39'), raw.replace(b'Summer', b'Winter'),
                    raw.replace(b'1997', b'1999'), raw.replace(b'</a>', b'</a><br>')):
        assert not candidates(base, invalid)


@pytest.mark.parametrize("base,path", [
    ("https://retro.nrc.nl/W2/Columns/Draad/archief.html", "991207.html"),
    ("https://retro.nrc.nl/W2/Lab/Mediarubrieken/internetarchief.html",
     "../../Nieuws/1999/12/07/Med/01.html"),
])
def test_nrc_column_requires_immediately_following_date_and_literal_date_path(base, path):
    raw = f'<a href="{path}">Site</a><br><tt>(7 december 1999)</tt>'.encode()
    row, = candidates(base, raw + raw)
    assert row['published'] == '1999-12-07' and row['href'] == path
    for invalid in (raw.replace(b"7 december", b"8 december"), raw.replace(b"07", b"08"),
                    raw.replace(b"<br>", b"<br><a href='elsewhere'>other</a>"),
                    raw.replace(b"1999", b"1999) (8 december 1999")):
        assert not candidates(base, invalid)


@pytest.mark.parametrize("encoding", ["utf-8", "cp932", "euc_jp"])
def test_japanese_issue_range_is_a_month_not_an_invented_publication_day(encoding):
    base = "https://segamania.net/back/index.html"
    label = ('<b>バックナンバー</b><br>2001年<br>2月：[<a href="2001/bn010221.html">21日〜28日</a>]'
             '<br>1999年<br><a href="bn990916.html">09月16日〜09月30日</a>')
    raw = label.encode(encoding)
    rows = candidates(base, raw)
    assert [r['published'] for r in rows] == ['2001-02', '1999-09']
    table = label.replace('2月：', '<table><tr><td>2月：</td><td>').replace(']<br>', ']</td></tr></table>')
    assert len(candidates(base, table.encode(encoding))) == 2
    assert len(candidates(base, table.replace('2月：', '5月：').encode(encoding))) == 1
    assert rows[0]['index_sha256'] == hashlib.sha256(raw).hexdigest()
    for invalid in (label.replace('28日', '29日'), label.replace('2001年', '2000年'),
                    label.replace('010221', '010220'), label.replace('21日', '30日')):
        assert len(candidates(base, invalid.encode(encoding))) == 1


def test_sportscience_newsletter_number_and_issue_directory_must_agree():
    base = "https://www.sportsci.org/jour/contentsissue.html"
    head = '<a href="0103/0103.htm">Volume 5 · Number 3 · Sept-Dec 2001</a>'.encode()
    link = b'<a href="0103/mt31.htm">Moving Together: Newsletter #31</a>'
    item, = candidates(base, head+link)
    assert item['published'] == '2001'
    assert len(candidates(base, b'<BASE TARGET=main>'+head+link)) == 1
    assert not candidates(base, b'<BASE TARGET=main href="https://other.example/">'+head+link)
    for invalid in (link, head+link.replace(b'0103/', b'0003/'), head+link.replace(b'31.htm', b'32.htm'),
                    head.replace(b'Sept-Dec', b'Dec-Jan') + link,
                    head + b'<a href="archive">Volume 6</a>' + link):
        assert not candidates(base, invalid)


def test_thm_annual_archive_uses_printed_issue_date_and_preserves_link_case():
    base = "https://www.txoriherri.com/news2001.htm"
    row = '<a href="THMNews86.htm">TXORI-HERRI MEDICAL NEWS Nº 86. 1 de Julio de 2001.</a>'.encode('latin1')
    item, = candidates(base, row)
    assert item['url'].endswith('/THMNews86.htm') and item['published'] == '2001-07-01'
    assert candidates(base, row.replace(b'Julio', b'setiembre'))[0]['published'] == '2001-09-01'
    for invalid in (row.replace(b'86.htm', b'76.htm'), row.replace(b'2001', b'2000'),
                    row.replace(b'1 de Julio', b'31 de Febrero')):
        assert not candidates(base, invalid)


def test_modem_archive_checks_the_printed_date_for_both_filename_orders():
    base = "https://www.lgrossman.com/mjnk/"
    early = b'<li><a href="mjnk1297.htm">Quest.</a> Website reviews. (December, 1997)</li>'
    late = b'<li><a href="mjnk9907.htm">Presents Tense</a> (July, 1999)</li>'
    assert [r['published'] for r in candidates(base, early+late)] == ['1997-12', '1999-07']
    assert not candidates(base, early.replace(b"December", b"May"))
    assert not candidates(base, late.replace(b"</li>", b" (June, 1999)</li>"))
    assert candidates(base, early.replace(b'1297.htm', b'1297.html'))
    assert not candidates(base, b'<li><a href="mjnk0201.htm">Blog</a> (February, 2001)</li>')


def test_fsu_review_month_is_limited_by_calendar_and_issue_part():
    base = "https://micro.magnet.fsu.edu/reviews/reviews1999.html"
    row = b'<a href="reviews0399.html">Reviews for March, 1999</a>'
    item, = candidates(base, row)
    assert item["published"] == "1999-03"
    assert not candidates(base, row.replace(b'03', b'04'))
    assert not candidates(base, row.replace(b'0399', b'0300').replace(b'1999', b'2000'))


@pytest.mark.parametrize("path", [
    b'https://www.schindler.org/psacot/20010226.html?utm_source=example',
    b'20010226.html#next', b'20010226&#x2e;html', b'../psacot/20010226.html',
    b'https://www.schindler.org:443/psacot/20010226.html',
    b'https://www.schindler.org@other.example/psacot/20010226.html',
])
def test_issue_url_must_be_an_unmodified_literal_under_the_enrolled_host(path):
    assert not candidates(WEEK, PS.replace(b'20010226.html', path))


def test_reject_late_redirect_even_after_valid_date_match():
    assert not candidates(WEEK, PS + b'<meta http-equiv="refresh" content="0; url=/other">')
    assert not candidates(WEEK.replace("https:", "http:"), PS)
    assert not candidates(WEEK + "#archive", PS)
    assert not candidates([WEEK], PS)
    assert not candidates(WEEK, None)


def test_fark_archive_rejects_multi_year_ranges_and_undated_links():
    base = "https://www.fark.com/archives/"
    row = b'<a href="/archives/2000-09-03">Archive from September 3, 2000</a>'
    item, = candidates(base, row)
    assert item['url'] == base + '2000-09-03' and item['published'] == '2000-09-03'
    for invalid in (row.replace(b'Archive from ', b''), row.replace(b'-03', b'-05'),
                    row.replace(b'September 3, 2000', b'Sept 23, 1997 to Feb 8, 1999')):
        assert not candidates(base, invalid)


def test_post_counts_require_complete_calendar_headers_in_the_same_table():
    base = "https://www.faisal.com/a/"
    months = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
    header = '<tr><th></th>'+''.join(f'<th>{m}</th>' for m in months)+'</tr>'
    row = '<tr><td>2001</td><td><a href="/a/2001/01/">69</a></td>'+'<td></td>'*11+'</tr>'
    grid = '<table>'+header+row+'</table>'
    item, = candidates(base, grid.encode())
    assert item['published'] == '2001-01'
    for invalid in (grid.replace('Jan', 'May'), grid.replace('/01/', '/02/'),
                    grid.replace('69', '0'), grid.replace(row, '</table><table>'+row)):
        assert not candidates(base, invalid.encode())


def test_family_edition_year_requires_the_correct_visible_intro():
    base = "https://www.netfamilynews.org/letterindex3.html"
    header = b'<p>This is an index to issues of our weekly newsletter for the year 2000.</p>'
    link = b'<a href="nl001222.html">Dec. 22</a>'
    item, = candidates(base, header + link)
    assert item['year'] == 2000 and item['published'] == '2000-12-22'
    for invalid in (link + header, header.replace(b'2000', b'2001') + link,
                    header + link.replace(b'12', b'11'), header.replace(b'<p>', b'<p hidden>') + link):
        assert not candidates(base, invalid)


def test_family_1999_short_year_and_original_slug_must_agree():
    base = "https://www.netfamilynews.org/letterindex2.html"
    intro = b"<p>This is an index to '99 issues of our weekly newsletter.</p>"
    link = b'<a href="sl991217.html">Dec. 17</a>'
    item, = candidates(base, intro + link)
    assert item['published'] == '1999-12-17'
    assert not candidates(base, intro + link.replace(b'sl99', b'nl99'))
    assert not candidates(base, intro.replace(b'99', b'98') + link)


@pytest.mark.parametrize("base,path", [
    ("https://kottke.org/everfresh", "/00/12/"),
    ("https://boston.conman.org/archive/", "/2000/12"),
])
def test_monthly_collections_check_both_visible_calendar_dimensions(base, path):
    header = b'<b>2000</b>'
    link = f'<a href="{path}">Dec</a>'.encode()
    row, = candidates(base, header+link)
    assert row['year'] == 2000 and row['published'] == '2000-12'
    for invalid in (link, b'<b>1999</b>'+link, header+link.replace(b"Dec", b"Nov"),
                    header+link.replace(b'"/', b'"//unrelated.test/')):
        assert not candidates(base, invalid)
