"""A page date may open an issue for inspection, never date its references."""
import hashlib

import pytest

from creeperman.d140 import dated_archive as archive

BASE = "https://bulletin.example.org/archive/"
CLIR = "https://www.clir.org/pubs/issues/"
NTK = "https://www.ntk.net/"
TITLE = "<title>Web Newsletter</title><h1>Back issues</h1>\n"
CLIR_TITLE = "<title>CLIR News &#8226; CLIR</title><h1>CLIR Issues Archive</h1>"
LINK = '<a href="1999/04/30/">30 April 1999</a>'


def test_clir_dual_month_labels_bind_actual_issue_ordinals_and_path_month():
    body = (CLIR_TITLE + '<h2>2001</h2>'
            '<a href="https://www.clir.org/2001/11/clir-issues-number-24/">November/December 2001, Number 24 </a>'
            '<a href="/2001/04/clir-issues-number-20/">March/April 2001, Number 20</a>'
            '<a href="/2001/03/clir-issues-number-22/">March/April 2001, Number 20</a>'
            '<a href="/2001/05/clir-issues-number-21/">March/April 2001, Number 21</a>').encode()
    first, second = archive.candidates(CLIR, body)
    assert first["published"] == "2001-11/2001-12"
    assert second["published"] == "2001-03/2001-04"
    assert second["href"] == "/2001/04/clir-issues-number-20/"
    assert second["url"] == "https://www.clir.org/2001/04/clir-issues-number-20/"


@pytest.mark.parametrize("title", ["Need To Know", "NTK now", "Need to Know Archives", "NTKnow"])
def test_ntk_read_short_year_only_in_its_observed_calendar_path(title):
    body = (f"<title>{title}</title>" +
            '<a href="/1999/04/30/">30/04/99</a>'
            '<a href="http://www.ntk.net/2000/02/29/">29/02/00</a>'
            '<a href="/2000/01/04/">04/01/99</a>'
            '<a href="/1999/02/29/">29/02/99</a>'
            '<a href="/1999/05/03/">05/03/99</a>').encode()
    items = archive.candidates(NTK, body)
    assert [row["published"] for row in items] == ["1999-04-30", "2000-02-29"]
    assert items[1]["url"] == items[1]["href"].replace("http:", "https:")
    assert not archive.candidates(BASE, (TITLE + '<a href="/1999/04/30/">30/04/99</a>').encode())


def test_exact_original_bytes_and_positions_across_relative_and_absolute_urls():
    body = (TITLE + LINK + '<a href="http://bulletin.example.org/archive/1999/04/30/">April 30, 1999</a>'
            '<a href="/archive/2000/03/newsletter.html"><b>March</b> 2000</a>'
            '<a href="/1998-09-01.html">1998-09-01</a>\nCafé').encode("latin1")
    first, second, third = archive.candidates(BASE, body)
    assert first == dict(url=BASE+"1999/04/30/", year=1999, published="1999-04-30", rank=1,
                         title="30 April 1999", index=BASE, href="1999/04/30/", position=[2, 0],
                         index_sha256=hashlib.sha256(body).hexdigest())
    assert second["published"] == "2000-03"
    assert third["published"] == "1998-09-01"


@pytest.mark.parametrize("bad", [
    'https://elsewhere.example.org/1999/04/30/', '//bulletin.example.org/1999/04/30/',
    'http://bulletin.example.org.another.example/1999/04/30/', 'https://user@bulletin.example.org/1999/04/30/',
    'https://bulletin.example.org:443/1999/04/30/', 'javascript:1999/04/30/', '../1999/04/30/',
    '1999/04/30/?utm_campaign=archive', '1999/04/30/#page', 'tracking/1999/04/30/', 'ads/1999/04/30/',
    '1999/04/30/image.png', '1999/04/30/profile/', '1999/04/', '1999/', '1999/04/29/', '1999/05/30/',
    '1998/04/30/', '2000/1999/04/30/', '1999/04/%33%30/', '1999//04/30/', '1999/13/30/',
])
def test_refuse_foreign_hosts_non_issues_and_disagreeing_dates(bad):
    assert not archive.candidates(BASE, (TITLE + LINK.replace("1999/04/30/", bad)).encode())


@pytest.mark.parametrize("wrapper", [
    '<nav>{}</nav>', '<footer>{}</footer>', '<span class="advertisement">{}</span>',
    '<div class="primary-navigation">{}</div>', '<div id="sponsored">{}</div>',
    '<aside>{}</aside>', '<div hidden>{}</div>', '<div style="visibility: hidden">{}</div>',
    '<section aria-hidden="true">{}</section>', '<h2>2000</h2>{}', '<base href="https://elsewhere.example/">{}',
    '<h2>1999</h2>{}<a href="1999/04/30/">29 April 1999</a>',
])
def test_unrelated_or_contradictory_context(wrapper):
    assert not archive.candidates(BASE, (TITLE + wrapper.format(LINK)).encode())


@pytest.mark.parametrize("anchor", [
    LINK[:-4], LINK.replace('href=', 'ping="/click" href='), LINK.replace('href=', 'rel="sponsored" href='),
    LINK.replace("30 April 1999", "April 1999"), LINK.replace("30 April 1999", "Click through 30 April 1999"),
    LINK.replace("30 April 1999", "30 April 1999 - Special offer"), LINK.replace("1999", "1995"),
    LINK.replace("1999", "2002"), LINK.replace("30 April 1999", "30 April 2000"),
    LINK.replace("30 April 1999", "") + "30 April 1999",
])
def test_only_visible_anchored_dates_of_the_right_calendar(anchor):
    assert not archive.candidates(BASE, (TITLE + anchor).encode())


@pytest.mark.parametrize("heading", ["", "<title>News</title>", "<title>Index</title>",
                                     "<title>Access denied - weekly archive</title>"])
def test_require_newsletter_and_archive_context(heading):
    assert not archive.candidates(BASE, (heading + LINK).encode())


def test_foreign_archive_identity():
    assert not archive.candidates(CLIR, (TITLE + LINK).encode())
    assert not archive.candidates(NTK, (TITLE + LINK).encode())
    with pytest.raises(ValueError):
        archive.candidates("http://bulletin.example.org/", (TITLE + LINK).encode())


VOLUME = BASE + "20/index/"
VOLUME_TITLE = "<title>Bulletin Digest Volume 20 Index</title><h1>Bulletin Digest<br>Volume 20 Index</h1>\n"
ISSUE = '<a href="/Archive/20/01">Volume 20 Issue 01 (Thursday 1 October 1998)</a>'


@pytest.mark.parametrize("suffix", ["index/", "index.html", "00", ""])
def test_numbered_volumes_require_actual_issue_anchors_and_preserve_case(suffix):
    url = BASE + "20/" + suffix
    body = (VOLUME_TITLE + ISSUE + ISSUE +
            '<a href="/Archive/20/17">Volume 20 Issue 17 (Weds 20 January 1999)</a>'
            '<a href="/Archive/20/18">Volume 20 Issue 18 (Tuesday 29 February 2000)</a>').encode()
    first, second, third = archive.candidates(url, body)
    assert first == dict(url="https://bulletin.example.org/Archive/20/01", year=1998,
                         published="1998-10-01", rank=1, title="Volume 20 Issue 01 (Thursday 1 October 1998)",
                         index=url, href="/Archive/20/01", position=[2, 0], index_sha256=hashlib.sha256(body).hexdigest())
    assert [second["published"], third["published"]] == ["1999-01-20", "2000-02-29"]


@pytest.mark.parametrize("link", [
    ISSUE.replace("Thursday", "Friday"), ISSUE.replace("Thursday", "Weds"),
    ISSUE.replace("1 October", "31 September"), ISSUE.replace("1 October 1998", "29 February 1999"),
    ISSUE.replace("1998", "1995"), ISSUE.replace("1998", "2002"), ISSUE.replace("Volume 20", "Volume 21"),
    ISSUE.replace("/20/", "/21/"), ISSUE.replace("Issue 01", "Issue 02"), ISSUE.replace("/01", "/1"),
    ISSUE.replace("01", "00"), ISSUE.replace("01", "01x"), ISSUE.replace("/Archive/", "/other/"),
    ISSUE.replace("/Archive/", "//other.example/Archive/"), ISSUE.replace("href", 'onclick="go()" href'),
    ISSUE.replace("href", 'ping="/other" href'), ISSUE.replace("/01", "/01#topic"),
    ISSUE.replace("/01", "/01?click=1"), ISSUE.replace("/01", "/01//"),
    ISSUE.replace(" (Thursday 1 October 1998)</a>", "</a> (Thursday 1 October 1998)"),
    ISSUE.replace(")</a>", " archive only)</a>"), ISSUE[:-4], "<nav>" + ISSUE + "</nav>",
    "<span hidden>" + ISSUE + "</span>", "<h2>1999</h2>" + ISSUE,
    ISSUE + ISSUE.replace("Thursday 1", "Friday 2"),
    ISSUE + ISSUE.replace("Thursday 1", "Saturday 1"),
    ISSUE + ISSUE.replace("/01", "/01.html"),
])
def test_volume_rejects_bad_dates_ambiguous_issues_and_untrusted_links(link):
    assert not archive.candidates(VOLUME, (VOLUME_TITLE + link).encode())


@pytest.mark.parametrize("base,title", [
    (BASE, VOLUME_TITLE), (BASE + "12/index/", VOLUME_TITLE), (VOLUME, TITLE),
    (VOLUME, VOLUME_TITLE.replace("20", "21", 1)),
    (VOLUME, VOLUME_TITLE.replace("20 Index</h1>", "21 Index</h1>")),
    (VOLUME, VOLUME_TITLE + '<base href="https://other.example/">'),
])
def test_volume_requires_agreement_between_archive_title_and_path(base, title):
    assert not archive.candidates(base, (title + ISSUE).encode())


def test_dated_press_releases_require_visible_corroboration():
    from creeperman.d140.dated_archive import candidates
    base = "https://press.example.org/news/news.htm"
    heading = b"<title>Publisher</title><p><b>Press Releases</b></p>"
    full = b'<p><a href="pr_20010801.htm"><b>Site A</b></a> 01 August 2001</p>'
    short = b'<p><b><a href="pr_19990915.htm">Site B</a></b>, 15 Sep 99</p>'
    rows = candidates(base, heading + full + short + full)
    assert [i["published"] for i in rows] == ["2001-08-01", "1999-09-15"]
    assert rows[0]["url"] == "https://press.example.org/news/pr_20010801.htm"
    assert not candidates(base, heading + full + full.replace(b"01 August", b"02 August"))
    assert not candidates(base, full + heading)
    for bad in (full.replace(b"20010801", b"20010230"), full.replace(b" 01 August 2001", b""),
                full.replace(b"01 August", b"01 July"), full.replace(b" 2001", b" 1999"),
                full.replace(b"pr_", b"//ads.example/pr_"), full.replace(b"pr_", b"../pr_"),
                full.replace(b"<p>", b"<p hidden>"), full.replace(b"</a>", b""),
                full.replace(b"href", b"onclick='go' href"), full.replace(b" 01", b"<a href='x'>Other</a> 01"),
                short.replace(b"15 Sep 99", b"15 Sep 89")):
        assert not candidates(base, heading + bad)
