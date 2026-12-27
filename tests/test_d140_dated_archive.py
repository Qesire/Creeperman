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
