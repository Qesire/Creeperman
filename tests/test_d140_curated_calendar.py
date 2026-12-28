"""Only a dated, witnessed directory entry can schedule a new carrier."""
import hashlib

import pytest

from creeperman.d140.curated_calendar import candidates, supports

LIB = "https://libr.org/juice/tocvol2.html"
TITLE = "<title>Library Juice TOC's, V.2 - back issues</title>"
PATH = "issues/vol2/LJ_2.38.html"
LABEL = "Library Juice 2:38, September 29, 1999"
LINK = f'<a href="{PATH}">{LABEL}</a>'


def test_known_directory_stays_recognized_even_when_the_body_is_unusable():
    assert supports(LIB)
    assert not supports(LIB + "?page=1")
    assert not supports(LIB.replace("libr.org", "libr.org.invalid"))
    assert not candidates(LIB, (TITLE.replace("back issues", "404 error") + LINK).encode())
    assert not candidates(LIB, (TITLE.replace("Library", "Unofficial Library") + LINK).encode())


def test_qualified_edition_retains_exact_evidence():
    raw = (TITLE+"\n"+LINK+LINK).encode()
    assert candidates(LIB, raw) == [dict(
        index=LIB, href=PATH, url="https://libr.org/juice/"+PATH, year=1999,
        published="1999-09-29", rank=2, title=LABEL, index_sha256=hashlib.sha256(raw).hexdigest(),
        position=[2, 0])]


@pytest.mark.parametrize("html", [
    LINK.replace("vol2", "vol3"), LINK.replace("2:38", "2:37"), LINK.replace("1999", "2000"),
    LINK.replace("September 29", "September 31"), LINK.replace(PATH, PATH+"?x=2"),
    LINK.replace(PATH, "//external.org/juice/"+PATH), LINK.replace("issues", "%69ssues"),
    LINK.replace("href", 'href="/evil" href'), LINK.replace("href", "hidden href"),
    LINK.replace("href", 'onclick="location.href=next" href'), LINK.replace("href", "ping href"),
    LINK.replace("href", "download href"), '<base href="/">'.format()+LINK,
    '<meta http-equiv="refresh" content="2">'+LINK, LINK.removesuffix("</a>"),
    LINK+LINK.replace("29,", "28,"), LINK.replace("issues", "issu&#101;s"),
    LINK.replace(PATH, "http://libr.org@other.org/juice/"+PATH),
])
def test_conflicting_or_ineligible_references(html):
    assert not candidates(LIB, (TITLE+html).encode())


def test_special_formats_and_volume_binding():
    raw = b"""<title>Library Juice TOC's, V.1</title>
    <a href="/juice/issues/vol1/LJ_39.html">Library Juice Number 39, October 28, 1998</a>"""
    assert candidates(LIB.replace("vol2", "vol1"), raw)[0]["year"] == 1998
    assert not candidates(LIB, raw)
    assert not candidates(LIB.replace("libr.org", "other.org"), raw)
    assert not candidates(LIB, (TITLE.replace("V.2", "V.3")+LINK).encode())
    supplement = raw.replace(b"1998</a>", b"1998 - Intellectual Freedom Supplement</a>")
    assert candidates(LIB.replace("vol2", "vol1"), supplement)[0]["published"] == "1998-10-28"


def test_numbered_supplements_must_match_filename_and_print_their_own_date():
    root = LIB.replace("vol2", "vol3")
    title = TITLE.replace("V.2", "V.3")
    link = '<a href="issues/vol3/LJ_3.17.sup2.html">Library Juice 3:17 Supplement 2, May 3, 2000</a>'
    raw = title + link + link.replace("sup2", "sup1") + link.replace(", May 3, 2000", "")
    second, = candidates(root, raw.encode())
    assert second["href"].endswith(".sup2.html") and second["published"] == "2000-05-03"
    raw = title + link.replace("sup2", "sup").replace("Supplement 2", "Supplement")
    assert candidates(root, raw.encode())[0]["href"].endswith(".sup.html")


def test_business_month_and_annual_subject_directory():
    raw = b"""<title>Tales from the Terminal Room - Archives</title>
    <a href="2000/aug2000.shtml">Issue No. 12, July/August 2000</a>
    <a href="1999/nov1999.shtml">Issue No. 12, December 1999</a>
    <a href="2000/dec2001.shtml">Issue No. 27, December 2001</a>
    <a href="2002/may2002.shtml">Issue No. 32, May 2002</a>"""
    monthly, = candidates("https://www.rba.co.uk/tfttr/archives/archives.html", raw)
    assert monthly["year"] == 2000 and monthly["href"] == "2000/aug2000.shtml"
    assert monthly["published"] == "2000-07/2000-08"
    annual, = candidates("https://goldsheetlinks.com/gsn2026.htm",
        b"""<title>GOLDSHEET/COINSHEET/OILSHEET News</title>
        <a href="gsn1999.htm">1999</a><a href="gsn1998.htm">1999</a>
        <a href="gsn2003.htm">2003</a><a href="other2001.htm">2001</a>""")
    assert annual["year"] == 1999 and annual["published"] == "1999"


def test_school_directory_retains_annual_list_only():
    root = "https://nshdpi.ca/IS/wwwschools/nschools.html"
    title = "<title>Nova Scotia Schools Online</title>"
    link = '<a href="school00.html">April 2000: &nbsp; List of 179 Nova Scotia P-12 Schools With Websites</a>'
    raw = title + link + link.replace("2000", "1999") + link.replace("00", "02")
    item, = candidates(root, raw.encode())
    assert item["href"] == "school00.html" and item["published"] == "2000-04"
    assert not candidates(root, (title + link.replace("school00", "https://other.org/school00")).encode())
    assert not candidates(root, (title + link.replace("April", "May")).encode())


def test_canadian_government_supplement_checks_issue_and_imprint():
    base = "https://publications.gc.ca/site/eng/supplementaryChecklist/"
    root = base + "archivedIssues.html"
    title = "<title>Archived Supplementary Checklist issues - Government of Canada Publications - Canada.ca</title>"
    href = "/site/eng/supplementaryChecklist/issues/1999/99-02-Supp-eng.html"
    link = f'<a href="{href}">ARCHIVED&mdash;99-02-Supp (October 8, 1999)</a>'
    row, = candidates(root, (title + link).encode())
    assert row["published"] == "1999-10-08" and row["href"] == href
    assert not candidates(root + "?sy=1999", (title + link).encode())
    for bad in [link.replace("/1999/", "/1998/"), link.replace("/99-02", "/99-01"),
                link.replace("1999)", "1998)"), link.replace("October 8", "February 30"),
                link.replace("1999", "2002").replace("99-02", "02-02"),
                link.replace("Supp-eng", "Supp-fra"), link.replace(href, href+"?wbdisable=true")]:
        assert not candidates(root, (title + bad).encode())


def test_look_around_only_accepts_annual_listings():
    root = "https://www.lookaround123.com/labkmrks.htm"
    raw = b"""<title>LOOK AROUND ... bookmarks - main page</title>
    <a href="labkmkkt.htm">Select by Category</a>
    <a href="la99bkmk.htm">1998 Listings</a>
    <a href="lanubkmk.htm">1998 Listings</a>
    <a href="la99bkmk.htm">1999 Listings</a>
    <a href="la00bkmk.htm">2000 Update</a>"""
    assert [row["year"] for row in candidates(root, raw)] == [1998, 1999, 2000]


def test_fair_inventory_binds_release_ordinal_and_date_in_same_list_item():
    root = "https://clintonwhitehouse5.archives.gov/textonly/OMB/procurement/fair-index.html"
    raw = b"""<title>The Federal Activities Inventory</title>
    <ul><li><a href="fair2agencycontact.html">List of Agency Web-sites</a>
    for Second Year 2000 Inventory Release, from which inventories can be accessed</li>
    <li><a href="fair1agencycontact.html">List of Agency Web-sites</a>
    for Second Year 2000 Inventory Release, wrong ordinal</li>
    <li><a href="fair1agencycontact.html">List of Agency Web-sites</a></li>
    <li>for First Year 2000 Inventory Release, not the same item</li></ul>"""
    item, = candidates(root, raw)
    assert item["year"] == 2000 and item["href"] == "fair2agencycontact.html"
    banner = b"<title>The Federal Activities Inventory</title>"
    mirrored, = candidates(root, banner + raw)
    assert mirrored["url"] == item["url"]
    assert not candidates(root, b"<title>New inventory</title>" + raw)
    assert not candidates(root, banner + banner + raw)
    assert not candidates(root.replace("house5", "house4"), raw)
    assert not candidates(root, raw.replace(b"2000", b"2001"))


def test_bookmark_calendars_bind_explicit_quarter_and_two_approved_hosts_only():
    root = "https://faculty.trinity.edu/rjensen/bookurl.htm"
    target = "http://cs.trinity.edu/rjensen/Webjen/book99Q4.htm"
    raw = f"""<title>Links to Bob Jensen's New Webjen/bookmarks</title>
    <p>Quarter 4: October 1 - December 31, 1999 go to <a href="{target}">{target}</a></p>""".encode()
    approved = ["faculty.trinity.edu", "cs.trinity.edu"]
    assert not candidates(root, raw)
    assert not candidates(root, raw, hosts=approved[1:])
    assert not candidates(root, raw, hosts=approved[:1])
    item, = candidates(root, raw, hosts=approved)
    assert item["year"] == 1999 and item["url"] == target.replace("http:", "https:")
    assert not candidates(root, raw.replace(b"Quarter 4", b"Quarter 3"), hosts=approved)
    assert not candidates(root, raw.replace(b"1999", b"1998"), hosts=approved)
    assert not candidates(root, raw.replace(b"October 1", b"June 1"), hosts=approved)
    assert not candidates(root, raw.replace(b"cs.trinity.edu", b"other.org"), hosts=approved+["other.org"])


@pytest.mark.parametrize("period,slug,printed,stamp", [
    ("199904", "43099", "4/30/99", "1999-04-30"),
    ("200009", "september-29-2000", "September 29, 2000", "2000-09-29"),
    ("200001", "1312000", "1/31/2000", "2000-01-31"),
    ("200112", "122101", "12/21/01", "2001-12-21"),
])
def test_daily_bulletin_requires_month_title_slug_and_literal_date(period, slug, printed, stamp):
    month = {"04": "April", "09": "September", "01": "January", "12": "December"}[period[4:]]
    root = "https://www.benton.org/archive/"+period
    href = "/content/communications-related-headlines-"+slug
    raw = f"""<title>{month} {period[:4]} | Benton Institute for Broadband &amp; Society</title>
    <h2><a href="{href}">Communications-related Headlines for {printed}</a></h2>
    <a href="{href}">Read more about Communications-related Headlines for {printed}</a>"""
    item, = candidates(root, raw.encode())
    assert item["published"] == stamp and item["year"] == int(period[:4])
    assert not candidates(root, raw.replace(href, href+"-2020").encode())
    assert not candidates(root, raw.replace(printed, "1/45/99").encode())
    assert not candidates(root[:-2]+"08", raw.encode())
    assert not candidates(root, raw.replace(href,"https://www.benton.org.example"+href).encode())


def test_daily_bulletin_uses_one_printed_address_per_issue():
    root = "https://www.benton.org/archive/200009"
    href = "/content/communications-related-headlines-september-29-2000"
    label = "Communications Related Headlines for September 29, 2000"
    raw = "<title>September 2000 | Benton Institute for Broadband &amp; Society</title>"
    for suffix in ("-1", "-0", ""):
        raw += f'<a href="{href}{suffix}">{label}</a>'
        item, = candidates(root, raw.encode())
        assert item["href"] == href + suffix and item["published"] == "2000-09-29"


UPLINK = "https://thescoop.org/uplink/topics/technology.html"
MASTHEAD = "<title>Technology — Uplink Archive</title>"
CARD = """<article class="article-card">
  <h2 class="article-card__title">
    <a href="/uplink/article/2000-januaryfebruary-resource-list.html">Web links</a>
  </h2>
  <div class="article-card__meta">
    <span class="author">Editor</span><span class="date">January/February 2000</span>
  </div>
  <p class="article-card__summary">A list of resources for reporters.</p>
</article>"""


def test_uplink_binds_printed_months_and_prioritizes_guides_over_summary_signals():
    secondary = (CARD.replace("resource-list", "maps").replace("Web links", "GIS")
                 .replace("resources", "websites").replace("January/February", "March")
                 .replace("januaryfebruary", "march"))
    main, other = candidates(UPLINK, (MASTHEAD + CARD + secondary).encode())
    assert main["published"] == "2000-01/2000-02" and main["rank"] > other["rank"]
    assert main["href"] == "/uplink/article/2000-januaryfebruary-resource-list.html"
    assert other["published"] == "2000-03"
    assert not candidates(UPLINK, (MASTHEAD + CARD.replace("Web links", "GIS")).encode())


@pytest.mark.parametrize("old,new", [
    ("2000-", "1999-"), ("2000", "2002"), ("januaryfebruary", "january"),
    ("January/February", "December/January"), ("article-card__meta", "unrelated"),
    ('class="date"', 'class="date" hidden'), ("</span>", "</span><span class='date'>2001</span>"),
    ("</article>", ""), ("article-card__title", "other"), ('href="/uplink/', 'href="//other.org/uplink/'),
    ("<article ", "<article hidden "), ("article-card__summary", "sponsored"),
    ("resource-list", "a" * 512),
])
def test_uplink_rejects_uncorroborated_issue(old, new):
    assert not candidates(UPLINK, (MASTHEAD + CARD.replace(old, new)).encode())


def test_uplink_does_not_borrow_the_next_imprint():
    no_date = CARD.replace('class="date"', 'class="subtitle"')
    no_link = CARD.replace('href=', 'data-href=')
    assert not candidates(UPLINK, (MASTHEAD + no_date + no_link).encode())
    assert not candidates(UPLINK, (MASTHEAD + CARD.replace("January/February", "May/August")
                                    .replace("januaryfebruary", "mayaugust")).encode())
    assert not candidates(UPLINK, (MASTHEAD + CARD.replace("January/February", "December/January")
                                    .replace("januaryfebruary", "decemberjanuary")).encode())
