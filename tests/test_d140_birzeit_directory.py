"""Archived regional directory dates and their precision boundaries."""
import hashlib

import pytest

from creeperman.d140 import birzeit_directory as guide

ROOT = guide.ROOT
URL = ROOT.replace("index.html", "inc.html")
CAPTURE = "https://web.archive.org/web/20000119033823id_/http://www2.birzeit.edu:80/links/inc.html"
INDEX = ("""<title>The Complete Guide to Palestine's Websites</title>
<body data-wayback-url="https://web.archive.org/web/20000815060916id_/http://www.birzeit.edu:80/links/">
<b>CATEGORY INDEX:</b><a href="/sites/birzeit.edu/links/inc.html">internet &amp;<br>computers</a></body>""")
HREF = "http://office.example.org/"
ADDRESS = f'<b>Office: <a href="{HREF}" class="dead" aria-disabled="true">{HREF}</a></b>'
END = '<a href="#top">Top of page.</a>'
ADDED = "Added to Complete Guide: 29 February 1996"
REVIEW = "Review last updated: 16 September 1999"
ROW = f'{ADDRESS} founded in 1987. <font><b>{ADDED} / {REVIEW}.</b> {END}</font>'


def body(text=ROW):
    return (f'<title>Complete Guide - Internet &amp; Computers</title>\n<body data-wayback-url="{CAPTURE}">\n'
            f'{text}\n<b>CATEGORY INDEX:</b></body>').encode()


def test_closed_scope_and_carrier_only():
    guide.check_index(INDEX)
    with pytest.raises(ValueError, match="wrong Birzeit"):
        guide.check_index(INDEX.replace("200008", "200108"))
    assert guide.years(URL, "Internet &computers") == (2000,)
    assert not guide.years(URL, "Government & services")
    assert not guide.years(URL+"?mirror", "Internet & computers")
    assert not guide.years(URL.replace("inc.html", "invented.html"), "Internet & computers")
    assert not guide.entries(ROOT, body())
    assert not guide.entries(URL.replace("inc.html", "gns.html"), body())
    assert not guide.entries(URL, body().replace(b"/links/inc.html", b"/links/gns.html"))
    assert not guide.entries(URL, body().replace(b"20000119", b"20000231"))
    assert not guide.entries(URL, body().replace(b"Internet &amp; Computers", b"Arts &amp; Culture"))


def test_only_reviewed_edition_preserving_both_dates_and_dead_urls():
    raw = body()
    row, = guide.entries(URL, raw)
    assert row["selector"] == dict(locator="document", position=[3, ADDRESS.index("<a ")],
                                   hostname="office.example.org", reference=HREF)
    w = row["witness"]
    assert w["edition"] == "1999-09-16" and row["year"] == 1999
    assert w["guide_dates"] == {"added": "1996-02-29", "reviewed": "1999-09-16"}
    assert w["input_sha256"] == hashlib.sha256(raw).hexdigest() and w["mirror_original"] == CAPTURE
    assert w["listing"] == "Office" and w["source_url"] == URL and w["original_url"] == HREF
    assert w["entry_location"] and w["date_location"] and w["date_basis"]


@pytest.mark.parametrize("field, expected", [
    (ADDED, "1996-02-29"), (REVIEW, "1999-09-16"),
    ("Review Updated 10 June 1998, added to Complete Guide 1 May 1997", "1998-06-10"),
    ("Added to Complete Guide 3 April 1997. Review last updated 1 October 1999.", "1999-10-01"),
])
def test_distinct_date_forms(field, expected):
    row, = guide.entries(URL, body(f"{ADDRESS} reviewed. <b>{field}</b> {END}"))
    assert row["witness"]["edition"] == expected


@pytest.mark.parametrize("field", [
    "Review last updated 31 June 1999", "Review last updated 1 June 2000",
    "Reviewed 1998", "Review last updated 1 January 1995", "Copyright: 1 January 1997",
    ADDED+" / "+ADDED, REVIEW+" / "+REVIEW, "Added to Complete Guide 17 September 1999 / "+REVIEW,
    ADDED+" / Review last updated 1 Auguts 1999", ADDED+" / "+REVIEW+" / "+REVIEW,
])
def test_invalid_ambiguous_or_post_capture_date(field):
    assert not guide.entries(URL, body(f"{ADDRESS} reviewed. <b>{field}</b> {END}"))


@pytest.mark.parametrize("edit", [
    ROW.replace(HREF, "/sites/example.org/index.html", 1),
    ROW.replace(HREF, "http:/office.example.org", 1),
    ROW.replace(HREF, "http://changed.example.org/", 1),
    ROW.replace(HREF, "http://user@office.example.org/"),
    ROW.replace(END, ""), ROW.replace(END, '<a href="#other">Top of page.</a>'),
    ROW.replace("<b>Added", "<b>Other:</b><b>Added"),
    ROW.replace("<b>Added", "<p><b>Added"),
    ROW.replace("<b>Added", "<b hidden>Added"),
    ROW.replace("Office:", "Office"), ROW.replace("Office:", "HTTP 404:"),
    '<h4>WEBSITES THAT ONCE WERE BUT ARE NO LONGER</h4>'+ROW,
    "<b>CATEGORY INDEX:</b>"+ROW, "<nav>"+ROW+"</nav>",
])
def test_no_mirror_inference_narrative_or_cross_listing_date(edit):
    assert not guide.entries(URL, body(edit))


def test_observed_category_and_unique_native_review():
    import json

    from creeperman import source_execution
    from creeperman.d140 import directory_feed as feed, historical_review as review, material_routes

    item, = feed.candidates("birzeit", INDEX.encode())
    assert item["url"] == URL and item["index"] == ROOT and item["years"] == [2000]
    assert item["index_sha256"] == hashlib.sha256(INDEX.encode()).hexdigest()
    assert not feed.candidates("birzeit", INDEX.replace("inc.html", "ind.html").encode())
    assert material_routes.identify({"url": ROOT})[0] == "metadata_only"
    assert material_routes.identify({"url": URL}) == ("review_required", (guide.RECIPE,))
    raw = body()
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="fixture",
                origin_family="birzeit", contract="directory-birzeit-v1", format="html",
                input=dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
    _, stream = source_execution.parse_bytes(task, raw)
    observations = list(map(json.loads, stream.splitlines()))
    entry, = review.proposals(task, raw, observations)
    assert entry["year"] == 1999
    assert not review.proposals(task, raw, observations + observations)
    with pytest.raises(ValueError):
        review.proposals(task, raw+b" ", observations)


def test_mirror_award_badge_is_not_a_second_listing():
    badge = ('<a href="/sites/birzeit.edu/links/goldeno.html">'
             '<img src="/sites/birzeit.edu/links/images/tree2.gif"></a>')
    raw = body(ROW.replace(ADDRESS, ADDRESS+badge))
    row, = guide.entries(URL, raw)
    assert row["selector"]["reference"] == HREF and row["year"] == 1999
    assert not guide.entries(URL, raw.replace(b"tree2.gif", b"advert.gif"))
    assert not guide.entries(URL, raw.replace(b"goldeno.html", b"links.html"))
