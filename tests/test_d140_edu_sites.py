"""Great Sites calendar links are article discovery, not target-year proof."""
import hashlib

import pytest

from creeperman.d140 import edu_sites as sites


HOME = """<title>Great Sites for Teaching | Education World</title>
<p><a href="/a_sites/archives/"><img></a><b>OTHER RECENT ARTICLES</b></p>"""
ARCHIVE = """<title>Archives | Education World</title>
<a href="/a_sites/archives/all.shtml">View ALL Great Sites for Teaching Articles by Date</a>"""
INDEX = """<title>Articles by Date | Education World</title>
<a href="/a_sites/">Great Sites for Teaching</a>
<center>A R T I C L E S &nbsp; B Y &nbsp; D A T E</center>
<ul>
"""
ITEM = '<li><a href="/a_sites/sites091.shtml"><b>Cooking</b></a> --<i>06/26/2001</i><p> </p></li>'


def rows(content):
    return sites.candidates("edusiteall", (INDEX+content+"</ul>").encode())


def test_calendar_steps_only_follow_witnessed_paths_and_labels():
    assert sites.children("edusites", HOME) == {"edusitearchive"}
    assert sites.children("edusitearchive", ARCHIVE) == {"edusiteall"}
    for before, after in [("OTHER", "LATER"), ("<img>", ""), ("<a href", "<a hidden href"),
                          ("/archives/", "/archives/all.shtml")]:
        assert not sites.children("edusites", HOME.replace(before, after))
    for before, after in [("Articles", "Links"), ("all.shtml", "all.shtml#new"),
                          ('href="', 'href="//else.example.org'), ("<a href", "<a href='/' href")]:
        assert not sites.children("edusitearchive", ARCHIVE.replace(before, after))
    with pytest.raises(ValueError, match="wrong Great Sites"):
        sites.children("edusites", ARCHIVE)


def test_calendar_keeps_original_article_position_and_immediate_date():
    other = ITEM.replace("091", "008").replace("Cooking", "Food").replace("06/26/2001", "02/29/2000")
    content = ITEM + ITEM + other
    first, last = rows(content)
    assert first == dict(url="https://www.educationworld.com/a_sites/sites091.shtml", year=2001,
                         rank=2, years=[2001], published="2001-06-26", index=sites.PAGES["edusiteall"],
                         index_sha256=hashlib.sha256((INDEX+content+"</ul>").encode()).hexdigest(),
                         position=[5, 4], title="Cooking", href="/a_sites/sites091.shtml")
    assert sites.issue(first["url"]) == "091"
    assert last["published"] == "2000-02-29" and last["years"] == [2000]
    assert not rows(ITEM + ITEM.replace("Cooking", "Reading"))
    assert not rows(ITEM + ITEM.replace("06/26", "06/27"))
    with pytest.raises(ValueError, match="wrong Great Sites"):
        sites.candidates("edusiteall", (INDEX.replace("Great Sites", "Other Sites")+ITEM+"</ul>").encode())


@pytest.mark.parametrize("before,after", [
    ("091", "003"), ("091", "062"), ("091", "070"), ("091", "092"),
    ("/a_sites/", "/a_tech/sites/"), ("/a_sites/", "//else.example.org/a_sites/"),
    ("shtml", "shtml?other"), ("shtml", "shtml#fragment"), ("href=", "href='/' href="),
    ("<li>", "<li hidden>"), ("<i>", "<i hidden>"), ("06/26/2001", "02/29/2001"),
    ("2001", "2002"), (" --", " Updated --"), ("<i>", "</li><li><i>"),
    ("</i>", "</i><i>01/10/2000</i>"), ("</a>", "</a><a href='/'>More</a>"),
])
def test_no_foreign_series_redirects_or_mixed_date_witnesses(before, after):
    assert not rows(ITEM.replace(before, after))


ARTICLE = "https://www.educationworld.com/a_sites/sites090.shtml"
REVIEW = f"""<title>Zoos | Education World</title>
<link rel="canonical" href="{ARTICLE}">
<div class="field-name-body"><h2>Zoos</h2>
<p><b><i>Education World's Great Sites for Teaching About ... page highlights web sites.</i></b></p>
<ol><li><a href="http://zoo.example.org/ "><b>Zoo</b></a><br>
<b><a href="http://zoo.example.org/">http://zoo.example.org/</a></b><br>
Read <a href="https://other.example.org/">other articles</a></li></ol>
<p>Article by Author<br> Education World® <br> Copyright © 2001 Education World</p>
<div align="center">06/19/2001</div></div>"""


def test_review_uses_only_an_exact_printed_address_and_two_date_witnesses():
    row, = sites.entries(ARTICLE, REVIEW.encode())
    assert row["selector"] == dict(position=[6, 3], hostname="zoo.example.org",
                                   reference="http://zoo.example.org/", locator="document")
    assert row["year"] == 2001 and row["witness"]["edition"] == "2001-06-19"
    assert row["witness"]["input_sha256"] == hashlib.sha256(REVIEW.encode()).hexdigest()
    assert row["witness"]["listing"] == "Zoo" and row["witness"]["recipe"] == sites.RECIPE
    assert not sites.entries(ARTICLE.replace("090", "089"), REVIEW.encode())
    assert not sites.entries(ARTICLE, REVIEW.encode()+b"\xff")
    old = REVIEW.replace("090", "038").replace("2001", "2000").replace("06/19", "08/07")
    old = old.replace('<div align="center">08/07/2000</div>', '<center><p>08/07/2000</p></center>')
    row, = sites.entries(ARTICLE.replace("090", "038"), old.encode())
    assert row["witness"]["edition"] == "2000-08-07"


@pytest.mark.parametrize("before,after", [
    ("canonical", "next"), ("Zoos |", "Other |"), ("Great Sites", "News"),
    ("06/19/2001", "06/31/2001"), ("06/19/2001", "06/19/2000"), ("06/19/2001", ""),
    ("© 2001", "© 2002"), ("2001 Education", "2001 Other"),
    ("<ol>", "Links updated 2007<ol>"), ("</ol>", "</ol>Revised 2003"),
    ("</ol>", "</ol><center>06/19/2007</center>"), ("</ol>", ""),
    ("</li>", ""), ("<li>", "<li hidden>"), ("<li>", "<li>See also "),
    ("<b>Zoo", "<b>Not found"), ('/ "', '/other"'), (">http://", ">https://"),
    ("<b><a href=", "<b><a href='/' href="), ("</a><br>", "</a><br>Related "),
    ("zoo.example.org", "login@zoo.example.org"), ("zoo.example.org", "ads.educationworld.com"),
    ("</div></div>", "</div>"), ("<ol>", "<ol><li>"), ("</ol>", "</ol><ol></ol>"),
])
def test_no_dating_from_serial_copyright_or_another_website(before, after):
    assert before in REVIEW
    assert not sites.entries(ARTICLE, REVIEW.replace(before, after).encode())


def test_date_disagreement_with_archive_is_not_resolved_by_calendar_year_alone():
    for serial in ("026", "029"):
        assert not sites.entries(ARTICLE.replace("090", serial), REVIEW.replace("090", serial).encode())


def test_feed_to_native_review_preserves_unambiguous_undated_observation():
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed as feed, historical_review, material_routes

    for key, body, child in (("edusites", HOME, "edusitearchive"), ("edusitearchive", ARCHIVE, "edusiteall")):
        observed = set()
        assert feed.candidates(key, body.encode(), next_pages=observed) == []
        assert observed == {child} and child in feed.PAGES and feed._family(child) == "edusites"
        assert material_routes.identify(dict(url=feed.INDEXES[key])) == ("metadata_only", (sites.RECIPE,))
    item = ITEM.replace("091", "090").replace("Cooking", "Zoos").replace("06/26", "06/19")
    candidate, = feed.candidates("edusiteall", (INDEX+item+"</ul>").encode())
    assert candidate["url"] == ARTICLE
    assert material_routes.identify(dict(url=ARTICLE)) == ("review_required", (sites.RECIPE,))
    raw = REVIEW.encode()
    task = dict(source_url=ARTICLE, source_id="zoos", format="html", origin_family="edusites",
                contract="directory-edusites-v1", input=dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw)))
    expected, = sites.entries(ARTICLE, raw)
    original = dict(kind="html_reference", source_original_url=ARTICLE, source_id="zoos", origin_family="edusites",
                    hostname="zoo.example.org", original_url="http://zoo.example.org/", position=[6, 3],
                    locator="document", observed_year=None, year_evidence_for_target=False)
    record = dict(record_type="observation", record=original)
    assert historical_review.proposals(task, raw, [record]) == [expected]
    assert not historical_review.proposals(task, raw, [record, record])
    for change in [dict(position=[5, 8]), dict(observed_year=2001), dict(extraction=dict(status="rejected"))]:
        other = dict(record, record=dict(original, **change))
        assert not historical_review.proposals(task, raw, [other])
