"""Month-specific Education World discovery and strictly local review evidence."""
import hashlib

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed, education_catalog as edu, source_tree


URL = "https://www.educationworld.com/awards/past/r0598-01.shtml"
EARLY = b"""<title>January 1996 - May 1998 | Education World</title>
<b>May 1998</b><ul>
<li><a href="/awards/past/r0598-01.shtml">Example</a></li>
<li><a href="/awards/past/r0598-01.shtml">Duplicate</a></li>
<li><a href="/awards/past/r0197-01.shtml">Different edition</a></li>
</ul><b>January 1997</b>
<li><a href="/awards/past/r0197-02.shtml"><b>Old</b> review</a></li>
<b>APRIL 1996</b><li><a href="/awards/past/r0496-02.shtml">Early</a></li>
<b>January 2002</b><li><a href="/awards/past/r0496-03.shtml">Misplaced</a></li>"""
REVIEW = b"""<title>Example | Education World</title>
<a href="/awards/past/months/">By Date</a><b>May, 1998</b>
<center>S I T E &nbsp; R E V I E W</center>
<table><tr><td><span><b>May, 1998</b></span><p><img><br>
<a href="https://school.example.org/"><b>Example</b></a><br>
<a href="https://school.example.org/">https://school.example.org/</a><br>
<span>GRADE LEVEL: K-12</span></p>
<table><tr><td>CONTENT: <a href="https://related.example.org/">Another site</a></td></tr></table>
</td></tr></table>"""


def test_early_month_binding_and_provenance():
    rows = feed.candidates("eduearly", EARLY)
    assert [r["year"] for r in rows] == [1998, 1997, 1996]
    assert rows[1]["title"] == "Old review"
    assert rows[0] == dict(url=URL, index=edu.INDEXES["eduearly"], index_sha256=hashlib.sha256(EARLY).hexdigest(),
                           href="/awards/past/r0598-01.shtml", rank=1, title="Example", year=1998, position=[3, 4])
    with pytest.raises(ValueError, match="wrong Education World"):
        feed.candidates("edu01", EARLY)
    assert not feed.candidates("eduearly", EARLY.split(b"<b>May")[0]+b'<li><a href="'+URL.encode()+b'">One</a></li>')


@pytest.mark.parametrize("year,key", [(2000, "edu00"), (2001, "edu01")])
def test_new_year_mix_filters_unrelated_awards_and_bad_paths(year, key):
    code = f"r01{year%100:02}"
    path = f"/awards/past/{year}/{code}-01.shtml"
    other = path.replace(code, f"r02{year%100:02}")
    items = [path, other, path+"#a", path+"?a", "//example.org"+path, "/best_of/1999/reviews/rev_1999_10.shtml",
             path.replace(str(year), "2002"), path.replace("awards/", "awards/./"), path+" ", path+"\\bad"]
    page = f"<title>January, {year} | Education World</title>" + "".join(
        f'<li><a href="{url}">Review</a></li>' for url in items)
    page += f'<li><a href="{path}" href="{other}">Ambiguous</a></li>'
    row, = feed.candidates(key, page.encode())
    assert row["year"] == year and row["href"] == path
    assert edu.issue(row["url"]) == code and feed._family(key) == "education"
    assert source_tree.classify(dict(contract="directory-education-v1", format="html", source_url=row["url"],
                                     provider="named", origin_family="education")).series == "education-world"


def test_redirect_boundary_is_month_specific():
    old = URL.replace("r0598", "r0599")
    for url in (URL, old, URL.replace("r0598", "2001/r0101")):
        assert edu.same_issue(url, url.replace("-01.", "-03."))
        assert not edu.same_issue(url, url+"?query")
        assert not edu.same_issue(url, None)
        assert not edu.same_issue(url, url.replace("www.", "alternate."))
    assert not edu.same_issue(old, URL)
    assert not edu.same_issue(URL, URL.replace("r0598", "r0498"))
    assert not edu.same_issue("unknown", "unknown")


def test_review_header_and_printed_target():
    row, = edu.entries(URL, REVIEW)
    assert row["year"] == 1998 and row["witness"]["edition"] == "1998-05"
    assert row["selector"] == dict(position=[6, 0], hostname="school.example.org",
                                   reference="https://school.example.org/", locator="document")
    assert row["witness"]["input_sha256"] == hashlib.sha256(REVIEW).hexdigest()
    assert not edu.entries(URL.replace("r0598", "r0599"), REVIEW)


@pytest.mark.parametrize("a,b", [
    (b"May, 1998", b"May, 2000"),
    (b"</span><p>", b"</span>Updated JUNE, 2007<p>"),
    (b"Example |", b"Unrelated |"),
    (b"By Date", b"Next"),
    (b"S I T E", b"OTHER"),
    (b">https://school", b">http://school"),
    (b"<br>\n<a href", b"<br>See also\n<a href"),
    (b"GRADE LEVEL", b"SUGGESTED"),
    (b"school.example.org/", b"visitor@school.example.org/"),
    (b"<a href=\"https://school", b"<a hidden href=\"https://school"),
])
def test_unmatched_or_edited_review_never_assigns_year(a, b):
    assert a in REVIEW
    assert not edu.entries(URL, REVIEW.replace(a, b))


def test_review_router_requires_one_exact_native_observation():
    from creeperman.d140 import historical_review, material_routes

    for root in [edu.LEGACY, *edu.INDEXES.values()]:
        assert material_routes.identify(dict(url=root)) == ("metadata_only", (edu.RECIPE,))
    assert material_routes.identify(dict(url=URL)) == ("review_required", (edu.RECIPE,))
    task = dict(origin_family="education", source_url=URL, source_id="school", format="html",
                contract="directory-education-v1", input=dict(sha256=hashlib.sha256(REVIEW).hexdigest(), bytes=len(REVIEW)))
    expected, = edu.entries(URL, REVIEW)
    row = dict(kind="html_reference", source_original_url=URL, source_id="school", origin_family="education",
               observed_year=None, year_evidence_for_target=False, original_url=expected["selector"]["reference"],
               position=[6, 0], locator="document", hostname="school.example.org")
    obs = dict(record_type="observation", record=row)
    assert historical_review.proposals(task, REVIEW, [obs]) == [expected]
    assert not historical_review.proposals(task, REVIEW, [obs, obs])
    assert not historical_review.proposals(task, REVIEW, [dict(obs, record=dict(row, position=[5, 0]))])
    assert not historical_review.proposals(task, REVIEW, [dict(obs, record=dict(row, observed_year=1998))])
