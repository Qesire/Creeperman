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

    for root in [edu.LEGACY, *edu.INDEXES.values(), *edu.CATALOGS.values(), *edu.PAGES.values()]:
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


CALENDAR = """<title>By Date | Education World</title>
<a name="1998" id="1998"></a><span class="sidebar">1998</span>
<a href="/awards/past/months/arc_r0698.shtml"><b>June</b></a>"""


def test_calendar_requires_observed_month_in_own_year():
    assert len(edu.PAGES) == 40
    assert not set(edu.PAGES.values()).intersection([edu.LEGACY, *edu.INDEXES.values()])
    assert edu.children("edumonths", CALENDAR) == {"edu0698"}
    next_pages = set()
    assert feed.candidates("edumonths", CALENDAR.encode(), next_pages=next_pages) == []
    assert next_pages == {"edu0698"} and "edu0698" in feed.PAGES
    assert feed._family("edu0698") == feed._family("edumonths") == "education"
    assert edu.children("edumonths", CALENDAR + """
        <a href="/awards/past/months/arc_r0698.shtml">June</a>
        <a href="/awards/past/months/arc_r0699.shtml">June</a>
        <a name="2001" id="2001"></a><span class="sidebar">2001</span>
        <a href="/awards/past/months/arc_r1201.shtml">December</a>""") == {"edu0698", "edu1201"}
    with pytest.raises(ValueError, match="calendar"):
        edu.children("edumonths", CALENDAR.replace("By Date", "Articles"))
    for old, new in [('name="1998"', 'name="1999"'), ('id="1998"', 'id="1999"'),
                     ('>1998<', '>1999<'), ('June', 'May'), ('0698', '0600'), ('0698', '0697'),
                     ('<a href=', '<a href="wrong" href='), ('"/awards/', '"//else.invalid/awards/'),
                     ('<span class', '<span hidden class'), ('<a href=', '<a hidden href='),
                     ('.shtml', '.shtml?foo'), ('.shtml', '.shtml#fragment')]:
        assert not edu.children("edumonths", CALENDAR.replace(old, new))


def magazine(title, masthead, content):
    return (f"<title>{title} | Education World</title>"
            f"<center>{' '.join(masthead.upper())}</center>{content}").encode()


@pytest.mark.parametrize("key,month,year,path", [
    ("edu0698", "June", 1998, "/awards/past/r0698-06.shtml"),
    ("edu0799", "July", 1999, "/awards/past/r0799-02.shtml"),
    ("edu1200", "December", 2000, "/awards/past/2000/r1200-13.shtml"),
    ("edu0401", "April", 2001, "/awards/past/2001/r0401-01.shtml"),
    ("edu1001", "October", 2001, "/awards/2001/r1001-30.shtml"),
])
def test_monthly_review_masthead_paths_and_deduplication(key, month, year, path):
    item = f'<li><a href="{path}">Review</a></li>'
    related = ['//example.org'+path, path+'?x', path+'#fragment', path.replace('awards/', 'awards/../'),
               '/awards/past/r0796-03.shtml', '/awards/past/2000/r0401-01.shtml', '/best_of/1999/x.shtml']
    raw = magazine(f"{month}, {year}", f"{month} {year}",
                   item + item + "".join(f'<li><a href="{href}">Other</a></li>' for href in related))
    row, = feed.candidates(key, raw)
    assert row["year"] == year and row["href"] == path and row["title"] == "Review"
    assert row["index"] == edu.PAGES[key] and row["index_sha256"] == hashlib.sha256(raw).hexdigest()
    assert edu.issue(row["url"]) == "r"+key[3:]
    assert not edu.same_issue(row["url"], row["url"].replace("www.", "other."))
    assert not edu.same_issue(row["url"], URL)
    with pytest.raises(ValueError, match="monthly"):
        edu.candidates(key, magazine(f"{month}, {year}", "July 1997", item))


def test_december_1999_mistitled_as_november_needs_actual_december_anchors():
    links = ('<li><a href="/awards/past/r1299-01.shtml">December</a></li>'
             '<li><a href="/awards/past/r1199-16.shtml">November</a></li>')
    row, = edu.candidates("edu1299", magazine("November 1999", "December 1999", links))
    assert row["title"] == "December" and row["year"] == 1999
    for title, heading in [("November 1999", "November 1999"), ("December 1998", "December 1999")]:
        with pytest.raises(ValueError, match="monthly"):
            edu.candidates("edu1299", magazine(title, heading, links))


@pytest.mark.parametrize("key,month,day", [("edu1101", "November", 9), ("edu1201", "December", 11)])
def test_daily_layout_requires_own_printed_day_and_article(key, month, day):
    code, m = key[3:], key[3:5]
    href = f"/awards/2001/r{code}-{day:02}.shtml"
    item = (f'<p><img><a href="{href}"><b>Review</b></a> See <a href="https://other.example.org">more</a>'
            f'<i><b>{m}/{day}/2001</b></i></p>')
    other = item.replace("Review", "Mislinked").replace(f"/{day}/", "/1/")
    raw = magazine(month+" 2001", month+" 2001", other + item)
    row, = edu.candidates(key, raw)
    assert row["title"] == "Review" and row["year"] == 2001 and row["href"] == href
    assert not edu.same_issue(row["url"], row["url"].replace(f"-{day:02}.", "-01."))
    for bad in [other, item.replace("/awards/", "/awards/past/"), item.replace("2001</b>", "2000</b>"),
                item.replace(f"-{day:02}.", "-00."), item.replace("<i>", ""), item.replace("</p>", "")]:
        assert not edu.candidates(key, magazine(month+" 2001", month+" 2001", bad))


def test_both_publication_days_are_required_to_match_the_issue_and_calendar():
    url = URL.replace("r0598", "2000/r0200")
    day = b"February 16, 2000"
    raw = REVIEW.replace(b"May, 1998", day)
    row, = edu.entries(url, raw)
    assert row["witness"]["edition"] == "2000-02"
    assert row["witness"]["date_basis"].endswith(day.decode())
    assert edu.entries(url, raw.replace(day, b"February 29, 2000"))
    for bad in [raw.replace(day, b"February 01, 2000", 1), raw.replace(day, b"February, 2000", 1),
                raw.replace(day, b"February 30, 2000"), raw.replace(day, b"March 16, 2000"),
                raw.replace(day, b"February 16, 2000 Updated June, 2007"), raw.replace(day, b"", 1)]:
        assert not edu.entries(url, bad)


def test_early_rating_table_anchors_a_review_without_grade_level():
    url = URL.replace("r0598", "r0496")
    raw = REVIEW.replace(b"May, 1998", b"APRIL, 1996").replace(b"<span>GRADE LEVEL: K-12</span>", b"")
    raw = raw.replace(b"<td>CONTENT:", b"<td><img alt='A+'></td><td><b>CONTENT:</b> Text")
    row, = edu.entries(url, raw)
    assert row["year"] == 1996 and row["selector"]["hostname"] == "school.example.org"
    assert not edu.entries(URL, raw.replace(b"APRIL, 1996", b"May, 1998"))
    for old, new in [(b"CONTENT:", b"COMMENTS:"), (b"<img alt='A+'>", b""), (b"</p>", b"Updated 2007</p>"),
                     (b"<td><img", b"<td>Link changed<img"), (b"CONTENT:", b"")]:
        assert not edu.entries(url, raw.replace(old, new))


def test_printed_address_inside_2001_typography_still_binds_to_the_exact_href():
    url = URL.replace("r0598", "2001/r0401")
    raw = REVIEW.replace(b"May, 1998", b"April 2001")
    raw = raw.replace(b"<br>\n<a href", b'<br><span size="-1"><i>\n<a href')
    raw = raw.replace(b"/</a><br>", b"/</a></i></span><br>")
    row, = edu.entries(url, raw)
    assert row["selector"]["position"] == [6, 0]
    for old, new in [(b"<i>", b"<i>Related "), (b"<i>", b"<p>"), (b"</i>", b"Updated</i>"),
                     (b">https://", b">http://"), (b"GRADE", b"SUGGESTED")]:
        assert not edu.entries(url, raw.replace(old, new))


def test_2001_daily_review_requires_own_image_grade_and_exact_address():
    url = URL.replace("past/r0598-01", "2001/r1101-08")
    raw = REVIEW.replace(b"May, 1998", b"November 2001")
    raw = raw.replace(b"<img>", b'<img src="https://www.educationworld.com/awards/images/r1101-08.gif">')
    raw = raw.split(b"</a><br>")[0] + b"""</a><br>Reviewed for teachers.
    <br><span>GRADE LEVEL: 3-8<br></span><br><span>
    <a href="https://school.example.org/">https://school.example.org/</a></span><br>
    </p></td></tr></table>"""
    row, = edu.entries(url, raw)
    assert row["year"] == 2001 and row["selector"]["reference"] == "https://school.example.org/"
    for old, new in [(b"08.gif", b"09.gif"), (b"Reviewed", b"Updated"), (b"GRADE", b"RATING"),
                     (b">https://", b">http://"), (b"</p>", b"Updated</p>"),
                     (b'<img src=', b'<img hidden src=')]:
        assert not edu.entries(url, raw.replace(old, new))
