"""Cornell's NA-Digest year pages describe issues, never target-site dates."""
import hashlib

import pytest

from creeperman.d140 import na_archive as na, source_tree


ROOT = "https://na-digest.coecis.cornell.edu/na-digest-html/"
CATALOG = '<title>NA Digest</title><h2>Archived issues ordered by year</h2><ul>'
LABEL = "Digest for Sunday, January 7, 2001"
PATH = "/na-digest-html/01/v01n01.html"
SUBJECT = "Open Directory Project, Numerical Analysis"


def volume(*entries, year=2001):
    name = f"NA-Digest index for {year}"
    return f"<title>{name}</title>\n<h2>{name}</h2>\n"+''.join(entries)


def item(href=PATH, label=LABEL, subject=SUBJECT):
    return (f'<a href="{href}"><h4>{label}</h4></a><p>\n'
            f'<h4>In this digest:</h4><p>\n<pre>\n{subject}\n</pre>\n')


def test_years_are_witnessed_not_synthesized_and_existing_1999_is_separate():
    years = ''.join(f'<li><p><a href="{y%100:02}/index.html">Digest from {y}</a></p></li>'
                    for y in range(1995, 2003))
    assert na.CATALOGS == {"naarchive": ROOT}
    assert na.children("naarchive", CATALOG+years+"</ul>") == {
        "na1996", "na1997", "na1998", "na2000", "na2001"}
    assert "na1999" not in na.PAGES and not na.issue(ROOT+"99/v99n01.html")
    assert na.PAGES["na2000"] == ROOT+"00/index.html"
    single = '<li><p><a href="98/index.html">Digest from 1998</a></p></li>'
    assert na.children("naarchive", CATALOG+single+"</ul>") == {"na1998"}
    for bad in (single.replace("1998", "1997"), single.replace("98/index", "97/index"),
                single.replace("98/index", "//foreign.example/98/index"),
                single.replace("<a ", "<a hidden "), single.replace(".html", ".html?q")):
        assert not na.children("naarchive", CATALOG+bad+"</ul>"+single)
    with pytest.raises(ValueError, match="wrong NA-Digest archive"):
        na.children("naarchive", CATALOG.replace("NA Digest", "News")+years+"</ul>")


def test_subject_selection_retains_exact_original_and_dates_only_the_issue():
    a = item(subject="Contents, Example Journal\n"+SUBJECT+"\nWorkshop on Web Services")
    raw = volume(a, a).encode()
    row, = na.candidates("na2001", raw)
    assert row == dict(url=ROOT+"01/v01n01.html", year=2001, years=[2001], rank=3,
                       subjects=[SUBJECT], published="2001-01-07", index=ROOT+"01/index.html",
                       index_sha256=hashlib.sha256(raw).hexdigest(), position=[3, 0], title=LABEL, href=PATH)
    assert na.issue(row["url"]) == "v01n01"
    leaf = source_tree.classify(dict(source_url=row["url"], contract="directory-naarchive-v1",
                                     origin_family="naarchive", format="html", provider="nadigest"))
    assert leaf.series == "na-digest" and leaf.role == "reference" and leaf.year is None


def test_rank_by_this_digest_only_and_do_not_join_neighbouring_subject_lines():
    low = item(subject="New Web-Site of Projects on Conservation Laws")
    high = item(PATH.replace("n01", "n02"), LABEL.replace("7,", "14,"),
                "Web Portal for PDE-related Sites\nSurvey of Freely Available Linear Algebra Software")
    first, second = na.candidates("na2001", volume(low, high).encode())
    assert [first["rank"], second["rank"]] == [3, 2]
    assert first["url"].endswith("n02.html") and len(first["subjects"]) == 2
    assert second["url"].endswith("n01.html") and len(second["subjects"]) == 1
    isolated, = na.candidates("na2001", volume(item(subject="Web\nPortal for Research"), high).encode())
    assert isolated["url"] == first["url"]
    assert not na.candidates("na2001", volume(item(), item(subject="Web Portal for PDE-related Sites")).encode())
    assert not na.candidates("na2001", volume(item(), item(label=LABEL.replace("7,", "14,"))).encode())


def test_cornell_1996_online_software_guides_and_foreign_host_boundary():
    source = "/na-digest-html/96/v96n34.html"
    line = "HotGAMS, A Java  Browser for NIST's Math Software Guide"
    actual = item(source, "Digest for Sunday, September 8, 1996", line)
    raw = volume(actual, year=1996).encode()
    row, = na.candidates("na1996", raw)
    assert row["rank"] == 3 and row["published"] == "1996-09-08"
    assert row["subjects"] == [line.replace("  ", " ")]
    for prefix in ("//www.netlib.org", "https://www.netlib.org", "/.."):
        assert not na.candidates("na1996", raw.replace(source.encode(), (prefix+source).encode()))


def test_historical_month_spelling_only_on_exactly_witnessed_issues():
    raw = volume(item("/na-digest-html/01/v01n31.html", "Digest for Friday, Auguest 24, 2001",
                      "Web Portal for PDE-related Sites")).encode()
    row, = na.candidates("na2001", raw)
    assert "Auguest" in row["title"] and row["published"] == "2001-08-24"
    for before, after in [(b"n31", b"n32"), (b"Friday", b"Monday"), (b"24,", b"17,")]:
        assert not na.candidates("na2001", raw.replace(before, after))


@pytest.mark.parametrize("subject", [
    "New Book, MATLAB Guide", "Global Optimization by Multilevel Coordinate Search", "Workshop on Web Services",
    "Software for Turbomachinery Flows", "Request for User Feedback on the NEOS Server",
    "Computer Methods in Water Resources", "Re: Academic Conferences On Web", "Contents, Web Directory",
    "Conference on Virtual Systems", "Search of Venue for a Conference", "New Software for Optimization",
])
def test_pure_research_requests_and_editorial_replies_are_not_web_resources(subject):
    assert not na.candidates("na2001", volume(item(subject=subject)).encode())


@pytest.mark.parametrize(("before", "after"), [
    ("01/v01", "00/v01"), ("01/v01", "00/v00"), ("n01", "n1"), ("n01", "n00"), ("n01", "n54"),
    (".html", ".html#tag"), (".html", ".html?extra"), ("Sunday", "Monday"),
    ("January 7, 2001", "January 7, 2000"), ("January 7", "February 30"),
    ("In this digest:", "In another digest:"), ("<pre>", "<pre hidden>"), ("</pre>", ""),
    ("</h4></a>", "</h4>"), ("<a ", '<a href="/foreign" '), ("<a ", "<a hidden "),
    ("<pre>", '<a href="other">Next issue</a><pre>'), (SUBJECT, f"<a>{SUBJECT}</a>"),
])
def test_bad_volume_date_and_ambiguous_section_fail_closed(before, after):
    assert before in item()
    assert not na.candidates("na2001", volume(item().replace(before, after)).encode())


def test_placeholder_does_not_supply_or_displace_real_subjects():
    blank = item(subject="Subject headings not available for this article.")
    assert not na.candidates("na2001", volume(blank).encode())
    row, = na.candidates("na2001", volume(item(), blank).encode())
    assert row["subjects"] == [SUBJECT]
    with pytest.raises(ValueError, match="wrong NA-Digest yearly index"):
        na.candidates("na1996", volume(item()).encode())
