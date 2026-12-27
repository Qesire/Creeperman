"""D-Lib Pointers evidence remains scoped to the issue and editorial table."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import dlib_directory as dlib

URL = dlib.ROOT + "january98/01clips.html"
ADDRESS = "http://Research.Example.org/guide?a=1&amp;b=2"
HEADER = """<title>D-Lib (January 1998) -- Clips and Pointers</title>
<h3>D-Lib Magazine<br> January 1998</h3>
<p>Other resources <a href="http://other.example.org/">http://other.example.org/</a></p>
<h3><a name="pointers"><font>Pointers in This Column</font></h3></a>
<p>
"""
ROW = f"""<tr><td>Annual Conference, December 1997</td>
<td><font><a href="{ADDRESS}">{ADDRESS}</a></font></td></tr>"""
BODY = HEADER + "<table>" + ROW + "</table>"


def test_joins_only_dated_directory_rows():
    body = (BODY + "<table>" + ROW + "</table>").encode()
    result, = dlib.entries(URL, body)
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="dlib-test",
                origin_family="dlib98", format="html",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    _, data = source_execution.parse_bytes(task, body)
    records = [r["record"] for r in map(json.loads, data.splitlines()) if r["record_type"] == "observation"]
    assert all(not r["year_evidence_for_target"] and r["observed_year"] is None for r in records)
    selectors = [source_review.directory_entry_selector(r) for r in records if r["kind"] == "html_reference"]
    assert len(selectors) == 3 and selectors[1] == result["selector"]
    assert result["selector"]["hostname"] == "research.example.org"
    assert result["year"] == 1998
    witness = result["witness"]
    assert witness["recipe"] == dlib.RECIPE and witness["edition"] == "1998-01"
    assert witness["listing"] == "Annual Conference, December 1997"
    assert witness["displayed_url"] == ADDRESS.replace("&amp;", "&") == witness["original_url"]
    assert witness["url_match"] == "exact" and witness["source_url"] == URL
    assert witness["input_sha256"] == task["input"]["sha256"] and "January 1998" in witness["date_basis"]
    assert "2:0" in witness["date_basis"] and "pointers 4:0" in witness["entry_location"]


def test_latin1_newer_heading_and_bare_root_slash():
    header = HEADER.replace("January 1998", "March 2000").replace(
        '<a name="pointers"><font>Pointers in This Column</font></h3></a>',
        '<font><a NAME="pointers">Pointers in this Column</a></font></h3>')
    row = ROW.replace("Annual Conference", "Éditions").replace(ADDRESS, "http://catalog.example.org/", 1)
    row = row.replace(ADDRESS, "http://catalog.example.org")
    body = (header + "<!--<table>" + ROW + "</table>--><table>" + row + "</table>").encode("latin1")
    result, = dlib.entries(dlib.ROOT + "march00/03clips.html", body)
    witness = result["witness"]
    assert witness["edition"] == "2000-03" and witness["listing"].startswith("Éditions")
    assert witness["url_match"] == "empty_root_slash"
    assert witness["input_sha256"] == hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize("url", [
    URL.replace("www.", ""), URL.replace("https:", "http:"), URL.replace("www.dlib.org", "other.example.org"),
    URL+"?download", URL+"#pointers", URL.replace("98", "99"), URL.replace("01clips", "02clips"),
    URL.replace("january", "jan"), URL.replace("01clips", "01contents"), URL.replace("98", "00"),
])
def test_other_scope(url):
    assert not dlib.entries(url, BODY.encode())


@pytest.mark.parametrize("before,after", [
    ("January 1998)", "January 1997)"), ("January 1998</h3>", "January 1999</h3>"),
    ('name="pointers"', 'name="other"'), ("Pointers in This Column", "Header"),
    ("<table>", "<h3>Following Section</h3><table>"), ("<table>", "Other links<table>"),
    ("<tr>", "<tr><td>Extra</td>"), ("<tr>", "<tr><td><a href='http://example.org/'>A</a></td>"),
    ("Annual Conference, December 1997", ""), ("Annual Conference, December 1997", "404 Not Found"),
    ('<td><font>', '<td hidden><font>'), ('<td><font>', '<td>another link <font>'),
    ('<td><font>', '<td><a href="http://extra.example.org/">extra</a><font>'),
    ("<table>", "<nav><table>"), ('href="'+ADDRESS+'"', 'href="http://other.example.org/"'),
    ('href="'+ADDRESS+'"', 'href="http://other.example.org/" href="'+ADDRESS+'"'),
    (ADDRESS, "http://name@example.org/"), (ADDRESS, "ftp://example.org/"), (ADDRESS, "http://127.0.0.1/"),
])
def test_wrong_edition_or_ambiguous_table(before, after):
    assert not dlib.entries(URL, BODY.replace(before, after).encode())


def test_combined_july_august_editions_have_one_issue():
    url = dlib.ROOT + "july00/07clips.html"
    raw = BODY.replace("January 1998", "July/August 2000").encode()
    result, = dlib.entries(url, raw)
    assert result["witness"]["period"] == "July/August 2000"
    assert not dlib.entries(dlib.ROOT+"august00/08clips.html", raw)
    assert not dlib.entries(url, raw.replace(b"July/August 2000", b"July 2000"))


def test_bad_font_closure_does_not_swallow_remaining_rows():
    first = ROW.replace("</a>", "</font></a>")
    body = "<font>" + BODY.replace(ROW, first + ROW) + "</font>"
    entries = dlib.entries(URL, body.encode())
    assert len(entries) == 2 and entries[0]["selector"]["position"] != entries[1]["selector"]["position"]


def test_two_printed_sites_are_independent_only_with_clear_boundaries():
    second = '<a href="http://conf.example.org/">http://conf.example.org/</a>'
    body = BODY.replace("</a></font></td>", "</a><br>" + second + "</font></td>")
    assert [r["selector"]["hostname"] for r in dlib.entries(URL, body.encode())] == [
        "research.example.org", "conf.example.org"]
    assert not dlib.entries(URL, body.replace("</a><br>", "</a>").encode())
    assert not dlib.entries(URL, body.replace("conf.example.org", "other.example.org", 1).encode())
