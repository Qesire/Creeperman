"""Oxford CTI review candidates must join the actual undated parser rows."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import oxford_directory as cti

URL = "https://users.ox.ac.uk/~ctitext2/news/may.htm"
ADDRESS = "http://www.archives.example.org/scholars/"
INTRO = """<html><head><title>CTI Textual Studies - Web Sites of The Month - May 1999</title></head>
<body><table><tr><td>Web Sites of the Month May 1999</td></tr></table>
<table><tr><td><img src="../at.gif" alt="site of the month">
<b><font size="+1">Éditions</font></b> A resource for historians. (SS)<br>
"""
END = """</td></tr>
<tr><td><a href="http://nav.example.org/">http://nav.example.org/</a></td></tr>
</table>
<p>This page last modified: 31 August 1999<br>
The URL of this page is http://info.ox.ac.uk/ctitext/news/may</p></body></html>"""


def link(url):
    return f'<a href="{url}">{url}</a>'


BODY = INTRO + link(ADDRESS) + END


def test_issue_takes_priority_over_maintenance_date_and_excludes_navigation():
    raw = BODY.encode()
    result, = cti.entries(URL, raw)
    digest = hashlib.sha256(raw).hexdigest()
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="oxford-test",
                origin_family="oxford", format="html", input=dict(bytes=len(raw), sha256=digest))
    _, data = source_execution.parse_bytes(task, raw)
    rows = [r["record"] for r in map(json.loads, data.splitlines())
            if r["record_type"] == "observation" and r["record"]["kind"] == "html_reference"]
    assert all(not r["year_evidence_for_target"] and r["observed_year"] is None for r in rows)
    assert [source_review.directory_entry_selector(row) for row in rows].count(result["selector"]) == 1
    assert result["selector"] == dict(locator="document", position=[5, 0],
                                      hostname="www.archives.example.org", reference=ADDRESS)
    assert result["year"] == 1999
    witness = result["witness"]
    assert witness["recipe"] == "oxford-cti-v1" and witness["input_sha256"] == digest
    assert witness["edition"] == "1999-05" and witness["listing"] == "Éditions"
    assert witness["source_url"] == URL and witness["original_url"] == witness["displayed_url"] == ADDRESS
    assert "May 1999" in witness["date_basis"] and "2:" in witness["date_basis"]


def test_latin1_keeps_input_identity():
    body = BODY.encode("latin1")
    row, = cti.entries(URL, body)
    assert row["witness"]["listing"] == "Éditions"
    assert row["witness"]["input_sha256"] == hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize("url", [URL+"?v=1", URL+"#part", URL.replace("may.htm", "june.html"),
                                 URL.replace("users.ox.ac.uk", "other.example.org"), URL.replace("https:", "http:")])
def test_scope(url):
    assert not cti.entries(url, BODY.encode())


@pytest.mark.parametrize(("before", "after"), [
    ("May 1999</title>", "June 1999</title>"), ("May 1999</td>", "May 2000</td>"),
    ("31 August 1999", "31 August 2001"), ("31 August 1999", "31 April 1999"),
    ("31 August 1999", "30 April 1999"), ("news/may", "news/june"),
    ("(SS)", ""), ("(SS)", "(SS) updated address:"), ("historians", "historians, new URL"),
    ("Éditions", "other.example.org"), ("../at.gif", "../logo.gif"),
    (link(ADDRESS), link(ADDRESS)*2), ('<a href=', '<a hidden href='),
    ('<a href=', '<a href="http://other.example.org" href='),
    ('>'+ADDRESS, '>http://www.archives.example.org/other/'),
    ('>'+ADDRESS, '>http://archives.example.org/scholars/'),
    (ADDRESS, "http://account@www.archives.example.org/"),
    (ADDRESS, "ftp://www.archives.example.org/"),
])
def test_conflicts_and_ambiguous_links(before, after):
    assert not cti.entries(URL, BODY.replace(before, after).encode())


def test_multiple_links_require_explicit_mirror_labels():
    labels = ("European Site:", "US mirror site:", "Australian (primary) site:")
    links = "".join(label + link(f"http://region{i}.example.org/") for i, label in enumerate(labels))
    body = INTRO + links + END
    results = cti.entries(URL, body.encode())
    assert [r["witness"]["address_label"] for r in results] == list(labels)
    assert not cti.entries(URL, body.replace("US mirror site:", "See also:").encode())


def test_december_special_only_signed_final_link():
    url = URL.replace("may.htm", "dec.html")
    intro = (INTRO.replace("May", "December").replace("December 1999</td>",
             "December 1999 - The Millennium and Apocalyptic Visions</td>")
             .replace('<b><font size="+1">Éditions</font></b>',
                      '<b>Course</b> <a href="http://inline.example.org/">Reading</a>'))
    end = END.replace("31 August", "21 December").replace("/news/may", "/news/dec.html")
    body = intro + "<b>" + link(ADDRESS) + "</b>" + end
    result, = cti.entries(url, body.encode())
    assert result["selector"]["reference"] == ADDRESS and result["witness"]["edition"] == "1999-12"
    for old, new in [("Visions", "Studies"), ("(SS)", ""), ("<b><a", "<a"),
                     ("21 December", "15 November"), ("December 1999 -", "May 1999 -")]:
        assert not cti.entries(url, body.replace(old, new).encode())
