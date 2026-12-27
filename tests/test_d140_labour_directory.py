"""A mixed-year awards archive and its original parser positions."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import labour_directory as lab

HEADER = """<title>LabourStart: Labour Web Site of the Week - Previous Weeks</title>
<div class="text"><i>This is the list of 1996-1997 winners only. For 1998 see elsewhere.</i>
"""
MAIN = """<h5>18 December 1997</h5>
<h3>Solidarité<br> (France)</h3>
<a href="http://union.example.org/">http://union.example.org/</a><p>
Notes on <a href="http://unrelated.example.org/">other groups</a>.
"""
EARLY = """<h4>5 December 1996<br>
<a href="http://early.example.org/">Party<br>
(USA)</a><br>
http://early.example.org/</h4><p>
"""


def body(contents, header=HEADER):
    return (header+contents+"</div>").encode("latin1")


def test_dates_from_each_award_and_native_selectors():
    original = body(MAIN+EARLY)
    rows = lab.entries(lab.URL, original)
    assert [e["year"] for e in rows] == [1997, 1996]
    assert [e["witness"]["edition"] for e in rows] == ["1997-12-18", "1996-12-05"]
    assert [e["selector"]["hostname"] for e in rows] == ["union.example.org", "early.example.org"]
    digest = hashlib.sha256(original).hexdigest()
    assert all(e["witness"]["input_sha256"] == digest for e in rows)
    task = dict(schema=source_execution.SCHEMA, source_url=lab.URL, source_id="labour-test",
                origin_family="labour", format="html", input=dict(bytes=len(original), sha256=digest))
    _, raw = source_execution.parse_bytes(task, original)
    obs = [row["record"] for row in map(json.loads, raw.splitlines()) if row["record_type"] == "observation"]
    native = [source_review.directory_entry_selector(o) for o in obs if o["kind"] == "html_reference"]
    assert all(native.count(row["selector"]) == 1 for row in rows)
    assert all(o["observed_year"] is None and not o["year_evidence_for_target"] for o in obs)


@pytest.mark.parametrize("bad", [
    MAIN + MAIN, MAIN.replace("1997", "1998"), MAIN.replace("18 December", "19 December"),
    MAIN.replace("18 December", "31 February"), MAIN.replace("union.", "wrong.", 1),
    MAIN.replace("</h3>", "</h3>Updated link "), MAIN.replace("<a ", "<a hidden "),
    MAIN.replace("http://union", "http://user@union"), MAIN.replace("<h5>", "<h5 hidden>"),
    MAIN.replace("http://union", "relative"), MAIN.replace("<a ", '<a href="https://wrong.example/" '),
    MAIN.replace("http://union", "http://bad host"), EARLY.replace("1996", "1997"),
    EARLY.replace("early.", "other.", 1), EARLY.replace("Party", "Party</a><a>"),
    EARLY.replace("<br>", "<br>New address ", 1),
])
def test_no_other_websites_inherit_the_date(bad):
    assert not lab.entries(lab.URL, body(bad))


def test_section_scope_and_issue():
    assert not lab.entries(lab.URL+"#archive", body(EARLY))
    assert not lab.entries(lab.URL, body(MAIN, HEADER.replace("Previous Weeks", "Other")))
    assert not lab.entries(lab.URL, body(MAIN, HEADER.replace("1996-1997", "1997-1998")))
    assert not lab.entries(lab.URL, body(HEADER+MAIN))
    assert not lab.entries(lab.URL, body("</div>"+MAIN))
    assert len(lab.entries(lab.URL, body(MAIN.replace("<a ", "<img src='icon.gif'><br><a ")))) == 1
