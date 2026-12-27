"""Synthetic DJS selections. Only the one dated, named anchor is reviewable."""
import hashlib
import json

import pytest

from creeperman import source_execution
from creeperman.d140 import djs_directory as djs, historical_review, material_routes

URL = "https://www.djsmapping.com/hotlinks01.shtml"
MENU = '<p class="header1">Click here to see all the hotlinks from Previous Years:</p>'
PICK = '<a href="http://maps.example.org/view">Café Atlas</a><br>'
WEEK = '<li><b> Hotlink </b> for 07 to 14 January, 2001<br>\n' + PICK + '</li>'


def original(rows, year=2001):
    title = f"Hotlinks for {year}"
    head = f"<title>{title}</title>" if year != 1996 else (
        f'<title>Welcome to Mapping.com</title><p class="header1">{title}</p>')
    return (head + MENU + f'<p class="header1">Hotlinks For {year} By Date</p>\n'
            + rows + MENU).encode("latin1")


def test_weekly_pick_and_complete_native_evidence():
    body = original(WEEK.replace("</li>", 'Related: <a href="http://other.example.org/">News</a></li>'))
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="djs-test",
                origin_family="djsmap", format="html", contract="directory-djsmap-v1",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    assert material_routes.identify(task) == ("review_required", (djs.RECIPE,))
    assert material_routes.ROUTES[djs.RECIPE][:2] == ("A5", "review")
    assert historical_review.identify(djs.ROOT) == ("metadata_only", (djs.RECIPE,))
    _, raw = source_execution.parse_bytes(task, body)
    records = list(map(json.loads, raw.splitlines()))
    row, = historical_review.proposals(task, body, records)
    assert row["year"] == 2001 and row["selector"]["hostname"] == "maps.example.org"
    witness = row["witness"]
    assert witness["edition"] == "2001-01-07" and witness["through"] == "2001-01-14"
    assert witness["listing"] == "Café Atlas" and witness["input_sha256"] == task["input"]["sha256"]
    assert all(r["record"]["observed_year"] is None and not r["record"]["year_evidence_for_target"]
               for r in records if r["record_type"] == "observation")
    assert not historical_review.proposals(task, body, records+records)
    assert not historical_review.proposals(task, body, [])
    with pytest.raises(ValueError, match="unbound original"):
        historical_review.proposals(task, body+b" ", records)


@pytest.mark.parametrize("year,tag,label,close", [
    (1996, "<li>", "Hot Link For 28 January to 3 February:", "</li>"),
    (1996, "<li>", "Hot Link for 18 February to 25 February:", "</li>"),
    (1997, '<span class="mainbody2">', "Hotlink for 5 January 1997 to 12 January 1997:", "</span>"),
    (1998, '<span class="mainbody2">', "Hotlink for 25 January to 1 February, 1998:<br>", "</span>"),
    (2000, "<li><b>Hotlink</b>", " for 27 February to 5 March, 2000<br>", "</li>"),
])
def test_historical_layouts(year, tag, label, close):
    url = URL.replace("01.shtml", str(year)[-2:]+".shtml")
    body = original(tag+label+PICK+close, year)
    item, = djs.entries(url, body)
    assert item["year"] == year
    assert not djs.entries(djs.ROOT, body)
    assert not djs.entries(url+"?year=2000", body)


@pytest.mark.parametrize("bad", [
    WEEK+WEEK, WEEK.replace("07", "08"), WEEK.replace("14", "24"), WEEK.replace("2001", "2000"),
    WEEK.replace("07 to 14 January", "30 December, 2001 to 6 January").replace("January, 2001", "January, 2002"),
    WEEK.replace("January", "February").replace("14", "31"),
    WEEK.replace("Hotlink", "Hotlinks"), WEEK.replace("<li>", "<li hidden>"),
    WEEK.replace("<br>", "<br>Also see "), WEEK.replace("<a ", "<a hidden "),
    WEEK.replace("<a ", '<a href="https://wrong.example.org" '), WEEK.replace("</a>", ""),
    WEEK.replace("<a ", '<a onclick="return false" '), WEEK.replace("<a ", "</li><a "),
    WEEK.replace("maps.example.org", "www.djsmapping.com"), WEEK.replace("maps.", "user@maps."),
    WEEK.replace("Café Atlas", "404 Not Found"), WEEK.replace(PICK, PICK.replace("<br>", "") + PICK),
])
def test_no_cross_year_ambiguous_hidden_or_nonlisting_entries(bad):
    assert not djs.entries(URL, original(bad))


def test_header_and_end_of_selection_list_are_mandatory():
    body = original(WEEK)
    assert not djs.entries(URL, body.replace(b"for 2001", b"for 2000"))
    assert not djs.entries(URL, body.replace(b"By Date", b"By Name"))
    assert not djs.entries(URL, body[:-len(MENU)])
    assert not djs.entries(URL, original("")+WEEK.encode("latin1"))
