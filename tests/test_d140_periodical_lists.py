"""Invented controls and optional replay of a locally preserved magazine."""
import hashlib
import json
import os
import sqlite3
import zlib
from contextlib import closing
from pathlib import Path

import pytest

from creeperman.d140 import ocr, periodical_lists as pl

FILE = "Issue_djvu.txt"
EDITION = dict(id="powerplaymagazine-test", year=1998, date="1998-01-01")
URL = "https://archive.org/download/" + EDITION["id"] + "/" + FILE
SITE = "http://www.acme.com/"
FIELD = "So werten wir die Websites:\n\nAcme\n\nTest.\n\n" + SITE + "\nBesonderes: News\nInhalt: A Aufbau: B Aktualitat: C\n"


def fixture(text=FIELD, date="1998", heading="Power Play Magazine (01 1998)"):
    body = ("Ä\n" + text).encode()
    md = json.dumps(dict(metadata=dict(identifier=EDITION["id"], collection=["powerplaymagazine"],
                                       title=heading, date=date),
                         files=[dict(name=FILE, size=len(body),
                                     sha1=hashlib.sha1(body, usedforsecurity=False).hexdigest())])).encode()
    pos = body.find(SITE.encode(), body.find(b"So werten wir die Websites:"))
    row = dict(hostname="www.acme.com", byte_offset=pos, source_url=URL, source_file=FILE, edition=EDITION["id"],
               sha256=hashlib.sha256(body).hexdigest(), date_sha256=hashlib.sha256(md).hexdigest(),
               year=1998, field_date=date, literal_url=SITE, locator=f"{FILE}:byte:{pos}")
    fields = list(pl._fields(body))
    if fields:
        field, = fields
        row.update({k: field[k] for k in ("column", "heading", "listing", "rating", "end", "field_sha256")})
        start = field["heading"] if field["heading"] is not None else pos
        row.update(entry_relation="reviewed_website", entry_context=body[start:].decode(),
                   entry_context_locator=f"{FILE}:byte:{start}-{len(body)}")
    return md, body, ocr.record(row)


class Baseline:
    def __init__(self, hit):
        self.hit = hit

    def contains(self, year, hostname):
        assert (year, hostname) == (1998, "www.acme.com")
        return self.hit


def test_exact_retained_position_and_binding():
    md, raw, r = fixture()
    result = pl.inspect(EDITION, md, raw, FILE, records=[r])
    [entry] = result["entries"]
    w = entry["witness"]
    assert entry["year"] == 1998 and w["listing"] == "Acme"
    assert w["entry_relation"] == "reviewed_website"
    assert w["entry_context"] == raw[w["heading"]:].decode()
    assert w["entry_context_locator"] == f"{FILE}:byte:{w['heading']}-{len(raw)}"
    assert entry["selector"]["position"] == ["byte", raw.index(SITE.encode())]
    assert hashlib.sha256(raw[w["byte_offset"]:w["end"]]).hexdigest() == w["field_sha256"]
    task = dict(source_url=URL, input=dict(sha256=w["input_sha256"]))
    rule = pl.spec(task, entry)
    assert rule["edition_year"] == 1998 and "issue_years" not in rule
    assert rule["entry_relation"] == "reviewed_website"
    assert rule["year_semantics"] == "Publication year of the rated website entry, with no carry-forward."
    with pytest.raises(ValueError):
        pl.spec(dict(task, source_url=URL + "-other"), entry)
    assert not pl.inspect(EDITION, md, raw, FILE, records=[r, r])["entries"]
    assert not pl.inspect(EDITION, md, raw, FILE, records=[])["entries"]
    assert not pl.inspect(EDITION, md, raw, FILE, records=[r], index=Baseline(True))["entries"]
    assert not pl.inspect(EDITION, md, raw, FILE, records=[r], prior={(1998, "www.acme.com")})["entries"]
    with pytest.raises(ValueError):
        pl.inspect(EDITION, md, raw + b"x", FILE, records=[r])
    assert pl.target(r, Baseline(False))["needs"] == "retained_metadata_and_ocr"
    assert not pl.target(r, Baseline(True))
    assert not pl.target(r, Baseline(False), prior={(1998, "www.acme.com")})
    r["ocr"].update(edition="annual", publication="Internet Yellow Pages")
    assert pl.target(r, Baseline(False))["needs"] == "review_new_layout"
    r["ocr"].update(publication="Reader letters")
    assert not pl.target(r, Baseline(False))


@pytest.mark.parametrize("key,value", [
    ("entry_relation", "periodical_reference"),
    ("entry_context", "Anzeige\n" + SITE),
    ("entry_context_locator", FILE + ":byte:0-1"),
    ("field_sha256", "0" * 64),
    ("listing", "Other"),
])
def test_reviewed_occurrence_must_match_the_original_context(key, value):
    md, raw, record = fixture()
    record["ocr"][key] = value
    result = pl.inspect(EDITION, md, raw, FILE, records=[record])
    assert not result["entries"]
    assert "need_exact_reviewed_occurrence" in result["gaps"][0]["missing"]


def test_missing_original_prioritization_groups_copies_but_does_not_admit_them():
    _, _, record = fixture()
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("CREATE TABLE issues(id,meta,n);CREATE TABLE observations(id,seq,data);")
        for name, title in (("m", "Internet Guide"), ("e", "ERIC ED123: Internet Guide."),
                            ("a", "Weekly news")):
            row = dict(record["ocr"], edition=name, publication=title)
            db.execute("INSERT INTO issues VALUES(?,?,?)", (name, json.dumps(row), 1))
            db.execute("INSERT INTO observations VALUES(?,?,?)", (name, 1, zlib.compress(json.dumps(row).encode())))
        db.execute("PRAGMA query_only=on")
        plan = pl.retained_targets(db, Baseline(False))
        [issue] = plan["issues"]
        assert issue["item"] == "e" and issue["alternative_ids"] == ["m"]
        assert issue["gaps"][0]["recipe"] is None
        assert not pl.retained_targets(db, Baseline(True))["issues"]


def test_advertising_before_a_review_does_not_hide_the_rated_entry():
    md, raw, row = fixture(text="Anzeige\n" + SITE + "\n\n" + FIELD)
    assert raw.count(SITE.encode()) == 2
    result = pl.inspect(EDITION, md, raw, FILE, records=[row])
    [entry] = result["entries"]
    assert entry["selector"]["position"] == ["byte", raw.rindex(SITE.encode())]
    assert entry["witness"]["entry_relation"] == "reviewed_website"
    assert "Anzeige" not in entry["witness"]["entry_context"]


@pytest.mark.parametrize("content", [
    FIELD.replace("Acme", "Adme"), FIELD.replace("So werten wir die Websites:", "Correspondence"),
    FIELD.replace("Test.", "Anzeige"), FIELD.replace("Besonderes:", "E-Mail:"),
    FIELD.replace("Aufbau", "Editorial"), FIELD.replace(SITE, "References: " + SITE),
    FIELD + "\nSpezial 1/99\n", "By Acme\n" + SITE,
])
def test_advertising_references_unknown_spelling_and_conflicting_dates(content):
    md, raw, r = fixture(content)
    assert not pl.inspect(EDITION, md, raw, FILE, records=[r])["entries"]


@pytest.mark.parametrize("stamp", ["1998-13", "1997/1998", "1999", ""])
def test_no_year_from_conflicting_or_invalid_issue_stamp(stamp):
    md, raw, r = fixture(date=stamp)
    result = pl.inspect(EDITION, md, raw, FILE, records=[r])
    assert not result["entries"] and not result["year"] and result["gaps"]


def test_cross_year_occurrence_retains_both_years_and_a_missing_single_year():
    md, raw, row = fixture(text="Power Play 1998/1999\n" + FIELD,
                           heading="Power Play Magazine 1998/1999")
    result = pl.inspect(EDITION, md, raw, FILE, records=[row])
    [entry] = result["entries"]
    assert result["year"] == 1998 and result["issue_years"] == [1998, 1999]
    assert entry["year"] == 1998 and entry["issue_years"] == [1998, 1999]
    start = raw.index(b"1998/1999")
    assert entry["witness"]["issue_year_locator"] == f"{FILE}:byte:{start}-{start + 9}"
    rule = pl.spec(dict(source_url=URL, input=dict(sha256=hashlib.sha256(raw).hexdigest())), entry)
    assert rule["edition_year"] == 1998 and rule["issue_years"] == [1998, 1999]

    class FirstYearKnown:
        def contains(self, year, hostname):
            assert hostname == "www.acme.com" and year in (1998, 1999)
            return year == 1998

    assert len(pl.inspect(EDITION, md, raw, FILE, records=[row], index=FirstYearKnown())["entries"]) == 1
    complete = pl.inspect(EDITION, md, raw, FILE, records=[row],
                          prior={(1998, "www.acme.com"), (1999, "www.acme.com")})
    assert complete["known"] == 1 and not complete["entries"]


@pytest.mark.parametrize("text,heading", [
    (FIELD, "Power Play Magazine 1998/1999"),
    ("Power Play 1998/2000\n" + FIELD, "Power Play Magazine 1998/2000"),
    ("Power Play 1997/1998\n" + FIELD, "Power Play Magazine 1998/1999"),
])
def test_cross_year_requires_the_same_adjacent_pair_in_title_and_original(text, heading):
    md, raw, row = fixture(text=text, heading=heading)
    result = pl.inspect(EDITION, md, raw, FILE, records=[row])
    assert result["year"] is None and not result["entries"]
    assert result["date_basis"] == "conflicting_issue_year"


@pytest.mark.skipif(not os.getenv("D140_RETAINED_PERIODICALS"), reason="requires local preserved OCR")
def test_retained_mixed_year_power_play():
    base = Path(os.environ["D140_RETAINED_PERIODICALS"])
    item = "powerplaymagazine-1996-13"
    raw = (base / (item + ".ocr")).read_bytes()
    md = (base / (item + ".meta")).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "6a3272ca40a4e7ef3b55792f3c3fe8844ceb3b57321867e9f2347a13f304b812"
    assert hashlib.sha256(md).hexdigest() == "954358d1d16960cc0abf37d6f43d8ea7e8985a96458c127f2e8ba071f3369c46"
    r = pl.inspect(dict(id=item, year=1996), md, raw, "PowerPlay_13_1996_djvu.txt")
    assert r["date_basis"] == "conflicting_issue_year" and not r["entries"]
    fields = {f["hostname"]: f for f in r["gaps"]}
    assert fields["www.blizzard.com"]["listing"] == "Blizzard"
    assert fields["www.team17.com"]["listing"] == "Team 1 7"
    assert "check_unknown_tld" in fields["www.bitmap-brothers.co.ult"]["missing"]
    assert "check_heading_and_original_scan" in fields["www.activtsion.com"]["missing"]
    assert "www.elsa.de" not in fields
