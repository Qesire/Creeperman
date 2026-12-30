import hashlib

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ROBOTS, ia_metadata
from d140_periodical_support import witness
from d140_support import responses

from creeperman.d140 import edition_upgrade, evidence, native, ocr
from creeperman.d140.common import database, decode, wire
from creeperman.d140.periodical_dates import match


BODY = b"Weekly news\nhttp://example.org/short\n"


@pytest.mark.parametrize("catalog,stamp,precision", [
    ("1999-02-23", "23-Feb-1999", "day"), ("1999-02-23", "23 February 1999", "day"),
    ("1999-02-23", "Feb. 23, 1999", "day"), ("2000-02-29", "29/2/00", "day"),
    ("2000-08-15", "8/15/00", "day"), ("2000-04-04", "4/4/00", "day"),
    ("2000-04-01", "2000/04", "month"), ("2001-01-01", "2001-04-00", "month"),
    ("1996-01-01", "1996-03-00 00:00:00", "month"), ("1998-01-01", "1998/00/00", "year"),
    ("1997-02-01", "1997 02", "month"), ("1998-08-23", "19980823", "day"),
    ("1997-12-01", "December 1997", "month"),
])
def test_publication_equivalence_requires_a_matching_calendar(catalog, stamp, precision):
    edition = {"year": int(catalog[:4]), "date": catalog + "T00:00:00Z"}
    assert match(edition, stamp)[1] == precision
    assert not match({**edition, "year": 2014}, stamp)
    assert not match({**edition, "date": "2002-01-01"}, stamp)


@pytest.mark.parametrize("stamp", [
    "1998-1999", "1999-2000", "1999-02-29", "1999-02-30", "1999-13-00", "1999-02-24",
    "1999-02-23T01:00:00Z", "23-Feb-2000", "22-Feb-1999", "1999-02-00", "2/23/00",
    "2/22/99", "1999-02", "1999", "[199-]", "2014", "1999s", ["1999-02-23"], None,
])
def test_conflicts_are_not_new_date_rules(stamp):
    assert not match({"year": 1999, "date": "1999-02-23T00:00:00Z"}, stamp)


@pytest.mark.parametrize("catalog,stamp", [
    ("1999-02-23", "23-Feb-1999"), ("2000-08-15", "8/15/00"), ("2000-04-01", "2000/04"),
    ("2001-01-01", "2001-04-00"),
])
def test_short_body_proof_retains_actual_date_and_no_target_year(tmp_path, catalog, stamp):
    fleet = Documents(tmp_path)
    item = "issue-" + catalog[:4]
    hit = witness(tmp_path, item=item, year=int(catalog[:4]), date=catalog + "T00:00:00Z")
    raw = ia_metadata(item, "Weekly", BODY, date=stamp)
    fleet.submit(hit)
    result = fleet.collect(raw, BODY)
    assert result["state"] == "complete", result
    assert result["cost"]["requests"] == 3 and result["cost"]["bytes"] == len(raw) + len(BODY)
    entry, = fleet.pending()
    task, manifest = entry["task"], entry["manifest"]
    assert native.adapter(task) == "periodical-v4" and native.compatible(task)
    proof = {}
    row, = evidence.records(fleet.box.file(manifest["batch_id"]), task, manifest, fleet.limits, proof=proof)
    value = row["record"]
    assert value["publication_year"] == int(catalog[:4])
    assert value["publication_date"] == stamp and value["observed_year"] is None
    assert value["year_evidence_for_target"] is False
    assert value["ocr"]["date_sha256"] == hashlib.sha256(raw).hexdigest()
    assert value["ocr"]["publication_date_rule"] == match(task["edition"], stamp)[0]
    proof["edition"]["file"]["publication_date_rule"] = "unwitnessed"
    with pytest.raises(ValueError, match="inconsistent edition proof"):
        ocr.verify_proof(task, manifest["binding"], proof["edition"])


def _submit_v1(fleet, hit, monkeypatch):
    version = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda f: native.EDITION_V1 if f == "periodical" else version(f))
        old, = fleet.submit(hit)["created"]
    return old


@pytest.mark.parametrize("body,expected", [(BODY, "periodical_ocr_too_small"),
                                          (BODY + b" " * 2100, "document_verified")])
def test_v1_claim_and_receipt_still_use_the_original_domain(tmp_path, monkeypatch, body, expected):
    fleet = Documents(tmp_path)
    hit = witness(tmp_path)
    original = _submit_v1(fleet, hit, monkeypatch)
    assert native.versions(["periodical"]) == {"periodical": native.EDITION_V1,
                                             "periodical-v2": native.EDITION_V2,
                                             "periodical-v3": native.EDITION_V3,
                                             "periodical-v4": native.version("periodical")}
    raw = ia_metadata("issue-1999", "Weekly", body)
    assert fleet.collect(raw, body)["reason"] == expected
    assert fleet.submit(hit)["existing"] == [original]
    if body == BODY:
        assert not fleet.pending()
        return
    entry, = fleet.pending()
    task, manifest = entry["task"], entry["manifest"]
    assert task["parser_version"] == native.EDITION_V1
    assert native.adapter(task) == "periodical" and native.compatible(task)
    row, = evidence.records(fleet.box.file(manifest["batch_id"]), task, manifest, fleet.limits)
    assert row["record"]["observed_year"] is None
    assert "publication_date_rule" not in row["record"]["ocr"]


@pytest.mark.parametrize("case", ["private", "checksum", "no_hash", "two_names"])
def test_short_file_does_not_weaken_original_validation(tmp_path, case):
    fleet = Documents(tmp_path)
    hit = witness(tmp_path)
    doc = decode(ia_metadata("issue-1999", "Weekly", BODY))
    file = doc["files"][0]
    if case == "private":
        file["private"] = True
    if case == "no_hash":
        del file["sha1"]
    if case == "two_names":
        doc["files"].append(file.copy())
    fleet.submit(hit)
    result = fleet.collect(wire(doc), BODY[::-1] if case == "checksum" else BODY)
    assert result["state"] == "blocked" and not fleet.pending()
    assert result["cost"]["requests"] == (3 if case == "checksum" else 2)


def test_upgrade_paginates_around_retained_and_defers_inflight(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    first = witness(tmp_path, item="first-1999")
    second = witness(tmp_path, item="second-1999")
    _submit_v1(fleet, first, monkeypatch)
    _submit_v1(fleet, second, monkeypatch)
    move = edition_upgrade.migrate_v2
    preview = move(fleet.central, limit=1, retained_ids={"first-1999"})
    assert preview["eligible"] == 0 and preview["skipped_retained"] == 1
    assert preview["next_after"] is not None
    last = move(fleet.central, after=preview["next_after"], apply=True, blocked=False)
    assert last["eligible"] == last["replaced"] == 1 and last["next_after"] is None
    assert last["paid_requests"] == last["paid_bytes"] == 0
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE tasks SET state='LEASED' WHERE parser_version=? AND state='READY'", (native.EDITION_V1,))
    assert move(fleet.central, apply=True)["eligible"] == 0


def test_metadata_only_handoff_preserves_the_actual_debits_and_robots_cache(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    move = edition_upgrade.migrate_v2
    raw1 = ia_metadata("first-1999", "Weekly", BODY)
    raw2 = ia_metadata("second-1999", "Weekly", BODY)
    worker = fleet.restart(reuse_http=True, opener=responses(ROBOTS, (200, {}, raw1), (200, {}, raw2)))
    first = _submit_v1(fleet, witness(tmp_path, item="first-1999"), monkeypatch)
    assert worker.tick()["cost"]["requests"] == 2
    fleet.now += 1
    second = _submit_v1(fleet, witness(tmp_path, item="second-1999"), monkeypatch)
    assert worker.tick()["cost"]["requests"] == 1
    with database(fleet.central.path, write=True) as db:
        # Production v1 reported a single catch-all before the diagnostic upgrade.
        for table in ("attempts", "tasks"):
            db.execute(f"UPDATE {table} SET reason='invalid_or_restricted_edition' WHERE task_id=?", (second,))
        before = list(db.execute("SELECT * FROM attempts ORDER BY rowid"))
    preview = move(fleet.central, queued=False)
    assert preview["eligible"] == preview["previously_blocked"] == 2 and preview["replaced"] == 0
    assert preview["paid_requests"] == 3 and preview["paid_bytes"] == len(raw1) + len(raw2)
    assert move(fleet.central, queued=False, apply=True)["replaced"] == 2
    assert move(fleet.central, apply=True)["eligible"] == 0
    with database(fleet.central.path) as db:
        assert list(db.execute("SELECT * FROM attempts ORDER BY rowid")) == before
        assert {r[0] for r in db.execute("SELECT original FROM edition_replacements")} == {first, second}
        assert db.execute("SELECT count(*) FROM tasks WHERE state='READY' AND parser_version=?",
                          (native.version("periodical"),)).fetchone()[0] == 2


@pytest.mark.parametrize("case", ["unknown", "late", "reused", "body", "missing_robots_proof", "private"])
def test_upgrade_fails_closed_on_possible_previous_body_or_access_denial(tmp_path, monkeypatch, case):
    fleet = Documents(tmp_path)
    _submit_v1(fleet, witness(tmp_path), monkeypatch)
    raw = ia_metadata("issue-1999", "Weekly", BODY, private=case == "private")
    assert fleet.collect(raw)["state"] == "blocked"
    with database(fleet.central.path, write=True) as db:
        details = decode(db.execute("SELECT details FROM attempts").fetchone()[0])
        if case in ("unknown", "late"):
            db.execute(f"UPDATE attempts SET {case}=1")
        if case in ("reused", "body"):
            details["metadata_from" if case == "reused" else "rules_from"] = "cached"
        if case == "missing_robots_proof":
            details["requests"] = 1
        db.execute("UPDATE attempts SET details=?, requests=?", (wire(details), details["requests"]))
    assert edition_upgrade.migrate_v2(fleet.central, apply=True)["eligible"] == 0
