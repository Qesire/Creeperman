"""Synthetic copies of the historical URL index and immutable page receipts."""
import base64
import hashlib
import importlib.util
from pathlib import Path
import shutil
import sqlite3
import sys

import pytest

from creeperman.d140 import directory_forager, gate
from creeperman.d140.common import decode, fingerprint, sha, wire


SPEC = importlib.util.spec_from_file_location("replay_observations",
    Path(__file__).parents[1]/"scripts/d140/replay_observations.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)
T = audit.START
DOC = (b'<meta name="publisher" content="Beacon Society"><title>1999 edition - Beacon Magazine</title>'
       + b'<li>Website: <a href="https://alpha.example.org/">Alpha</a></li>' * 2)


@pytest.fixture
def station(tmp_path):
    home = tmp_path/"station"
    home.mkdir()
    frontier = tmp_path/"f.sqlite"
    with sqlite3.connect(frontier) as db:
        db.executescript(gate.DDL)
    with sqlite3.connect(home/"candidates.sqlite") as db:
        db.executescript(directory_forager.DDL)
        db.execute("""CREATE TABLE original_mentions(url TEXT PRIMARY KEY, input_sha256 TEXT,
                    attempt TEXT, hosts INTEGER, years INTEGER, positions BLOB)""")
        db.execute("INSERT INTO origins VALUES(?,?,?,?,?,?)",
                   ("publisher.org", "publisher.org", "directory-found-a", T-90, 1, 0))
    return home, frontier


def add(station, aid, *, page=None, body=DOC, reported=T-10, updated=T-2, state="no_rule",
        indexed=True, detail=audit.V13, expires=T+100):
    home, frontier = station
    url = f"https://publisher.org/{page or aid}.html"
    key = fingerprint(url)
    digest = hashlib.sha256(body).hexdigest()
    with sqlite3.connect(frontier) as db:
        db.execute("""INSERT INTO discovery_attempts(attempt_id,node_id,lane,provider,url_sha256,
            issued,expires,reported,reason) VALUES(?,'seeder','pages','directory-found-a',?,?,?,?,
            'directory_index_received')""", (aid,key,reported-1,expires,reported))
        db.execute("INSERT INTO discovery_responses VALUES(?,?,?)", (aid,digest,len(body)))
    with sqlite3.connect(home/"candidates.sqlite") as db:
        db.execute("""INSERT OR REPLACE INTO prospects(url,domain,at,state,detail,updated)
                    VALUES(?,'publisher.org',?,?,?,?)""", (url,T-60,state,detail,updated))
        if indexed:
            db.execute("""INSERT OR REPLACE INTO original_mentions VALUES(?,?,?,2,1,?)""",
                       (url,digest,aid,b"disposable index"))
    path = home/"paid"/("learned-"+key)/"index.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(wire(dict(url=url,attempt_id=aid,content=base64.b64encode(body).decode())))
    return path


def cli(station, monkeypatch, capsys, *flags):
    home, frontier = station
    monkeypatch.setattr(sys, "argv", ["audit","--home",str(home),"--frontier",str(frontier),"--rows",*flags])
    audit.main()
    output = capsys.readouterr().out
    assert "publisher.org" not in output and "alpha.example.org" not in output
    *rows, summary = map(decode, output.splitlines())
    return {r["attempt_id"]:r for r in rows}, summary


def test_history_not_inferred_from_updated_or_current_count(station, monkeypatch, capsys):
    add(station, "known", detail=audit.V13+":publisher_evidence_required:2")
    add(station, "old_other_parser", detail="a"*64)
    add(station, "reclassified", state="admitted", updated=T+180)
    add(station, "no_index", indexed=False)
    add(station, "this_second", reported=T+.2,updated=T+.3)
    add(station, "later", reported=T+1, updated=T+2)
    add(station, "too_late", expires=T-10)
    add(station, "known_covered", state="covered", detail=audit.V13+":4")
    rows, summary = cli(station, monkeypatch, capsys, "--inventory")
    assert set(rows) == {"known","old_other_parser","reclassified","no_index","this_second","known_covered"}
    assert summary["expected"] == 346 and summary["identified"] == 1
    assert summary["groups"]["possible"]["attempts"] == 4
    assert summary["groups"]["possible"]["indexed"] == 3
    assert rows["known"]["membership"] == "unchanged_v13"
    assert rows["known_covered"]["membership"] == "covered_v13"
    assert "lower_bounds" not in summary and all("body" not in r for r in rows.values())


def test_real_native_positions_no_awards_or_writes(station, monkeypatch, capsys):
    add(station, "two")
    add(station, "unrelated", body=b"Survey 1999, revised 2021. Visit https://alpha.example.org/.")
    add(station, "mail", body=b"staff@alpha.example.org 2001")
    add(station, "undated", body=b"www.alpha.example.org")
    add(station, "nothing", body=b"-")
    def snapshot():
        return {path:sha(path) for path in station[0].parent.rglob("*") if path.is_file()}
    before = snapshot()
    rows, report = cli(station, monkeypatch, capsys)
    assert snapshot() == before
    two = rows["two"]
    assert two["decision"] == "source_candidate"
    assert two["derived"] == two["native"] == 2 and two["distinct_keys"] == 1
    assert len({tuple(p["position"]) for p in two["positions"]}) == 2
    assert rows["unrelated"]["signals"] == "both" and rows["unrelated"]["decision"] == "no_rule"
    assert rows["mail"]["signals"] == "year_only" and rows["undated"]["signals"] == "address_only"
    assert rows["nothing"]["signals"] == "neither"
    assert report["lower_bounds"]["source_candidate"] == dict(named=1, if_receipts_complete=None)
    assert cli(station, monkeypatch, capsys)[1]["rows_sha256"] == report["rows_sha256"]


def test_old_version_does_not_use_newer_body_and_expiry_is_explicit(station, monkeypatch, capsys):
    add(station, "before", page="same")
    add(station, "after", page="same", reported=T+30, updated=T+50, body=b"another page")
    add(station, "expired", state="expired", updated=T+86400).unlink()
    add(station, "gone").unlink()
    corrupt = add(station, "corrupt")
    corrupt.write_bytes(wire(dict(decode(corrupt.read_bytes()), content=base64.b64encode(b"bad").decode())))
    add(station, "lost")
    with sqlite3.connect(station[1]) as db:
        db.execute("DELETE FROM discovery_responses WHERE attempt_id='lost'")
    rows, _ = cli(station, monkeypatch, capsys)
    assert {k:v["body"] for k,v in rows.items()} == dict(before="different_attempt", expired="expired_url",
            gone="missing", corrupt="invalid", lost="missing_receipt")
    assert all("decision" not in row for row in rows.values())



def test_snapshot_binds_exact_old_attempts_after_current_changes(station, monkeypatch, capsys):
    monkeypatch.setattr(audit, "EXPECTED", 2)
    monkeypatch.setattr(audit, "COVERED", 1)
    add(station, "one")
    add(station, "two")
    add(station, "covered", state="covered")
    path = station[0]/"original.sqlite"
    shutil.copyfile(station[0]/"candidates.sqlite", path)
    add(station, "new", page="two", reported=T+10, updated=T+20)
    with sqlite3.connect(station[0]/"candidates.sqlite") as db:
        db.execute("UPDATE prospects SET updated=?,state='review_error'", (T+50,))
    args = ("--snapshot",str(path),"--snapshot-sha256",sha(path))
    rows, report = cli(station, monkeypatch, capsys, *args)
    assert set(rows) == {"one","two"} and all(r["membership"] == "snapshot" for r in rows.values())
    assert report["unidentified"] == 0 and report["lower_bounds"]["verified"]["named"] == 1
    with sqlite3.connect(station[1]) as db:
        db.execute("DELETE FROM discovery_responses WHERE attempt_id='one'")
        db.execute("DELETE FROM discovery_attempts WHERE attempt_id='two'")
    rows, report = cli(station, monkeypatch, capsys, *args)
    assert report["identified"] == 2
    assert report["groups"]["snapshot"]["body"] == {"missing_receipt":2}
    with pytest.raises(ValueError, match="unsealed"):
        cli(station, monkeypatch, capsys, *args[:-1], "f"*64)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE prospects SET updated=?", (T+5,))
    with pytest.raises(ValueError, match="newer"):
        cli(station, monkeypatch, capsys, *args[:-1], sha(path))


def test_bounds_count_distinct_urls_without_naming_members(station, monkeypatch, capsys):
    monkeypatch.setattr(audit, "EXPECTED", 3)
    add(station, "k")
    add(station, "a", updated=T+10)
    add(station, "b", updated=T+10)
    for aid in ("x1","x2","x3"):
        add(station, aid, page="x", updated=T+10).unlink()
    rows, report = cli(station, monkeypatch, capsys)
    assert report["identified"] == 1 and report["possible_urls"] == 3
    assert report["lower_bounds"]["verified"] == dict(named=1, if_receipts_complete=2)
    assert rows["a"]["membership"] == rows["b"]["membership"] == "possible"


def test_exact_denominator_never_certifies_unknown_members(station, monkeypatch, capsys):
    monkeypatch.setattr(audit, "EXPECTED", 2)
    add(station, "current", updated=T+10)
    add(station, "other", detail="x")
    _, report = cli(station, monkeypatch, capsys)
    assert report["possible_urls"] == 2 and report["identified"] == 0
    assert report["lower_bounds"]["replayed"] == dict(named=0, if_receipts_complete=2)


def test_failed_native_replay_keeps_verification_and_restores_routes(station, monkeypatch, capsys):
    add(station, "bad")
    add(station, "other", body=b"Missing a website")
    prior = audit.found.review.PARSERS
    routes = dict(audit.found.review.ROUTES)
    def fail(*_):
        raise AssertionError("bad native record")
    monkeypatch.setattr(audit.found, "pretest", fail)
    rows, report = cli(station, monkeypatch, capsys)
    assert rows["bad"]["decision"] == "replay_error" and rows["other"]["decision"] == "no_rule"
    assert report["lower_bounds"]["verified"]["named"] == 2
    assert report["lower_bounds"]["replayed"]["named"] == 1
    assert audit.found.review.PARSERS is prior and audit.found.review.ROUTES == routes


def test_same_url_multiple_attempts_cannot_identify_original_from_last_index(station, monkeypatch, capsys):
    add(station, "first", page="same")
    add(station, "second", page="same")
    rows, report = cli(station, monkeypatch, capsys)
    assert report["identified"] == 0 and report["possible_urls"] == 1
    assert not rows["first"]["indexed"] and rows["second"]["indexed"]
    assert rows["first"]["body"] == "different_attempt" and rows["second"]["body"] == "verified"


def test_before_sample_admission_needs_exact_registered_task_body_and_time(station, monkeypatch, capsys):
    add(station, "old", state="admitted", indexed=False, detail="task")
    add(station, "changed", state="admitted", indexed=False, detail="task")
    with sqlite3.connect(station[0]/"candidates.sqlite") as db:
        db.execute("""INSERT INTO rules(url,sha,task,created)
                    SELECT url,CASE WHEN url LIKE '%/old.html' THEN ? ELSE 'other' END,'task',?
                    FROM prospects""", (hashlib.sha256(DOC).hexdigest(), T-3))
    rows, report = cli(station, monkeypatch, capsys)
    assert rows["old"]["membership"] == "already_admitted" and "body" not in rows["old"]
    assert rows["changed"]["membership"] == "possible" and report["possible_urls"] == 1


def _initial(station, tmp_path):
    """Build the first controller format. It had no per-run version field."""
    rows = audit.catalog(*station)
    lines = [dict(stage="inventory", **r) for r in rows]
    for row in rows:
        if row["membership"] != "covered_v13":
            row.update(audit.replay(*station, row, version=11))
            for field in ("gap","scope_passes","scope_positions","dated_positions",
                          "rule_sha256","publication_basis"):
                row.pop(field, None)
        lines.append(dict(stage="replay", **row))
    lines.append(dict(stage="result", **audit.summarize(rows)))
    path = tmp_path/"pinned.jsonl"
    path.write_bytes(b"".join(wire(r)+b"\n" for r in lines))
    return path


def test_replay_exact_old_cohort_without_prospects_or_reclassification(station, tmp_path, monkeypatch, capsys):
    add(station, "twice")
    add(station, "other", body=b'<a href="https://alpha.org">See</a> in 1999.', updated=T+5)
    add(station, "seen", state="covered", detail=audit.V13+":4")
    path = _initial(station, tmp_path)
    flags = ("--manifest",str(path),"--manifest-sha256",sha(path))
    add(station, "late_insert", reported=T-30)
    readonly = audit.portal.readonly
    def frozen_only(db):
        assert Path(db) == station[1]
        return readonly(db)
    monkeypatch.setattr(audit.portal,"readonly",frozen_only)
    rows, old = cli(station, monkeypatch, capsys, *flags, "--structure-version","11")
    assert all(r["frontier"] == "same" for r in rows.values())
    assert old["identified"] == 1 and old["possible_urls"] == 1 and old["previous_version"] is None
    assert old["diagnostics"]["unchanged_v13"]["added_positions"] == 0
    assert old["diagnostics"]["possible"]["gap"] == {"no_date_bound":1}
    assert old["structure_version"] == 11 and "body" not in rows["seen"]
    rows, new = cli(station, monkeypatch, capsys, *flags, "--structure-version","12")
    assert new["manifest_sha256"] == old["manifest_sha256"] == sha(path)
    assert new["receipt_set_sha256"] == old["receipt_set_sha256"]
    assert set(rows) == {"twice","other","seen"}
    assert rows["twice"]["added_positions"] == 1 and rows["twice"]["added_keys"] == 0
    assert rows["twice"]["transition"] == "source_candidate->source_candidate"
    assert rows["other"]["decision"] == "no_rule" and rows["other"]["scope_positions"] == 1


@pytest.mark.parametrize("failure", ["digest","truncated","duplicate","changed","wrong_summary"])
def test_manifest_rejects_changed_or_inconsistent_inputs(station, tmp_path, failure):
    add(station,"a")
    path = _initial(station, tmp_path)
    pin = sha(path)
    rows = [decode(line) for line in path.read_bytes().splitlines()]
    if failure == "duplicate":
        rows.insert(1,rows[0])
    elif failure == "changed":
        rows[1]["provider"] = "other"
    elif failure == "wrong_summary":
        rows[-1]["identified"] += 1
    else:
        rows.pop()
    path.write_bytes(b"".join(wire(r)+b"\n" for r in rows))
    with pytest.raises(ValueError, match="manifest|duplicate"):
        audit.manifest(path, pin if failure == "digest" else sha(path))


def test_changed_receipt_missing_body_and_later_version_are_not_losses(station, tmp_path, monkeypatch, capsys):
    add(station,"source")
    add(station,"timing")
    add(station,"changed")
    missing = add(station,"missing")
    add(station,"gone")
    path = _initial(station, tmp_path)
    add(station,"after", page="changed", reported=T+50)
    missing.unlink()
    with sqlite3.connect(station[1]) as db:
        db.execute("UPDATE discovery_attempts SET provider='directory-found-b' WHERE attempt_id='source'")
        db.execute("UPDATE discovery_attempts SET reported=reported+1 WHERE attempt_id='timing'")
        db.execute("DELETE FROM discovery_responses WHERE attempt_id='gone'")
    rows, report = cli(station, monkeypatch, capsys, "--manifest",str(path),"--manifest-sha256",sha(path))
    assert {aid:r["body"] for aid,r in rows.items()} == dict(source="changed_receipt",
        timing="changed_receipt",changed="different_attempt",missing="missing",gone="missing_receipt")
    assert report["diagnostics"]["unchanged_v13"]["comparable"] == 0
    assert all("lost_keys" not in row for row in rows.values())


def test_no_rule_reports_only_stages_returned_by_parser():
    url = "https://publisher.org/index.html"
    before = sys.getprofile()
    empty = audit.inspect(b"<p>address@example.org</p>",url)
    assert empty["gap"] == "no_scope_positions" and not empty["scope_positions"]
    unresolved = audit.inspect(b'<a href="https://alpha.org">Alpha</a> in 1999.',url)
    assert unresolved["signals"] == "both" and unresolved["gap"] == "no_date_bound"
    assert unresolved["scope_positions"] == 1 and not unresolved["dated_positions"]
    other = audit.inspect(b'<title>1999 edition - Beacon Magazine</title><a href="/path">Index</a>',url)
    assert other["gap"] == "dated_without_entry" and other["dated_positions"] == 1
    assert audit.inspect(b"\x00",url)["gap"] == "before_content"
    assert sys.getprofile() is before
