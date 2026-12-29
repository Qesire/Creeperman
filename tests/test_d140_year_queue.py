"""Incremental new-lead selection. OCR dates are never year evidence."""
from pathlib import Path
import sqlite3

import pytest

from creeperman.d140 import annual_queue as bridge, probe
from creeperman.d140.common import database, save, wire
from test_d140_short_packet import collected


def planned(tmp_path, raw=None):
    cfg, inbox, path = collected(tmp_path, raw=raw)
    root = inbox.root
    q = bridge.Queue(root, tmp_path/"followup.sqlite")
    baseline = Path(cfg["baseline"])
    config = baseline/"baseline.json"
    save(config, dict(audit=cfg["audit"], model=cfg["model"], baseline=".", index="index",
                     authority=q.authority["id"], data_kind=q.kind))
    with probe.open_baseline(config, prepare=True) as b:
        output = q.project(b)
        assert output["blocked"] == 0 and output["reviewed"] == 1
        assert q.project(b)["state"] == "idle"
    return cfg, inbox, q, path


def test_incremental_exact_year_queue_replays_parser_and_deduplicates(tmp_path):
    cfg, inbox, q, path = planned(tmp_path)
    rows = q.ready(300)
    assert rows
    assert q.summary()["explicit"] and rows[0]["explicit"]
    assert len(rows) == len({(r["hostname"], r["year"]) for r in rows})
    item = rows[0]
    origin = q.current(item)
    e = bridge.verified_origin(inbox.root, q.authority, item, origin)
    assert e["hostname"] == item["hostname"] and e["year"] == item["year"]
    assert e["evidence_status"] == "query_hypothesis"
    with pytest.raises(ValueError):
        bridge.verified_origin(inbox.root, q.authority, item, dict(origin, sha256="0"*64))
    with database(q.path, write=True) as db:
        db.execute("UPDATE progress SET last=0,anchor=NULL")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b:
        assert q.project(b)["created"] == 0
    assert q.ready(300) == rows
    path.with_name("parser.jsonl").write_bytes(b"changed")
    with pytest.raises(ValueError):
        bridge.verified_origin(inbox.root, q.authority, item, origin)


def test_ftp_only_or_unbound_claim_cannot_schedule_and_cursor_is_bound(tmp_path):
    cfg, inbox, q, path = planned(tmp_path)
    row = q.ready(1)[0]
    loc = q.current(row)
    e = bridge.verified_origin(inbox.root, q.authority, row, loc)
    assert not bridge.eligible(dict(e, observed_url="ftp://one.com", query_url="ftp://one.com"))
    assert not bridge.eligible(dict(e, query_url="https://example.org/"))
    assert not bridge.eligible(dict(e, observed_url=None, query_assumption="estimated"))
    inbox.rereview(loc["batch"])
    assert not q.current(row)
    with database(q.path, write=True) as db:
        db.execute("UPDATE progress SET anchor='lost'")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b, pytest.raises(ValueError):
        q.project(b)


def test_held_replay_is_scoped_to_a_repaired_current_receipt(tmp_path, monkeypatch):
    cfg, inbox, queue, _ = planned(tmp_path)
    target = queue.ready(1)[0]
    loc = queue.current(target)
    pair = loc["batch"], loc["version"]
    with database(queue.path, write=True) as db:
        db.execute("INSERT INTO held VALUES(?,?,?,?)", (*pair, "FileNotFoundError", 100))
        cursor = tuple(db.execute("SELECT last,anchor FROM progress").fetchone())
        db.execute("UPDATE targets SET state='empty',attempts=2 WHERE id=?", (target["id"],))
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as frozen:
        def missing(*args, **kwargs):
            raise FileNotFoundError
        with monkeypatch.context() as patch:
            patch.setattr(bridge, "projection", missing)
            assert queue.project(frozen, replay_held=pair)["blocked"] == 1
            assert queue.summary()["held"] == 1
        assert queue.project(frozen, replay_held=pair)["blocked"] == 0
        assert queue.project(frozen, replay_held=pair)["state"] == "idle"
        assert queue.summary()["held"] == 0
        with database(queue.path, write=True) as db:
            assert tuple(db.execute("SELECT last,anchor FROM progress").fetchone()) == cursor
            assert db.execute("SELECT count(*) FROM trust_events WHERE batch=? AND version=?", pair).fetchone()[0] == 1
            assert tuple(db.execute("SELECT state,attempts FROM targets WHERE id=?",
                                    (target["id"],)).fetchone()) == ("empty", 2)
            db.execute("INSERT INTO held VALUES(?,?,?,?)", (*pair, "FileNotFoundError", 120))
        inbox.rereview(loc["batch"])
        with pytest.raises(ValueError, match="no longer current"):
            queue.project(frozen, replay_held=pair)


@pytest.mark.parametrize("state,reason,expected", [
    ("pending", "network_timeout", "pending"),
    ("superseded", None, "pending"),
    ("origin_review", None, "pending"),
    ("directory_wait", None, "pending"),
    ("query_review", "invalid_response", "pending"),
    ("query_review", "redirect_outside_grant", "query_review"),
    ("query_review", "http_error_410", "query_review"),
    ("empty", None, "empty"),
    ("covered", None, "covered"),
    ("manual", None, "manual"),
    ("witness", None, "witness"),
    ("settled", None, "settled"),
])
def test_stronger_evidence_can_only_reopen_relevant_holds_once(state, reason, expected):
    db = sqlite3.connect(":memory:")
    try:
        db.executescript(bridge.DDL)
        db.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
        first = dict(batch="a"*64, review="b"*64, line=1, literal_web=False, origin_sha256="c"*64)
        ref = dict(hostname="sample.net", year=1998, baseline_mask=0, local_qualified_mask=0, origins=[first])
        assert bridge.store(db, [ref], 0, 1) == 1
        result = wire(dict(reason=reason)) if reason else None
        db.execute("UPDATE targets SET state=?,priority=64,due=500,attempts=2,result=?", (state, result))
        assert bridge.store(db, [ref], 1, 2) == 0
        assert db.execute("SELECT state FROM targets").fetchone()[0] == state
        ref["origins"] = [dict(first, batch="d"*64, literal_web=True, origin_sha256="e"*64)]
        assert bridge.store(db, [ref], 2, 3, issue_years={("sample.net", 1998)}) == 0
        assert db.execute("SELECT state,explicit,due,attempts,priority,result FROM targets").fetchone() == (
            expected, 1, 500, 2, 67, result)
        db.execute("UPDATE targets SET state=?", (state,))
        bridge.store(db, [ref], 3, 4, issue_years={("sample.net", 1998)})
        assert db.execute("SELECT state FROM targets").fetchone()[0] == state
        assert db.execute("SELECT count(*) FROM origins").fetchone()[0] == 2
    finally:
        db.close()


def test_prioritize_exact_urls_without_dropping_names_mail_or_zero_weights(tmp_path):
    raw = (b"Real page https://mocha.com/ in text and melon.net plus bob@pear.org. "
           b"Also www.new.com and https://grape.fr/\n" + b" " * 2200)
    cfg, inbox, q, path = planned(tmp_path, raw)
    targets = q.ready(50)
    assert len(targets) == 5 and {r["year"] for r in targets} == {1999}
    assert [(r["hostname"], r["year"]) for r in targets[:2]] == [("grape.fr", 1999), ("mocha.com", 1999)]
    assert all(r["explicit"] for r in targets[:2]) and not any(r["explicit"] for r in targets[2:])
    with database(q.path) as db:
        points = {r["hostname"]: (r["role"], r["units"], r["year"])
                  for r in db.execute("SELECT * FROM issue_points")}
        assert db.execute("SELECT count(*) FROM resolutions").fetchone()[0] == 0
    assert len(points) == 5 and points["melon.net"] == ("literal_name", 0, 1999)
    assert points["pear.org"] == ("address_domain_only", 7101, 1999)
    assert points["grape.fr"] == ("literal_web_address", 0, 1999)
    for target in (targets[0], next(r for r in targets if r["hostname"] == "pear.org")):
        origin = q.current(target)
        q.prove_before_spend(target, origin)
        actual = bridge.verified_origin(inbox.root, q.authority, target, origin)
        if not target["explicit"]:
            assert actual["observed_url"] is None
            assert actual["query_assumption"] == "ocr_exact_host_lookup:address_domain_only"
        assert actual["evidence_status"] == "query_hypothesis"
    with database(q.path, write=True) as db:
        db.execute("DELETE FROM planning_version")
        db.execute("UPDATE targets SET state='empty',attempts=2 WHERE id=?", (targets[0]["id"],))
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b:
        assert q.project(b)["created"] == 0
        assert q.project(b)["state"] == "idle"
    assert q.summary()["states"]["empty"] == 1
    with database(q.path, write=True) as db:
        assert db.execute("SELECT count(*) FROM issue_points").fetchone()[0] == 5
        db.execute("DELETE FROM planning_version")
        db.execute("UPDATE progress SET anchor='lost'")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b, pytest.raises(ValueError):
        q.project(b)
    path.with_name("parser.jsonl").write_bytes(b"changed")
    with pytest.raises(ValueError):
        q.prove_before_spend(target, origin)
