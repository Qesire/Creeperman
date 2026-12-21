"""Frozen D61/D64 rows are discovery pointers, never historical website proof."""
from contextlib import closing
import sqlite3
from urllib.parse import parse_qs, urlsplit

import pytest

from creeperman.d140 import history, periodical
from creeperman.d140.common import database, save, sha
from test_d140_periodical import KIND, emitted, legacy, setup
from d140_periodical_support import document, page


def plan(tmp_path, *, busy=None, reserved=False, change=None):
    p = periodical.generator()
    raw = page(document("cloud"), document("win", title="Other title"))
    link = p.url(p.CONSTRAINT+"collection:fixture-news", 1)
    rows, n, total = p.candidates(raw, link, set(), {})
    path = legacy(tmp_path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO searches VALUES(1,1,'weekly',?,?,?,?,?,'ok',1)",
                   (link,p.sha(raw),total,n,n))
        for row in rows:
            table = "editions" if row[0]=="cloud" else "win64"
            db.execute(f"INSERT INTO {table}({p.COLS}) VALUES(?,?,?,?,?,?,?)", row)
    registry = tmp_path/"registry.sqlite"
    with closing(sqlite3.connect(registry)) as db, db:
        db.executescript("CREATE TABLE jobs(id); CREATE TABLE done(id,outcome);")
        if busy == "flight":
            db.execute("INSERT INTO jobs VALUES('win')")
        if busy == "receipt":
            db.execute("INSERT INTO done VALUES('cloud','complete')")
    folder = tmp_path/"history"
    inv = history.inventory(folder, {"d112":path, "registry":registry}, data_kind=KIND)
    positions = {"editions":[1], "win64":[1]}
    spec = dict(schema="d140.unissued.d112.v1", data_kind=KIND, positions=positions,
                delivery_sha256="a"*64, excluded_windows_sha256="b"*64,
                d112=inv["files"]["d112"]["sha256"], registry=inv["files"]["registry"]["sha256"])
    spec.update(change or {})
    f = tmp_path/"selection.json"
    save(f, spec)
    return setup(tmp_path, history=folder, continuation=dict(path=f,sha256=sha(f)),
                 blocked=[p.tag("cloud")] if reserved else ())


def reset_clock(producer):
    producer.program.choose69 = lambda *_: None
    producer.program.next_search87 = lambda *_: 0


@pytest.mark.parametrize("disposition", ["flight", "receipt"])
def test_allocated_and_returned_rows_cannot_be_reopened(tmp_path, disposition):
    with pytest.raises(ValueError, match="allocated"):
        plan(tmp_path, busy=disposition)


@pytest.mark.parametrize("bad", [{"registry":"1"*64}, {"data_kind":"recorded"},
                                 {"positions":{"editions":[1,1]}}, {"positions":{"win64":[31]}}])
def test_fails_closed_on_wrong_snapshot_or_missing_key(tmp_path, bad):
    with pytest.raises(ValueError):
        plan(tmp_path, change=bad)


def test_interrupted_seal_and_cursor_resume_uses_new_witness_preserving_two_old_rows(tmp_path):
    producer, args, clock = plan(tmp_path)
    reset_clock(producer)
    calls = []
    def request(link):
        q = parse_qs(urlsplit(link).query)
        assert q["q"][0].startswith(producer.program.CONSTRAINT+"identifier:(")
        assert '"cloud"' in q["q"][0] and '"win"' in q["q"][0]
        calls.append(link)
        return page(document("win", title="Other title"), document("cloud"))
    def crash(*_):
        raise OSError("lost confirmation")
    request.sealed = crash
    with pytest.raises(OSError):
        producer.tick(request, demand=1)
    del request.sealed
    restarted = periodical.Producer(**args)
    reset_clock(restarted)
    first = restarted.tick(request, demand=10)
    assert first["created"] == 1 and first["remaining"] == 1
    second = restarted.tick(request, demand=1)
    got = emitted(restarted, first) + emitted(restarted, second)
    assert {v["id"]:v["doc_index"] for v in got} == {"cloud":1,"win":0}
    assert restarted.tick(request, demand=1)["state"] == "sources_exhausted"
    assert len(calls) == 1
    with database(restarted.path) as db:
        assert [tuple(row) for row in db.execute("SELECT id,doc_index,search FROM catalogue ORDER BY seq")] == [
            ("cloud",0,None),("win",1,None)]
        assert db.execute("SELECT count(*) FROM d112_continuation WHERE state='matched'").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM searches WHERE state='ok'").fetchone()[0] == 2


def test_no_discharge_on_missing_grant_or_wrong_metadata(tmp_path):
    producer, _, clock = plan(tmp_path)
    reset_clock(producer)
    assert producer.tick(lambda link: None, demand=2)["state"] == "provider_wait"
    with pytest.raises(periodical.InvalidResponse):
        producer.tick(lambda link: page(document("foreign")), demand=2)
    result = producer.tick(lambda link: page(document("win",title="renamed")), demand=2)
    assert result["created"] == 0
    assert result["diagnostics"]["changed"] == result["diagnostics"]["unavailable"] == 1
    assert not list(producer.directory.glob("*.jsonl"))


def test_reserved_not_refetched_and_normal_discovery_keeps_its_turn(tmp_path):
    producer, args, _ = plan(tmp_path, reserved=True)
    reset_clock(producer)
    p = producer.program
    p.choose69 = lambda *_: ("regular",p.url(p.CONSTRAINT+"collection:normal", 1))
    event = producer.tick(lambda link: page(document("cloud"),document("win",title="Other title")), demand=5)
    assert [r["id"]for r in emitted(producer,event)] == ["win"]
    assert event["diagnostics"]["reserved"] == 1
    normal = producer.tick(lambda link: page(document("cloud"),document("new")), demand=3)
    assert [r["id"]for r in emitted(producer,normal)] == ["new"]
    assert normal["topic"] == "regular"
    args["continuation"]["path"].write_bytes(b"{}")
    with pytest.raises(ValueError):
        periodical.Producer(**args)


def test_single_exponential_schedule_and_no_shortening_of_declared_wait(tmp_path):
    from creeperman.d140.common import wire
    producer, args, _ = setup(tmp_path)
    with database(producer.path) as db:
        db.execute("INSERT INTO searches(at,state,elapsed) VALUES (1,'ok',3)")
        raw = dict(unknown=False,last_status=507,requests=2)
        for n in range(1, 6):
            db.execute("INSERT INTO searches(at,state,elapsed,cost) VALUES (?,'OSError',1,?)", (100*n,wire(raw)))
            assert periodical.retry_epoch(db, producer.program) == 100*n+1+3*2**n
        db.execute("UPDATE searches SET cost=? WHERE at=500", (wire(dict(raw, retry_after_s=2000)),))
        assert periodical.retry_epoch(db, producer.program) >= 2501
        db.execute("UPDATE searches SET cost=? WHERE at=500", (wire(dict(raw, unknown=True)),))
        assert periodical.retry_epoch(db, producer.program) == 501+30*2**5


def test_error_507_is_charged_without_independent_service_retry(tmp_path):
    from d140_document_support import ROBOTS
    from d140_support import responses
    from test_d140_discovery import factory
    fleet, owner, _ = factory(tmp_path,opener=responses(ROBOTS, (507, {}, b"unavailable")))
    fleet.worker.tick()
    assert owner.tick()["reason"] == "catalogue_transient"
    assert owner.tick()["state"] == "cooldown"
    with database(fleet.central.path) as db:
        assert db.execute("SELECT reason FROM discovery_attempts").fetchall()[0][0] == "source_http_507"
    with database(owner.producer.path) as db:
        assert db.execute("SELECT count(*) FROM searches WHERE state='OSError'").fetchone()[0] == 1


@pytest.mark.parametrize("code", [400, 414])
def test_split_query_is_local_and_never_mistaken_for_throttling(tmp_path, code):
    producer, args, clock = plan(tmp_path)
    producer.program.choose69 = lambda *_: None
    def failure(url):
        raise OSError("query")
    failure.receipt = dict(last_status=code, unknown=False, requests=2)
    with pytest.raises(OSError):
        producer.tick(failure, demand=5)
    next_turn = periodical.Producer(**args)
    next_turn.program.choose69 = lambda *_: None
    with pytest.raises(OSError):
        next_turn.tick(failure, demand=5)
    def request(link):
        assert 'identifier:"win"' in parse_qs(urlsplit(link).query)["q"][0]
        return page(document("win",title="Other title"))
    result = next_turn.tick(request, demand=5)
    assert result["created"] == 1
    assert emitted(next_turn,result)[0]["id"] == "win"
    clock.now += 9000
    assert next_turn.tick(request,demand=5)["state"] == "sources_exhausted"


def test_declared_delay_on_bad_query_remains_binding(tmp_path):
    producer, _, _ = plan(tmp_path)
    def failure(url):
        raise OSError("query")
    failure.receipt = dict(last_status=400, unknown=False, requests=2, retry_after_s=720)
    with pytest.raises(OSError):
        producer.tick(failure, demand=5)
    assert producer.tick(failure,demand=5)["retry_after_s"] >= 720
