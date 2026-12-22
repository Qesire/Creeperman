"""Restart, WAL and malformed-input checks for the aggregate-only dashboard."""
import json
import sqlite3
from contextlib import closing
from decimal import Decimal
from types import SimpleNamespace

import pytest

from creeperman.d140 import dashboard_windows as dw, operations, portal
from creeperman.d140.common import save, wire


NOW = 1800000000.5


@pytest.fixture
def root(tmp_path):
    save(tmp_path / "authority/current-reviewed.json", dict(host_years=0, revision=0, sha256="a"*64))
    with closing(sqlite3.connect(tmp_path / "inbox.sqlite")) as db:
        db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE incoming(state);
            CREATE TABLE reviews(batch_id TEXT,version TEXT,result BLOB,processed REAL);
            CREATE TABLE baseline_reports(attempt_id TEXT PRIMARY KEY,authority TEXT,eligible INTEGER,
                 reported REAL,record_count INTEGER,dated_count INTEGER,novel_vs_b_count INTEGER,y_null_count INTEGER);
        """)
    return tmp_path


def add(root, seq, at, *, award=None, eligible=1, raw=None):
    blob = raw or wire(dict(observations=4, rejected=1, source_links=1, undated=2, gaps=2, qualified_keys=1,
                            settlement_id=award, net_eed="0.5000", new_count=1, note="NEVER-CACHE-THIS"))
    with closing(sqlite3.connect(root / "inbox.sqlite")) as db, db:
        db.execute("INSERT INTO reviews VALUES(?,?,?,?)", (str(seq), "v", blob, at))
        db.execute("INSERT INTO baseline_reports VALUES(?,?,?,?,?,?,?,?)", (str(seq),"a",eligible,at,8,4,2,3))


def resume(root, state="work"):
    scope = dw.scope(root,root/"inbox.sqlite",{"authority":"test","data_kind":"recorded"},{"state":state})
    cache = operations.ReviewBins()
    result = dw.restore(cache,root/"reports",scope)
    return cache,result


def measure(root, cache, at):
    result = operations.period(root, at, cache=cache)
    with portal.readonly(root / "inbox.sqlite") as db:
        baseline = cache.baseline.totals(db, at, detach=True)
        expected = db.execute("""SELECT count(*),sum(record_count),sum(dated_count),
                 sum(novel_vs_b_count),sum(y_null_count) FROM baseline_reports WHERE eligible=1
                 AND reported BETWEEN ? AND ?""", (at-dw.DAY,at)).fetchone()
        assert tuple(baseline.values()) == tuple(expected)
        expected = db.execute("""SELECT count(*),count(DISTINCT json_extract(result,'$.settlement_id'))
                FROM reviews WHERE processed BETWEEN ? AND ?""", (at-dw.DAY,at)).fetchone()
        assert (result["processed"], result["settled"]) == tuple(expected)
        assert Decimal(result["gain"]) == expected[1] * Decimal("0.5000")
        assert result["records"] == expected[0]*6
        assert db.in_transaction
    return result


def test_restart_scope_digest_anchors_duplicate_awards_and_time_reversal(root, monkeypatch):
    monkeypatch.setattr(operations.ReviewBins,"block",2)
    monkeypatch.setattr(dw.Baseline,"block",2)
    for i, when in enumerate([NOW-dw.DAY-1,NOW-dw.DAY,NOW-123,NOW+1,NOW-13,NOW]):
        add(root,i,when,award="same" if i%2 else "other",eligible=i%3!=0)
    cache,source = resume(root)
    assert source=="cold"
    measure(root,cache,NOW)
    assert cache.scan["blocks"]==3 and cache.baseline.scan["blocks"]==3
    assert dw.persist(cache,root/"reports")
    path=root/"reports/.dashboard-minutes.json"
    assert b"NEVER-CACHE-THIS" not in path.read_bytes()
    warm,source=resume(root)
    assert source=="disk"
    measure(root,warm,NOW)
    assert warm.scan["new"]==warm.baseline.scan["new"]==0
    add(root,7,NOW-7200,award="same")
    add(root,8,NOW+1,award="late")
    measure(root,warm,NOW+1)
    assert warm.scan["new"]==warm.baseline.scan["new"]==2
    measure(root,warm,NOW+dw.DAY+2)
    measure(root,warm,NOW-dw.DAY)
    assert warm.scan["new"]==8
    other,source=resume(root,"another")
    assert source=="cold"
    measure(root,other,NOW)
    assert other.scan["new"]==8
    # Wrong digest, torn JSON, and a shortened source all rebuild.
    original=path.read_bytes()
    altered=json.loads(original)
    altered["data"]["reviews"]["cursor"]=4
    for data in (wire(altered),original[:30]):
        path.write_bytes(data)
        fresh,source=resume(root)
        assert source=="cold"
        measure(root,fresh,NOW)
    path.write_bytes(original)
    with closing(sqlite3.connect(root/"inbox.sqlite")) as db,db:
        db.execute("DELETE FROM reviews WHERE rowid>4")
        db.execute("DELETE FROM baseline_reports WHERE rowid>4")
    fresh,source=resume(root)
    assert source=="disk"
    measure(root,fresh,NOW)
    assert fresh.scan["new"]==fresh.baseline.scan["new"]==4


def test_review_blocks_release_wal_and_append_waits_for_next_snapshot(root,monkeypatch):
    monkeypatch.setattr(operations.ReviewBins,"block",1)
    for i in (1,2,3):
        add(root,i,NOW-i,award=str(i))
    cache=operations.ReviewBins()
    old=cache.merge
    flags=[]
    with portal.readonly(root/"inbox.sqlite") as db:
        def merge(rows):
            flags.append(db.in_transaction)
            if len(flags)==1:
                add(root,4,NOW-44,award="late")
                with closing(sqlite3.connect(root/"inbox.sqlite",timeout=0)) as writer:
                    assert writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]==0
            old(rows)
        monkeypatch.setattr(cache,"merge",merge)
        from collections import Counter
        credits=cache.totals(db,NOW,Counter(),detach=True)
        assert set(credits)=={"1","2","3"}
        assert flags==[False]*3 and cache.cursor==3 and db.in_transaction
        monkeypatch.setattr(cache,"merge",old)
    result=operations.period(root,NOW+1,cache=cache)
    assert result["processed"]==result["settled"]==4
    assert cache.scan["new"]==1 and result["review_cursor"]==4
    assert not (root/"reports").exists()


@pytest.mark.parametrize("bad", [b'{"observations":1,"observations":2}', b'{"n":NaN}', b'[]', b'\xff'])
def test_partial_merge_never_reused_and_invalid_json_still_rejected(root, bad, monkeypatch):
    monkeypatch.setattr(operations.ReviewBins,"block",1)
    add(root,1,NOW-2,award="a")
    add(root,2,NOW-1,raw=bad)
    cache=operations.ReviewBins()
    with pytest.raises(ValueError):
        operations.period(root,NOW,cache=cache)
    assert cache.cursor==0 and not cache.bins
    with closing(sqlite3.connect(root/"inbox.sqlite")) as db,db:
        db.execute("DELETE FROM reviews WHERE rowid=2")
    assert operations.period(root,NOW,cache=cache)["processed"]==1


def test_dashboard_service_only_cache_and_monotonic_scope(root, monkeypatch):
    # Exercise the service predicate in an isolated stub. No worker, remote
    # connection, credential or source material is involved.
    add(root,1,NOW-30,award="one")
    with closing(sqlite3.connect(root/"frontier.sqlite")) as db:
        db.executescript("""
            CREATE TABLE baseline_reports AS SELECT 'x' AS attempt_id,'authority' AS authority,1 AS eligible,
                1800000000 AS reported,2 AS record_count,1 AS dated_count,1 AS novel_vs_b_count,1 AS y_null_count;
            CREATE TABLE batches(state,lost);
            CREATE TABLE tasks(state);
        """)
    reports=root/"status"
    page=reports/"index.html"
    cfg=root/"frontier.json"
    save(cfg,dict(state=".",frontier={}))
    save(root/"authority/frozen.json",dict(data_kind="recorded",scope="fixture-1"))
    save(root/"windows-ledger-only.json",{"schema":"d140.windows-ledger.v1","policy":"daily-pull"})
    monkeypatch.setattr(operations,"time",SimpleNamespace(time=lambda:NOW))
    monkeypatch.setattr(portal,"snapshot",lambda *args,**kw:{"data_kind":"recorded"})
    def fake_render(view,path):
        value=view["settlement"]
        assert value["processed"]==1 and value["baseline"]["samples"]==1
        path.write_text("test",encoding="utf8")
        return dict(nodes=0)
    monkeypatch.setattr(portal,"render",fake_render)
    def run(**kw):
        return operations.render(cfg,root,reports,root,page,**kw)
    assert run(now=NOW,cache=operations.ReviewBins())==run()==dict(nodes=0)
    assert not (reports/".dashboard-minutes.json").exists()
    first=operations.ReviewBins()
    diag=run(cache=first)["dashboard"]
    assert diag["cache"]=="cold" and diag["saved"] and diag["reviews"]["new"]==1
    assert "reviews" in diag["ms"] and "html" in diag["ms"]
    assert run(cache=first)["dashboard"]["cache"]=="memory"
    fresh=operations.ReviewBins()
    diag=run(cache=fresh)["dashboard"]
    assert diag["cache"]=="disk" and diag["baseline"]["new"]==diag["reviews"]["new"]==0
    save(root/"authority/frozen.json",dict(data_kind="recorded",scope="fixture-2"),replace=True)
    diag=run(cache=fresh)["dashboard"]
    assert diag["cache"]=="cold" and diag["reviews"]["new"]==1
    monkeypatch.setattr(dw,"save",lambda *args,**kw: (_ for _ in ()).throw(OSError("full")))
    add(root,2,NOW+777,award="later")
    assert run(cache=fresh)["dashboard"]["saved"] is False
    assert page.read_text("utf8")=="test"


@pytest.mark.parametrize("indexed", [False,True])
def test_frontier_reader_detaches_with_both_index_modes(root,indexed):
    from creeperman.d140.productivity import Hour
    path=root/"attempts.sqlite"
    with closing(sqlite3.connect(path)) as writer:
        writer.executescript("""
          PRAGMA journal_mode=WAL;
          CREATE TABLE attempts(attempt_id TEXT PRIMARY KEY,task_id TEXT,node_id TEXT,reported REAL,
              outcome TEXT,reason TEXT,requests INTEGER,bytes INTEGER,elapsed_ms REAL,late,unknown,expires);
          CREATE TABLE tasks(task_id TEXT PRIMARY KEY,provider TEXT,description);
          CREATE TABLE baseline_reports(attempt_id TEXT PRIMARY KEY,provider TEXT,contract TEXT,
              format TEXT,record_count,dated_count,novel_vs_b_count,y_null_count,eligible);
          INSERT INTO tasks VALUES('t','ia','{"contract":"index","format":"cdxj"}');
        """)
        if indexed:
            writer.execute("CREATE INDEX d140_attempts_reported ON attempts(reported) WHERE reported IS NOT NULL")
        writer.executemany("""INSERT INTO attempts VALUES(?,'t','w',?,'complete',NULL,1,5,30,0,0,?)""",
                           ((str(n),NOW-300 if n else None,NOW) for n in range(2077)))
        writer.commit()
    cache=Hour()
    with portal.readonly(path) as reader:
        statements=[]
        reader.set_trace_callback(statements.append)
        cache.collect(reader,NOW,detach=True)
        before=cache.summarize(NOW)
        assert before["nodes"]["w"]["completed"]==2076
        assert cache.scan["blocks"]>=3 and statements.count("COMMIT")==cache.scan["blocks"]
        assert reader.in_transaction
    with closing(sqlite3.connect(path)) as db,db:
        db.execute("UPDATE attempts SET reported=? WHERE attempt_id='0'",(NOW-200,))
    with portal.readonly(path) as reader:
        cache.collect(reader,NOW+1,detach=True)
        assert cache.scan["rows"]==1 and cache.summarize(NOW+1)["nodes"]["w"]["completed"]==2077
