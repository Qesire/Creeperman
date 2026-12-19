"""D128 I/O regression checks with local synthetic records and no real network."""
from collections import OrderedDict
from contextlib import closing
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_capture_evidence as capture
from creeperman import source_inspection as inspection, source_inspection_worker as worker
from creeperman import source_worker
from creeperman.source_network import NetworkGate
from test_source_inspection import URL, _claim, _queue
from test_source_network import resolver


def test_selected_probe_skips_unselectable_backlog_and_preserves_order():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(capture.DDL)
        db.executemany("INSERT INTO targets(year,host,url,origin) VALUES(2010,?,'u','{}')",
                       ((str(i),) for i in range(5000)))
        steps = []
        db.set_progress_handler(lambda: steps.append(1), 100)
        assert capture._next_target(db, 3, "selected") is None
        db.set_progress_handler(None, 0)
        assert not steps
        exact = json.dumps({"kind": capture.source_capture_intent.ORIGIN_KIND})
        db.executemany("INSERT INTO targets(year,host,url,origin,step,due,evidence) VALUES(2010,?,'u',?,?,?,?)",
                       [("ia", exact, 0, 1, None), ("arquivo", exact, 1, 4, None),
                        ("e", "{}", 1, 3, '{"provider":"ia"}'), ("a", exact, 0, 1, None)])
        for mode in ["all", "selected"]:
            for blocked in ["ia", "arquivo", "none"]:
                db.execute("DELETE FROM provider_wait")
                db.execute("INSERT INTO provider_wait VALUES(?,5)", (blocked,))
                for now in (0, 1, 3, 4, 5):
                    expected = db.execute("""SELECT year,host,url,origin,step,failures,evidence,due,NULL FROM targets
                        WHERE state='queued' AND due<=? AND NOT EXISTS (SELECT 1 FROM provider_wait w
                        WHERE w.until_epoch>? AND w.provider=CASE WHEN evidence IS NOT NULL
                        THEN json_extract(evidence,'$.provider') WHEN step=1 THEN 'arquivo' ELSE 'ia' END)
                        AND (? OR evidence IS NOT NULL OR json_extract(origin,'$.kind')=?)
                        ORDER BY evidence IS NULL,due,step,year,host LIMIT 1""",
                        (now, now, mode == "all", capture.source_capture_intent.ORIGIN_KIND)).fetchone()
                    assert capture._next_target(db, now, mode) == expected


def test_range_registration_is_atomic_and_never_holds_write_turn_during_network(tmp_path, monkeypatch):
    with closing(_queue(tmp_path)) as q:
        item, = _claim(q)["items"]
        calls = []
        def resolve(*args, **kwargs):
            assert not q.db.in_transaction
            calls.append(True)
            return resolver(*args, **kwargs)

        gate = NetworkGate(None, q.path, interval=0, user_agent="Fixture", resolver=resolve,
                           fetch=lambda _: (404, {}, b""))
        def ask():
            return inspection.range_permit(q, "one", item["token"], URL, "bytes=0-65535",
                                           request_id="test-request", gate=gate)
        with monkeypatch.context() as patch:
            def fail(*args):
                raise ValueError("test registration failure")
            patch.setattr(gate, "_ensure_check", fail)
            with pytest.raises(ValueError, match="registration failure"):
                ask()
        for table in ("source_inspection_ranges", "source_network_bindings", "source_network_range_requests"):
            assert q.db.execute("SELECT count(*) FROM " + table).fetchone()[0] == 0
        trace = []
        q.db.set_trace_callback(trace.append)
        grant = ask()
        assert calls and grant["allowed"] and grant["max_response_bytes"] == 65536
        assert trace.count("COMMIT") == 1
        assert any("INTO source_network_robot_checks" in s for s in trace)
        assert ask()["permit_id"] == grant["permit_id"]
        assert q.db.execute("SELECT count(*) FROM source_inspection_ranges").fetchone()[0] == 1


def test_pending_cost_shares_final_only_and_rechecks_membership(tmp_path):
    path = tmp_path / "test.sqlite"
    with closing(sqlite3.connect(path)) as a, closing(sqlite3.connect(path)) as b:
        a.executescript("""
            CREATE TABLE source_inspection_ranges(job,request_id,bytes,reconciled);
            CREATE TABLE source_network_requests(request_id,permit_id);
            CREATE TABLE source_network_permits(id,ended,bytes,error);
            INSERT INTO source_inspection_ranges VALUES('j','first',64,0),('j','second',64,0);
            INSERT INTO source_network_requests VALUES('first',1),('second',2);
            INSERT INTO source_network_permits VALUES(1,1,12,NULL),(2,NULL,NULL,NULL);
        """)
        shared = (OrderedDict(), 2)
        def total(db):
            with db:
                db.execute("BEGIN IMMEDIATE")
                return inspection._pending_cost(SimpleNamespace(db=db, _hub_range_costs=shared), "j")
        assert total(a) == (76, 2)
        with a:
            a.execute("UPDATE source_network_permits SET ended=3,bytes=5 WHERE id=2")
        trace = []
        b.set_trace_callback(trace.append)
        assert total(b) == (17, 2)
        assert sum("source_network_permits" in s for s in trace) == 1
        with b:
            b.execute("UPDATE source_inspection_ranges SET reconciled=1 WHERE request_id='first'")
        assert total(a) == (5, 1)


def test_range_full_sync_cache_survives_second_handle(tmp_path):
    path = tmp_path / "range.sqlite"
    with closing(sqlite3.connect(path)) as db:
        worker._range_cache_journal(db)
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 128
        with db:
            db.execute("CREATE TABLE chunks(data BLOB)")
            db.execute("INSERT INTO chunks VALUES(zeroblob(65536))")
        with closing(sqlite3.connect(path)) as other:
            assert other.execute("SELECT length(data) FROM chunks").fetchone()[0] == 65536
    assert not (tmp_path / "range.sqlite-wal").exists()


def test_intent_once_across_pacing_lost_ack_and_durable_cost(tmp_path, monkeypatch):
    writes, saves = [], []
    job = {"token": "fixture", "id": "test"}
    def call(route, request):
        if route == "inspection-permit":
            assert json.loads((tmp_path / "request.json").read_bytes())["awaiting_grant_reply"]
            return {"allowed": False, "reason": "upstream_pacing"}
        assert json.loads((tmp_path / "cost.json").read_bytes())["bytes_read"] == 12
        raise OSError("lost ack")
    write = source_worker._json
    def record(path, value, **kwargs):
        writes.append(path.name)
        write(path, value, **kwargs)
    monkeypatch.setattr(source_worker, "_json", record)
    ranges = worker.GatedRanges(SimpleNamespace(call=call), SimpleNamespace(worker="worker", save=saves.append),
                                job, tmp_path, None, None, None)
    value = {"request_id": "first"}
    for _ in range(3):
        ranges._request_permit(value, value)
    assert writes == ["request.json"]
    value["receipt"] = {"permit_id": "p", "bytes": 12}
    write(ranges.pending_path, value)
    with pytest.raises(OSError, match="lost ack"):
        ranges.settle()
    assert not saves and ranges.pending_path.exists()
    ranges.hub = SimpleNamespace(call=lambda *args: {})
    ranges.settle()
    assert len(saves) == 1 and saves[0]["inspection_http_cost"]["bytes_read"] == 12
    assert writes.count("cost.json") == 1 and not ranges.pending_path.exists()

@pytest.mark.parametrize("direct,custody", [(True, True), (False, True), (False, False)])
def test_extended_cooldown_skips_only_fenced_range_and_preserves_ack(tmp_path, direct, custody):
    from test_source_inspection import _receipt
    from test_source_inspection_deferral import _intent, _gate

    with closing(_queue(tmp_path)) as q:
        inspection.configure(q, {"max_concurrency": "auto"})
        now = q.clock()
        q.clock = lambda: now
        first, = _claim(q)["items"]
        inspection.report(q, "one", first["token"], _receipt(first))
        details = _intent(first)
        _gate(q, tmp_path, first, details)
        def deferred():
            return q.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        ack = deferred()
        with q.db:
            q.db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES('archive.example',?)", (now+120,))
            q.db.execute("UPDATE d122_mode SET mode=?", (2 if direct else 0,))
        now += 60
        with q.db:
            assert not q._cooling_continuation(first["id"], "another", now)
        options = dict(custody_only=custody, storage={"available_bytes": 4 << 20})
        result = _claim(q, pull="due", **options)
        assert not result["items"]
        assert result["storage"]["continuation_cooldown_skipped"] == 1
        assert _claim(q, pull="due", **options)["storage"] == result["storage"]
        assert tuple(q.db.execute("SELECT attempts,available FROM source_jobs").fetchone()) == (1, now+60)
        assert q.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1
        assert q.db.execute("SELECT next_epoch FROM d122_todo").fetchone()[0] == now+60
        assert deferred() == ack
        now += 60
        resumed, = _claim(q, pull="ready", **options)["items"]
        assert resumed["id"] == first["id"]
        assert resumed["admission"]["inspection"]["cursor"] == {"next_offset": 65536}


@pytest.mark.parametrize("changed", ["intent", "other_host", "eligibility"])
def test_replanned_or_unfenced_resume_uses_normal_permit_path(tmp_path, changed):
    from test_source_inspection import _receipt
    from test_source_inspection_deferral import _intent, _gate
    with closing(_queue(tmp_path)) as q:
        inspection.configure(q, {"max_concurrency": "auto"})
        now = q.clock()
        q.clock = lambda: now
        first, = _claim(q)["items"]
        inspection.report(q, "one", first["token"], _receipt(first))
        details = _intent(first)
        _gate(q, tmp_path, first, details)
        q.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        with q.db:
            host = "another.example" if changed == "other_host" else "archive.example"
            q.db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES(?,?)", (host, now+120))
            if changed == "intent":
                q.db.execute("DELETE FROM source_network_requests WHERE request_id=?", (details["request_id"],))
            if changed == "eligibility":
                q.db.execute("UPDATE source_jobs SET available=available-10")
        now += 60
        resumed, = _claim(q, pull="due")["items"]
        assert resumed["id"] == first["id"]


def test_passive_checkpoint_keeps_pinned_reader_and_durable_writer(tmp_path):
    from creeperman.source_hub import _checkpoint_pass
    from creeperman.sqlite_runtime import WriterQueue, connect
    path = tmp_path / "queue.sqlite3"
    with closing(connect(path, writers=WriterQueue())) as main, closing(connect(path)) as reader, \
            closing(connect(path, timeout=0)) as check:
        assert main.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 8192
        sync = main.execute("PRAGMA synchronous").fetchone()[0]
        main.execute("CREATE TABLE t(x)")
        reader.execute("BEGIN")
        assert not reader.execute("SELECT * FROM t").fetchall()
        with main:
            main.execute("INSERT INTO t VALUES(1)")
        busy, frames, done = _checkpoint_pass(check)
        assert not busy and 0 <= done < frames
        with main:
            main.execute("INSERT INTO t VALUES(2)")
            _checkpoint_pass(check)
        assert not reader.execute("SELECT * FROM t").fetchall()
        reader.rollback()
        busy, frames, done = _checkpoint_pass(check)
        assert not busy and done == frames
        assert reader.execute("SELECT sum(x) FROM t").fetchone()[0] == 3
        assert main.execute("PRAGMA synchronous").fetchone()[0] == sync


def test_passive_monitor_skips_idle_and_retries_without_dirtying_ledger(tmp_path, monkeypatch):
    from creeperman import source_hub
    from creeperman.sqlite_runtime import connect
    path = tmp_path / "queue.sqlite3"
    with closing(connect(path)) as db:
        db.execute("CREATE TABLE t(x)")
        delays, sync = [], []
        class Stop:
            def is_set(self):
                return len(delays) >= 5

            def wait(self, seconds):
                delays.append(seconds)
                return self.is_set()

        def checkpoint(other):
            assert other is not db and not other.in_transaction
            sync.append(other.execute("PRAGMA synchronous").fetchone()[0])
            if len(sync) == 1:
                raise sqlite3.OperationalError("test busy")
            return (0, 4096, 1400 if len(sync) == 2 else 4096)

        monkeypatch.setattr(source_hub, "_checkpoint_pass", checkpoint)
        source_hub._checkpoint_loop(path, Stop())
        assert sync == [2, 2, 2]
        assert len(delays) == 5 and all(2 <= s <= 20 for s in delays)
        assert not db.execute("SELECT * FROM t").fetchall()


@pytest.mark.parametrize("fmt,reason", [
    ("winhelp", "WinHelp Hall phrase compression is not supported"),
    ("winhelp", "WinHelp topic block is outside its stream"),
    ("iso9660", "'NoneType' object has no attribute 'name'"),
])
def test_inspection_parser_retry_preserves_cache_and_replay(tmp_path, fmt, reason):
    from creeperman.source_queue import SourceQueue
    from test_source_queue import task
    now = 100.
    with closing(SourceQueue(tmp_path, clock=lambda: now)) as q:
        job, _ = q.enqueue(task(format=fmt, source_url="https://data.example.org/data.bin"))
        for attempt, delay in enumerate((60, 120, 240, 480, 900, 900, 60)):
            item, = q.claim("one", 1, [fmt], str(attempt), inspection_capable=True)["items"]
            with q.db:
                q.db.execute("""INSERT OR REPLACE INTO source_inspections
                    (job,state,policy_revision,prior_sha,custodian,budget_bytes,cursor,updated)
                    VALUES(?,'inspect','v','sha','one',65536,'{}',?)""", (job,now))
            msg = reason if attempt < 6 else "different failure"
            result = q.fail("one", item["token"], msg, phase="download")
            assert result["next_epoch"] == now + delay
            now += delay
            assert q.fail("one", item["token"], msg, phase="download") == result
            row = q.db.execute("SELECT custodian,cursor FROM source_inspections WHERE job=?", (job,)).fetchone()
            assert tuple(row) == ("one", "{}")


def test_transport_explicit_retry_unchanged_for_inspection_error_text(tmp_path):
    from creeperman.source_queue import SourceQueue
    from test_source_queue import task
    now = 100.
    with closing(SourceQueue(tmp_path, clock=lambda: now)) as q:
        q.enqueue(task(format="iso9660", source_url="https://data.example.org/disc.iso"))
        for attempt, delay in enumerate((60, 60, 300, 300)):
            item, = q.claim("one", 1, ["iso9660"], str(attempt))["items"]
            result = q.fail("one", item["token"], "'NoneType' object has no attribute 'name'",
                            phase="download", retry_after=delay)
            now += delay
            assert result["next_epoch"] == now
