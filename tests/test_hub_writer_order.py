"""Hub writer handoff, durable claim replay and owned child reaping."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
import sqlite3
import time
import pytest
from creeperman import ledger_write_watch, node_supervisor, source_queue, sqlite_runtime
from relevance_fixtures import target_task


@pytest.mark.parametrize("watched", [False, True])
def test_ordered_writers_wal_reads_and_cancellation(tmp_path, watched):
    path = tmp_path / "queue.sqlite3"
    gate = sqlite_runtime.WriterQueue()
    def connect():
        return sqlite_runtime.connect(path, writers=gate, timeout=4)
    def write(i):
        with closing(connect()) as db, db:
            if i % 2:
                db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO log VALUES(?)", (i,))
    watch = ledger_write_watch.observe(tmp_path / "heartbeat", "source-hub", path) if watched else nullcontext()
    with watch, closing(connect()) as first, ThreadPoolExecutor(4) as pool:
        first.execute("CREATE TABLE log(n)")
        first.execute("BEGIN IMMEDIATE")
        jobs = []
        try:
            for i in range(4):
                jobs.append(pool.submit(write, i))
                deadline = time.monotonic() + 2
                while len(gate._line) != i + 2:
                    assert time.monotonic() < deadline
                    time.sleep(.001)
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                gate.acquire(0)
            assert gate.competing() and len(gate._line) == 5
            with closing(connect()) as reader:
                assert reader.execute("SELECT count(*) FROM log").fetchone()[0] == 0
        finally:
            first.rollback()
        for job in jobs:
            job.result()
        assert [r[0] for r in first.execute("SELECT * FROM log ORDER BY rowid")] == list(range(4))
        with pytest.raises(sqlite3.OperationalError), first:
            first.execute("INSERT INTO missing VALUES(5)")
        assert not gate._line
        with closing(connect()) as lost:
            lost.execute("BEGIN IMMEDIATE")
        assert not gate._line
        first.executemany("INSERT INTO log VALUES(?)", [(5,), (6,)])
        first.commit()
        assert not gate._line


def test_contended_scan_replays_cursor_and_advances(tmp_path, monkeypatch):
    gate = sqlite_runtime.WriterQueue()
    with closing(source_queue.SourceQueue(tmp_path, writers=gate)) as q:
        for i in range(3):
            q.enqueue(target_task({"source_id": "fixture", "source_url": f"https://fixture.example/{i}.cdxj",
                                   "origin_family": "fixture", "format": "cdxj"}))
        old = q.admission
        seen = []
        def slow(task, **kwargs):
            seen.append(kwargs["job"])
            time.sleep(.055)
            return old(task, **kwargs)
        monkeypatch.setattr(q, "admission", slow)
        monkeypatch.setattr(gate, "competing", lambda: True)
        def claim(key):
            return q.claim("w", 3, ["cdxj"], key, storage={"available_bytes": 0})
        a = claim("a")
        assert a["claim_state"] == "scan_pending"
        assert claim("a")["storage"] == a["storage"]
        assert len(seen) == 1
        claim("b")
        assert len(set(seen)) == 2
        assert not gate._line


def test_reap_only_owned_exited_children(monkeypatch):
    from types import SimpleNamespace
    active = SimpleNamespace(poll=lambda: None)
    children = {11: active, 22: SimpleNamespace(poll=lambda: 0), 33: SimpleNamespace(poll=lambda: -1)}
    monkeypatch.setattr(node_supervisor, "_children", children)
    node_supervisor._reap_children()
    assert children == {11: active}

def test_writer_pressure_replays_without_skipping_or_issuing_a_lease(tmp_path, monkeypatch):
    gate = sqlite_runtime.WriterQueue()
    with closing(source_queue.SourceQueue(tmp_path, writers=gate)) as q:
        job, _ = q.enqueue(target_task({"source_id": "fixture", "source_url": "https://fixture.example/free.cdxj",
                                      "origin_family": "fixture", "format": "cdxj"}))
        def pull(key):
            return q.claim("w", 1, ["cdxj"], key, storage={"available_bytes": 1 << 30})
        with monkeypatch.context() as patch:
            patch.setattr(gate, "competing", lambda: True)
            original = gate.acquire
            def slow(timeout):
                time.sleep(1.01)
                return original(timeout)
            patch.setattr(gate, "acquire", slow)
            wait = pull("first")
            assert wait["storage"]["writer_pressure"] and wait["claim_state"] == "scan_pending"
        assert pull("first")["storage"] == wait["storage"]
        assert not q.db.execute("SELECT 1 FROM source_leases").fetchone()
        assert pull("second")["items"][0]["id"] == job
