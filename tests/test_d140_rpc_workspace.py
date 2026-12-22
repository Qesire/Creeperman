import sqlite3
from time import perf_counter

from creeperman.d140 import rpc_writer
from creeperman.d140.common import database, MIB


def test_page_cache_budget_is_proportional_and_bounded():
    sizes = [rpc_writer._workspace_bytes(m*MIB if m is not None else None)//MIB
             for m in (None, 0, 128, 256, 1024, 8192)]
    assert sizes == [32, 4, 16, 32, 128, 256]


def test_group_uses_memory_only_for_scratch_and_counts_prefix(tmp_path, monkeypatch):
    path = tmp_path / "front.sqlite"
    with database(path, schema="CREATE TABLE work(id INTEGER PRIMARY KEY);"):
        pass
    monkeypatch.setattr(rpc_writer, "available_memory", lambda: 1024*MIB)
    monkeypatch.setattr(rpc_writer.resources, "available", lambda n: n)
    q = rpc_writer.Writer(path)

    def insert(db):
        assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA temp_store").fetchone()[0] == 2
        db.execute("INSERT INTO work(id) VALUES(1)")
        return {"replies": {"k1": {"tasks": [1]}, "k2": {"tasks": []}}, "more": True}

    with q.serving():
        q.run("claim_slots", insert, lambda *_: None, perf_counter())
        result = q.report()
        assert result["all"]["slot_responses"] == 2 and result["all"]["returned_tasks"] == 1
        assert result["all"]["largest_slot_response"] == 2
        assert result["all"]["ms"]["execute_cpu"][0] >= 0
        assert result["workspace"] == {"cache_bytes": 128*MIB, "temp_store": 2}
        monkeypatch.setattr(rpc_writer, "available_memory", lambda: 128*MIB)
        q.service[1].refresh = 0
        q.run("claim_batch", lambda db: {"tasks": [1]}, lambda *_: None, perf_counter())
        assert q.report()["workspace"]["cache_bytes"] == 16*MIB
        with database(path) as db:
            assert db.execute("SELECT count(*) FROM work").fetchone()[0] == 1
