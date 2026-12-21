from contextlib import contextmanager
import sqlite3
from threading import Event, get_ident
from types import SimpleNamespace

import pytest

from creeperman.d140 import carriers, history
from creeperman.d140.common import decode


def test_slow_scan_concurrent_with_durable_tail_publishing(tmp_path, monkeypatch):
    node = SimpleNamespace(root=tmp_path, base=tmp_path, kind="recorded")
    frontier = SimpleNamespace(idle_seconds=2, path=tmp_path/"test.sqlite")
    start, received, advanced = Event(), Event(), Event()
    threads = []
    @contextmanager
    def inventory(path, **kw):
        assert path == tmp_path
        threads.append(get_ident())
        yield "s", "q", "hash"
    monkeypatch.setattr(history, "inventory_databases", inventory)
    def scan():
        start.set()
        assert received.wait(3), "directory I/O blocked publication"
        return 0
    def publish(f, q, s, agent, *, lane):
        assert (f, q, s, agent, lane) == (frontier, "q", "s", None, "resume")
        assert get_ident() == threads[0] and start.wait(3)
        received.set()
        (tmp_path/"STOP-carriers").touch()
        advanced.set()
        return 0
    monkeypatch.setattr(carriers, "tick", publish)
    carriers.overlap(node, frontier, tmp_path, "hash", scan)
    assert advanced.is_set() and threads[0] != get_ident()


def test_publication_failure_is_recorded_and_interrupts_idle_scan(tmp_path, monkeypatch):
    node = SimpleNamespace(root=tmp_path, base=tmp_path, kind="recorded")
    frontier = SimpleNamespace(idle_seconds=30, path=tmp_path/"test.sqlite")
    @contextmanager
    def broken(path, **kw):
        raise IOError("private locator should not appear")
        yield
    monkeypatch.setattr(history, "inventory_databases", broken)
    with pytest.raises(IOError):
        carriers.overlap(node, frontier, tmp_path, "hash", lambda: 30)
    raw = (tmp_path/"carrier-failure-resume.json").read_bytes()
    assert b"private locator" not in raw
    log = decode(raw)
    assert log["error"] == "OSError" and log["frames"][-1][1] == "broken"


def test_busy_only_retries_before_body(monkeypatch, tmp_path):
    frontend = SimpleNamespace(path=tmp_path/"test.sqlite", lease_seconds=30)
    tries, calls = [], []
    def busy():
        error = sqlite3.OperationalError("test")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise error
    @contextmanager
    def transaction(path, *, write):
        tries.append(path)
        if len(tries) == 1:
            busy()
        yield "db"
    monkeypatch.setattr(carriers, "database", transaction)
    with pytest.raises(sqlite3.OperationalError):
        with carriers._write(frontend) as db:
            calls.append(db)
            busy()
    assert len(tries) == 2 and calls == ["db"]
