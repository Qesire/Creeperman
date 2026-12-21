"""CDX operational telemetry. All network exchanges here are in memory."""
from contextlib import contextmanager
import sqlite3

import pytest

from creeperman.d140 import annual_signals as signals, annual_http as http, annual_service as service, gate
from creeperman.d140.common import database, decode, wire
from d140_support import responses
from test_d140_year_http import fake
from test_d140_year_queue import planned


@pytest.mark.parametrize("status,headers,expected", [
    (503, {}, None),
    (503, {"Retry-After": "123"}, 123),
    (503, {"Retry-After": "invalid"}, 30),
    (503, {"RateLimit-Remaining": "0"}, 30),
    (429, {}, 30),
    (403, {}, 3600),
])
def test_wait_sources_and_legacy_samples(tmp_path, status, headers, expected):
    _, _, q, _ = planned(tmp_path)
    row = q.ready(1)[0]
    window, opened = fake(q, [(status, {**headers, "Set-Cookie": "private-data"}, b"")])
    before = window.clock()
    assert service.run_one(q, window, row, q.current(row)) == "pending"
    after = window.clock()
    with database(window.path, write=True) as db:
        value = signals.sample(db, after)
        meta = decode(db.execute("SELECT meta FROM annual_attempt").fetchone()[0])
        assert "private-data" not in str(meta)
        assert value["operations"] == value["reported"] == value["pairs"] == 1
        assert value["cdx"] == value["robots"] == 1 and value["charged"] == len(opened) == 2
        assert bool(value["advertised"]) == (expected == 123)
        assert value["unavailable"] == int(status == 503)
        assert value["local"] == int(expected is None)
        assert meta["hops"][-1]["status"] == status
        elapsed = meta["pressure"]["next_epoch"]-before
        if expected is None:
            assert meta["hops"][-1]["measured_recovery"]
            assert 0 < meta["pressure"]["recovery_s"] <= elapsed < 30
        else:
            assert elapsed >= expected and meta["pressure"]["applied_s"] == expected
        assert not signals.sample(db, after+301)["operations"]
        del meta["hops"], meta["pressure"]
        db.execute("UPDATE annual_attempt SET meta=?", (wire(meta),))
        old = signals.sample(db, after)
        assert old["charged"] == 2 and old["legacy"] == 1 and old["cdx"] == old["robots"] == 0


def test_robots_failure_does_not_count_cdx_and_api_failure_does_not_inherit_robots(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t1, t2 = q.ready(2)
    window, _ = fake(q, [])
    window.opener = responses((503, {}, b""))
    assert service.run_one(q, window, t1, q.current(t1)) == "pending"
    with database(window.path) as db:
        sample = signals.sample(db, window.clock())
        assert sample["robots"] == 1 and sample["cdx"] == 0
        assert sample["local"] == 0
        assert decode(db.execute("SELECT meta FROM annual_attempt").fetchone()[0])["pressure"]["applied_s"] == 30

    @contextmanager
    def refuse(url, agent, timeout):
        if url.endswith("robots.txt"):
            with responses((404, {}, b""))(url, agent, timeout) as r:
                yield r
        else:
            raise ConnectionRefusedError

    other = http.Window(tmp_path/"refused.sqlite", q.authority["id"], q.kind, "Creeperman", opener=refuse)
    assert service.run_one(q, other, t2, q.current(t2)) == "pending"
    with database(other.path) as db:
        sample = signals.sample(db, other.clock())
        assert sample["robots"] == sample["cdx"] == sample["refused"] == sample["unknown"] == 1
        meta = decode(db.execute("SELECT meta FROM annual_attempt").fetchone()[0])
        assert meta["hops"][0]["status"] == 404 and meta["http_status"] is None
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == http.MAX_CALLS


def test_one_contraction_per_concurrent_wave_with_late_explicit_hold():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(http.DDL)
    p = http.PROVIDER
    db.execute("INSERT INTO providers VALUES(?,?,0,100,100,NULL,0,0,0)", (p, wire(http.POLICY)))
    db.execute("INSERT INTO provider_feedback(provider,delay,duration) VALUES(?,4,8)", (p,))
    db.execute("INSERT INTO origin_windows(provider,width,peak,credit,granted,pressure) VALUES(?,8,8,0,4,0)", (p,))
    for attempt in "abcd":
        db.execute("INSERT INTO origin_grants VALUES(?,?,?)", (attempt,p,300))
    def finish(key, issued, end, status=503, **override):
        row = dict(provider=p, attempt_id=key, issued=issued, window=0, requests_max=1, bytes_max=1)
        cost = dict(requests=1, bytes=1, last_status=status, unknown=False, elapsed_ms=1000,
                    pace=dict(seconds=1., count=1, complete=True), **override)
        wave = signals.Wave(db, row, end)
        gate.reconcile(db, row, cost, end, p, wave=wave)
        return wave.signals["recovery_s"]
    assert finish("a", 1, 10) == 8
    assert finish("b", 2, 11, status=200) == 0
    assert finish("c", 3, 12, retry_after_s=90) == 0
    assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] == 102
    assert tuple(db.execute("SELECT width,pressure,credit FROM origin_windows").fetchone()) == (4,1,0)
    assert finish("d", 103, 109) == 16
    assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (2,2)
    assert db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 0
    db.close()
