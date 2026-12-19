"""Task-level delay isolation with real SQLite leases and synthetic HTTP."""
from contextlib import closing

import pytest

from creeperman.source_hub import _checkpoint_interval
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_network import resolver
from test_source_queue import task


@pytest.fixture
def jobs(tmp_path):
    now = [1_000_000.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as q:
        for n in range(3):
            q.enqueue(task(source_url=f"https://data.example.org/{n}.cdxj"))
        gate = NetworkGate(None, q.path, require_lease=True, resolver=resolver, clock=lambda: now[0],
                           fetch=lambda url: (404, {}, b""))
        gate._save_robots("https://data.example.org", 404, b"", now[0], now[0] + 86400)
        def claim(worker):
            item = q.claim(worker, 1, ["cdxj"], "first")["items"][0]
            url = item["task"]["source_url"]
            gate.bind_source(item["token"], worker, url)
            return dict(token=item["token"], worker=worker, url=url)
        yield q, gate, now, claim("w1"), claim("w2")


def respond(gate, owner, name, status=None, headers=None, error=None):
    first = gate.permit(**owner, request_id=name)
    assert first["allowed"], first
    args = (first["permit_id"], owner["worker"], owner["token"], status, headers or {}, 0)
    assert not gate.record(*args, error=error)["idempotent"]
    assert gate.record(*args, error=error)["idempotent"]


@pytest.mark.parametrize("status,error", [(None, "TimeoutError"), (206, "IncompleteRead"),
                                          (408, None), (500, None), (502, None), (504, None)])
def test_job_delay_survives_reassignment_and_replay(jobs, status, error):
    q, gate, now, a, b = jobs
    respond(gate, a, "a", status, error=error)
    assert gate.permit(**a, request_id="a-next")["wait_seconds"] == 30
    respond(gate, b, "b", 200)
    job = q.db.execute("SELECT job FROM source_leases WHERE token=?", (a["token"],)).fetchone()[0]
    assert q._network_deadline(job, "data.example.org")[0] == now[0] + 30
    assert q._network_deadline("other", "data.example.org")[0] == 0
    with q.db:
        q.db.execute("UPDATE source_leases SET status='expired' WHERE token=?", (a["token"],))
        q.db.execute("INSERT INTO source_leases VALUES(?,?,?,?,?,NULL,'leased')",
                     ("replacement", job, "w3", now[0], now[0] + 600))
    moved = dict(token="replacement", worker="w3", url=a["url"])
    gate.bind_source("replacement", "w3", a["url"])
    assert gate.permit(**moved, request_id="moved")["wait_seconds"] == 30
    now[0] += 30
    respond(gate, moved, "moved", None, error="OSError")
    assert gate.permit(**moved, request_id="retry")["wait_seconds"] == 60
    now[0] += 60
    respond(gate, moved, "retry", 200)
    assert not q.db.execute("SELECT * FROM source_network_job_backoff").fetchall()


@pytest.mark.parametrize("status,headers,wait", [
    (429, {}, 30), (503, {}, 30), (401, {}, 3600), (403, {}, 3600),
    (408, {"Retry-After": "74"}, 74), (502, {"Retry-After": "90"}, 90),
    (200, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1000087"}, 87)])
def test_explicit_service_limits_preserved(jobs, status, headers, wait):
    q, gate, now, a, b = jobs
    respond(gate, a, "a", status, headers)
    assert gate.permit(**b, request_id="b")["wait_seconds"] == wait
    assert not q.db.execute("SELECT * FROM source_network_job_backoff").fetchall()


def test_transient_request_does_not_inflate_throttle(jobs):
    q, gate, now, a, b = jobs
    respond(gate, a, "a", None, error="TimeoutError")
    respond(gate, b, "b", 429)
    assert q._network_deadline("other", "data.example.org")[0] == now[0] + 30


def test_race_during_dns_cannot_grant(jobs, monkeypatch):
    q, gate, now, a, b = jobs
    def race(url):
        with q.db:
            q.db.execute("""INSERT INTO source_network_job_backoff
                SELECT job,'data.example.org',1,? FROM source_leases WHERE token=?""",
                (now[0]+34, a["token"]))
    monkeypatch.setattr(gate, "_dns", race)
    assert gate.permit(**a, request_id="race")["wait_seconds"] == 34
    assert q.db.execute("SELECT count(*) FROM source_network_grants").fetchone()[0] == 0


def test_passive_checkpoint_delta_rewind_partial_and_busy():
    assert _checkpoint_interval(5, 0, 0, 15000, 15000, None) == (5, 15000, 15000)
    assert _checkpoint_interval(5, 0, 0, 15200, 15200, 15000) == (20, 200, 15200)
    assert _checkpoint_interval(5, 0, 0, 500, 500, 15200)[1:] == (500, 500)
    assert _checkpoint_interval(5, 0, 0, 500, 300, 250) == (7.5, 250, 300)
    assert _checkpoint_interval(5, 0, 1, -1, -1, 300) == (7.5, None, 300)
    assert _checkpoint_interval(5, 0, 0, 500, 500, 300)[1] == 200
    assert _checkpoint_interval(5, 0, 0, 500, 500, 500)[1] == 500


def test_upgrade_v8_preserves_prior_host_hold_and_lease(jobs):
    q, gate, now, a, b = jobs
    with q.db:
        q.db.execute("DROP TABLE source_network_job_backoff")
        q.db.execute("UPDATE creeperman_schema_versions SET version='8' WHERE name='source-network'")
        q.db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES('data.example.org',?)",
                     (now[0] + 75,))
    assert q._network_deadline("old", "data.example.org")[0] == now[0] + 75
    new = NetworkGate(None, q.path, require_lease=True, resolver=resolver, clock=lambda: now[0])
    assert new.permit(**a, request_id="upgraded")["wait_seconds"] == 75
    assert q.db.execute("SELECT count(*) FROM source_network_job_backoff").fetchone()[0] == 0


def test_task_backoff_is_not_mirrored_to_page_clock(jobs, tmp_path):
    from creeperman.sqlite_runtime import connect
    q, gate, now, a, b = jobs
    path = tmp_path / "frontier.sqlite3"
    with closing(connect(path)) as db:
        gate = NetworkGate(path, q.path, require_lease=True, resolver=resolver, clock=lambda: now[0])
        respond(gate, a, "timeout", None, error="ConnectionResetError")
        assert db.execute("SELECT next_epoch FROM source_http_clocks WHERE host='data.example.org'").fetchone()[0] <= now[0]
        respond(gate, b, "overload", 503, {"Retry-After": "120"})
        assert db.execute("SELECT next_epoch FROM source_http_clocks WHERE host='data.example.org'").fetchone()[0] == now[0] + 120
