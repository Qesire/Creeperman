"""Isolated lease, first-hop and startup ordering tests. Never contact a provider."""
from contextlib import closing
import hashlib
import json
import threading
import time

import pytest

from creeperman import source_http_clock, source_hub as hub
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from test_source_hub import request, TOKEN
from test_source_queue import task


URL = task()["source_url"]


def cooling(q, until):
    with q.db:
        q.db.execute("""INSERT INTO source_network_hosts(host,next_epoch) VALUES('data.example.org',?)
            ON CONFLICT(host) DO UPDATE SET next_epoch=excluded.next_epoch""", (until,))


def claim(q, pull="initial", worker="one"):
    return q.claim(worker, 3, ["cdxj"], pull, storage={"available_bytes": 1 << 30})


def bound(q, clock):
    q.enqueue(task())
    item, = claim(q)["items"]
    gate = NetworkGate(None, q.path, clock=clock, require_lease=True)
    gate.bind_source(item["token"], "one", URL)
    return item["token"], gate


def reserve(gate, token, kind="source"):
    return gate._reserve(URL, token, "one", kind, 0, request_id="intent" if kind == "source" else None)


def test_first_hop_cooldown_skips_only_uncached_downloads(tmp_path):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as q:
        NetworkGate(None, q.path, clock=q.clock, require_lease=True)
        cooling(q, 211.)
        one, _ = q.enqueue(task())
        other, _ = q.enqueue(task(source_url="https://else.example.org/second.cdxj", source_id="else"))
        reply = claim(q)
        assert [x["id"] for x in reply["items"]] == [other]
        assert reply["storage"]["download_cooldown_skipped"] == 1
        assert tuple(q.db.execute("SELECT attempts,available FROM source_jobs WHERE id=?", (one,)).fetchone()) == (0, 211.)
        now[0] = 211.
        assert claim(q, "due")["items"][0]["id"] == one


def test_first_grant_cannot_resurrect_waiter_after_renew_drops_it(tmp_path):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as q:
        token, gate = bound(q, q.clock)
        cooling(q, 250.)
        reply, = q.renew("one", [token])["items"]
        assert reply == {"token": token, "status": "stale", "reason": "upstream_cooldown", "next_epoch": 250.}
        assert not claim(q)["items"]
        assert q.renew("one", [token])["items"][0]["status"] == "stale"
        assert q.fail("one", token, "late", 800)["status"] == "stale"
        cooling(q, 333.)
        now[0] = 250.
        assert not claim(q, "later")["items"]
        assert tuple(q.db.execute("SELECT state,available,attempts FROM source_jobs").fetchone()) == ("queued", 333., 1)
        now[0] = 333.
        new, = claim(q, "new", "two")["items"]
        assert new["token"] != token
        for kind in ("source", "robots"):
            assert reserve(gate, token, kind)["reason"] == "source_lease_expired"
        assert not q.db.execute("SELECT 1 FROM source_network_grants").fetchall()
        assert q.renew("two", [new["token"]])["items"][0]["status"] == "renewed"
        gate.bind_source(new["token"], "two", URL)
        cooling(q, 500.)
        assert q.renew("two", [new["token"]])["items"][0]["next_epoch"] == 500.
        now[0] = 500.
        cooling(q, 601.)
        assert not claim(q, "even-later")["items"]
        assert q.db.execute("SELECT available FROM source_jobs").fetchone()[0] == 601.


@pytest.mark.parametrize("exclude", ["unbound", "pending", "completed", "cache", "short", "retry"])
def test_renew_keeps_ambiguous_or_committed_work(tmp_path, exclude):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as q:
        token, gate = bound(q, q.clock)
        if exclude in ("pending", "completed"):
            granted = reserve(gate, token)
            assert granted["allowed"]
            if exclude == "completed":
                gate.record(granted["permit_id"], "one", token, 200, {}, 1, hashlib.sha256(b"x").hexdigest())
        with q.db:
            if exclude == "cache":
                q.db.execute("INSERT INTO source_cache_jobs SELECT id,? FROM source_jobs", ("0" * 64,))
            if exclude == "unbound":
                q.db.execute("DELETE FROM source_network_bindings")
            if exclude == "retry":
                q.db.execute("UPDATE source_jobs SET attempts=2")
        cooling(q, 115. if exclude == "short" else 400.)
        assert q.renew("one", [token])["items"][0]["status"] == "renewed"
        if exclude == "completed":
            now[0] = 501.
            assert reserve(gate, token)["completed"]


def test_lease_crosses_deadline_during_shared_clock(tmp_path, monkeypatch):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0], lease_seconds=5)) as q:
        token, gate = bound(q, q.clock)
        def blocked(*a, **kw):
            now[0] = 105.
            return 0
        monkeypatch.setattr(source_http_clock, "reserve_path", blocked)
        assert reserve(gate, token)["reason"] == "source_lease_expired"
        assert not q.db.execute("SELECT 1 FROM source_network_grants").fetchall()


def test_slow_admission_does_not_spend_a_lease(tmp_path, monkeypatch):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0], lease_seconds=5)) as q:
        q.enqueue(task())
        admission = q.admission
        def slow(*a, **kw):
            now[0] = 110.
            return admission(*a, **kw)
        monkeypatch.setattr(q, "admission", slow)
        item, = claim(q)["items"]
        assert item["lease_until"] == 115.


def test_heartbeat_needs_both_live_loops_and_clears_terminal_readiness(tmp_path):
    path = tmp_path / "pulse"
    with hub.open_server(None, tmp_path / "hub", TOKEN, port=0) as server:
        server._monitor_limit = 30
        beat = hub._HubHeartbeat(path, server)
        def phase():
            beat._write()
            value = json.loads(path.read_bytes())
            assert value["ready"] == (value["phase"] == "ready")
            return value["phase"]
        beat.update(activity_observed_epoch=time.time(), phase="ready", ready=True)
        assert phase() == "starting"
        server.service_actions()
        assert phase() == "ready"
        server._sample = (time.monotonic() - 31, True)
        assert phase() == "degraded"
        beat.update(activity_observed_epoch=time.time(), phase="degraded", ready=False)
        assert phase() == "degraded"
        beat.update(activity_observed_epoch=time.time(), phase="ready", ready=True)
        assert phase() == "ready"
        server._loop_tick -= 31
        assert phase() == "degraded"
        server.draining.set()
        assert phase() == "draining"
        beat.__exit__(None, None, None)
        assert phase() == "stopped"


def test_boot_barrier_blocks_new_claims_but_keeps_renewals_and_stop(tmp_path, monkeypatch):
    release, entered = threading.Event(), threading.Event()
    stop = tmp_path / "stop"
    with hub.open_server(None, tmp_path / "hub", TOKEN, port=0) as server:
        with server.queue() as q:
            q.enqueue(task())
            job, = claim(q)["items"]
        original = server.activity
        def slow(**kw):
            if not kw.get("include_metrics", True):
                entered.set()
                release.wait(10)
            return original(**kw)
        monkeypatch.setattr(server, "activity", slow)
        with hub.lifecycle(server, tmp_path / "hb", stop, intake_seconds=.1):
            loop = threading.Thread(target=server.serve_forever, args=(.02,))
            loop.start()
            try:
                assert entered.wait(3)
                body = {"worker": "two", "formats": ["cdxj"], "count": 1, "pull_id": "at-boot"}
                for route in ("claim", "claim-custody"):
                    code, headers, _ = request(server, "POST", "/v1/" + route, body)
                    assert code == 503 and headers["Retry-After"] == "1"
                assert not json.loads(request(server, "GET", "/v1/status")[2])["ready"]
                renewed = request(server, "POST", "/v1/renew", {"worker": "one", "tokens": [job["token"]]})
                assert json.loads(renewed[2])["items"][0]["status"] == "renewed"
                with server.queue() as q:
                    assert not q.db.execute("SELECT 1 FROM source_pulls WHERE worker='two'").fetchone()
                release.set()
                deadline = time.monotonic() + 5
                while not server.readiness()["ready"] and time.monotonic() < deadline:
                    time.sleep(.01)
                assert request(server, "POST", "/v1/claim", body)[0] == 200
                stop.touch()
                loop.join(3)
                assert not loop.is_alive()
            finally:
                release.set()
                if loop.is_alive():
                    server.shutdown()
                    loop.join(5)
        assert not json.loads((tmp_path / "hb").read_bytes())["ready"]


def test_preflight_rejects_stop_bad_auth_and_second_owner_before_ledger(tmp_path):
    db, state, token, stop = [tmp_path / k for k in ("source.db", "state", "secret", "stop")]
    args = ["--source-db", str(db), "--state", str(state), "--token-file", str(token),
            "--stop-file", str(stop), "--port", "0"]
    stop.touch()
    hub.main(args)
    assert not state.exists() and not db.exists()
    stop.unlink()
    token.write_text("short")
    with pytest.raises(ValueError):
        hub.main(args)
    assert not state.exists() and not db.exists()
    token.write_text(TOKEN)
    with collector_lock(state / "source-hub-owner"), pytest.raises(CollectorBusy):
        hub.main(args)
    assert not db.exists()
