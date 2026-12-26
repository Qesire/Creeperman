"""Autonomous discovery-to-Supply wakeups, with authenticated transfer semantics."""
import os
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")

from test_d140_source_transfer import setup
from creeperman.d140 import cli, supply
from creeperman.d140.common import database
from creeperman.d140.transport import RemoteError


@pytest.mark.parametrize("status,retry,expected", [(503, None, 1), (429, 19, 19)])
def test_reader_retries_only_the_missing_file_without_waiting_for_a_database_change(
        tmp_path, status, retry, expected):
    fleet, owner, files = setup(tmp_path)
    name = owner.tick()["feed"]
    calls = []

    class Reader:
        @contextmanager
        def source_reader(self, item):
            calls.append(item)
            if item.endswith(".receipt.json") and calls.count(item) < 3:
                raise RemoteError(status, retry)
            with files.reader(item) as response:
                yield response

    def start():
        return supply.Supply(fleet.central, tmp_path / "dest", low=2, high=3, isolation="offline_fixture",
                             periodical_pages=tmp_path / "pages", source_reader=Reader())

    feeder = start()
    with database(fleet.central.path) as db:
        db.execute("PRAGMA query_only=ON")
        first = feeder.tick()
        assert not first["created"] and not feeder.changed(db)
        assert len(calls) == 2
        if retry:
            feeder = start()
            assert not feeder.tick()["created"] and len(calls) == 2
        fleet.now += expected - .01
        assert not feeder.changed(db)
        # A busy sibling lane can call tick even while this transfer is cooling.
        assert not feeder.tick()["created"] and len(calls) == 2
        fleet.now += .02
        assert feeder.changed(db)
        assert not feeder.tick()["created"] and len(calls) == 3
        fleet.now += max(expected, 2) - .01
        assert not feeder.changed(db)
        fleet.now += .02
        assert feeder.changed(db)
        assert feeder.tick()["created"] == 1
        assert calls.count(name) == 1 and len(calls) == 5
        assert not feeder.changed(db) and not db.in_transaction
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
        assert not db.execute("SELECT 1 FROM transfer_wait").fetchone()
        fleet.now += 120
        assert not feeder.changed(db)


def test_local_demand_checks_back_off_and_never_shorten_provider_wait(tmp_path):
    fleet, owner, _ = setup(tmp_path)
    owner.tick()
    delays = [cli._delay("discover", owner.tick(), idle_turns=i) for i in range(9)]
    assert .5 <= delays[0] < .55 and 1 <= delays[1] < 1.1
    assert 40 <= delays[-1] <= 55
    assert cli._delay("discover", {"state": "provider_wait", "retry_after_s": 120}, idle_turns=0) >= 120
    assert cli._delay("discover", {"state": "buffered", "poll_after_s": 9}, idle_turns=0) >= 9
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


@pytest.mark.parametrize("rules,immediate", [
    (b"Allow: /", True), (b"Disallow: /", False), (b"Allow: /\nCrawl-delay: 8", False)])
def test_only_unpaced_permitted_page_resumes_after_robots(tmp_path, rules, immediate):
    from d140_support import responses
    from test_d140_discovery import factory

    fleet, owner, _ = factory(tmp_path, "pages", opener=responses(
        (200, {"Content-Type": "text/plain"}, b"User-agent: *\n" + rules + b"\n")))
    fleet.worker.tick()
    result = owner.tick()
    assert result["requested"] and not result["feed"]
    assert (cli._delay("discover", result) == 0) is immediate
    fleet.worker.tick(paused=True)
    assert owner.tick()["state"] == "no_online_capacity"
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


def test_group_wait_charged_to_deadline_but_not_execution_start(monkeypatch):
    from types import SimpleNamespace
    from creeperman.d140 import claim_groups, transport
    from creeperman.d140.common import uid

    a, b = (transport.Client("http://127.0.0.1", uid()) for _ in range(2))
    now = 1.0

    @contextmanager
    def request(*args):
        nonlocal now
        now += 2
        yield SimpleNamespace(length=2, read=lambda: b"{}",
                              getheader=lambda k, default=None: "102" if k == "D140-Epoch" else default)

    monkeypatch.setattr(transport, "time", SimpleNamespace(monotonic=lambda: now, perf_counter=lambda: now))
    monkeypatch.setattr(a, "_request", request)
    a._rpc(claim_groups.ROUTE, {}, peers=[b])
    now += .125
    for client in (a, b):
        assert client.server_time() == 104.125
        assert client.observation_time() == 102.125


def test_reported_before_start_does_not_pollute_queue_percentiles(tmp_path):
    from d140_support import Fleet
    from creeperman.d140.metrics import _ready_latencies

    fleet = Fleet(tmp_path)
    fleet.enqueue()
    assert fleet.worker.tick()["state"] == "complete"
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE attempts SET started_at=reported+1")
        stats = _ready_latencies(db)
        assert stats["clock_anomalies"] == 1 and stats["samples"] == 0 and stats["p95_ms"] is None


def test_discovery_through_download_with_separate_services_and_continuous_loops(tmp_path):
    from scripts.benchmark_d140_discovery_download import benchmark

    result = benchmark(tmp_path, count=2, size=4096)
    assert result["objects"] == 4 and result["verified_bytes"] == 4*4096
    assert 0 < result["last_body_s"] <= result["elapsed_s"]
    assert result["clock_anomalies"] == 0
    assert result["http"]["discovery_attempts"]["requests"] == 4
    assert result["http"]["attempts"]["requests"] == 8
    assert {k: lane["upstream_gets"] for k, lane in result["lanes"].items()} == {"library": 5, "ia": 7}
    for lane in result["lanes"].values():
        assert len(lane["stage_ms"]) == 9 and lane["objects"] == 2


def test_long_claim_does_not_extend_cache_or_shorten_absolute_retry_date():
    from email.utils import formatdate
    from creeperman.d140 import acquire, http_memory

    grant = {"source_url": "https://library.example.org/guide", "interval_s": 0, "expires_at": 200}
    cost = {}
    transfer = acquire.Acquisition({"grant": grant, "task_id": "guide"}, cost, lambda c: None, agent="test", timeout=1,
                                   clock=lambda: 105, observation_clock=lambda: 101)
    memory = http_memory.Memory()
    memory.remember(transfer, "https://library.example.org/robots.txt", None,
                    {"cache-control": "max-age=30"}, 200, b"rules", 104)
    assert cost["rules_saved"]["at"] == 101 and cost["rules_saved"]["until"] == 130
    memory.stage(transfer, {"cache-control": "max-age=30"}, b"{}")
    assert cost["metadata_saved"]["at"] == 101 and cost["metadata_saved"]["until"] == 131
    with pytest.raises(acquire.Stop):
        transfer._feedback(grant["source_url"], 429, {"retry-after": formatdate(180, usegmt=True)})
    assert cost["retry_after_s"] == 79


def test_unrecognized_processing_archive_fails_before_zip_read(tmp_path):
    from scripts.benchmark_d140_discovery_download import retained

    archive = tmp_path / "unknown.zip"
    archive.write_bytes(b"not a pinned payload")
    with pytest.raises(ValueError, match="unexpected private processing archive"):
        retained(archive)


@pytest.mark.skipif(not os.getenv("D140_DOWNLOAD_LISTS"), reason="private derivative lists not supplied")
def test_retained_derivatives_as_payloads_only(tmp_path):
    from scripts.benchmark_d140_discovery_download import benchmark, retained

    lists = retained(os.environ["D140_DOWNLOAD_LISTS"])
    assert len(lists) == 5 and len(set(lists)) == 5
    result = benchmark(tmp_path, count=5, size=65536, lists=lists)
    assert result["objects"] == 10 and result["verified_bytes"] == sum(map(len, lists)) + 5*65536
    assert result["retained_lists"] == 5 and result["clock_anomalies"] == 0
    assert result["http"]["attempts"]["requests"] == 17


def test_second_lane_announcement_wakes_buffered_supply_then_returns_to_idle_rate(monkeypatch):
    from types import SimpleNamespace

    now = 0.
    calls, waits = [], []

    def sleep(delay):
        nonlocal now
        waits.append(delay)
        now += delay

    def receive():
        calls.append(now)
        return {"state": "buffered", "shared": len(calls), "created": 1}

    args = SimpleNamespace(command="supply", continuous=True, pause_file=None,
                           stop_file=SimpleNamespace(exists=lambda: now >= 6))
    monkeypatch.setattr(cli, "_log", lambda _: None)
    monkeypatch.setattr(cli, "time", SimpleNamespace(time=lambda: now, monotonic=lambda: now, sleep=sleep))
    cli._run(receive, args, changed=lambda: len(calls) == 1 and now >= .51)
    assert len(calls) == 2 and .51 <= calls[1] <= .71
    assert waits[-1] == 1 and len(waits) < 25
