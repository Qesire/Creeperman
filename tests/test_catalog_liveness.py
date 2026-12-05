"""Measured admission deadlines, with isolated ledgers and synthetic HTTP."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from threading import Event
from types import SimpleNamespace

import pytest

from creeperman import catalog_relevance, source_frontier, source_http_clock, source_watch
from creeperman.source_frontier import Frontier, SCHEMA, spec
from creeperman.source_watch import CatalogDispatcher, tick


T = 1827504000.0


@pytest.fixture
def clock(monkeypatch):
    now = [T]
    monkeypatch.setattr(source_frontier.time, "time", lambda: now[0])
    monkeypatch.setattr(source_frontier, "utc", lambda: datetime.fromtimestamp(now[0], timezone.utc).isoformat())
    return now


def enqueue(frontier, provider="zenodo", key="100"):
    with frontier.db:
        task = spec(provider, "detail", key)
        configured = [json.loads(row[0]) for row in frontier.db.execute("SELECT spec FROM source_catalog_seeds")]
        catalog_relevance.register_seeds(frontier.db, {"schema": SCHEMA, "seeds": [*configured, task]})
        frontier.enqueue(task, "synthetic-catalog", 0, 20, "fixture", "configured public seed")


def response(url):
    key = url.rsplit("/", 1)[-1]
    if "archive.org" in url:
        return 200, {}, json.dumps({"metadata": {"identifier": key}, "files": []}).encode()
    # This fixture isolates pacing; named missing collections are covered by
    # query-planner tests and would legitimately enqueue another provider.
    return 200, {}, json.dumps({"id": int(key), "metadata": {"title": "Web archive"}, "files": []}).encode()


def turn(frontier, dispatcher, clock):
    return tick(frontier, {}, ["zenodo", "ia"], detail_providers=["zenodo", "ia"],
        daily_budget=None, interval=0, refresh=timedelta(days=7), scan_limit=10,
        fetch=dispatcher.fetch, nonblocking=True, dispatcher=dispatcher,
        now=datetime.fromtimestamp(clock[0], timezone.utc))


def test_shared_clock_denial_exposes_its_deadline_on_the_first_turn(tmp_path, clock):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        source_http_clock.install(frontier.db)
        enqueue(frontier)
        source_http_clock.reserve(frontier.db, "https://zenodo.org/files/other.tar.gz", 3, now=T)
        calls = []
        def fetch(url):
            calls.append(url)
            return response(url)
        with closing(CatalogDispatcher(frontier, fetch, ["zenodo", "ia"])) as dispatcher:
            clock[0] = T + 1
            waiting = turn(frontier, dispatcher, clock)
            assert waiting["attempted"] == 0 and waiting["idle_reason"] == "provider_wait"
            assert waiting["next_provider_at"] == T + 3
            assert any(row["reason"] == "shared_host_clock" and row["next_epoch"] == T + 3
                       for row in waiting["catalog_admission_waits"])
            # A replaceable pacing prediction must not become a hard cooldown.
            assert frontier.db.execute("SELECT count(*) FROM cooldown").fetchone()[0] == 0
            clock[0] = T + 3
            ready = turn(frontier, dispatcher, clock)
            assert ready["attempted"] == ready["parsed_responses"] == len(calls) == 1


def test_new_rate_observation_can_relax_a_prior_catalog_pacing_wait(tmp_path, clock):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        source_http_clock.install(frontier.db)
        enqueue(frontier)
        source_http_clock.reserve(frontier.db, "https://zenodo.org/files/other.tar.gz", 0, now=T)
        source_http_clock.observe(frontier.db, "zenodo.org", 10, observed_at=T)
        with closing(CatalogDispatcher(frontier, response, ["zenodo", "ia"])) as dispatcher:
            clock[0] = T + 1
            waiting = turn(frontier, dispatcher, clock)
            assert waiting["attempted"] == 0
            source_http_clock.observe(frontier.db, "zenodo.org", 1, observed_at=clock[0])
            ready = turn(frontier, dispatcher, clock)
            assert ready["attempted"] == ready["parsed_responses"] == 1


def test_actual_retry_after_survives_rate_relaxation_and_another_provider_can_progress(tmp_path, clock):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        source_http_clock.install(frontier.db)
        enqueue(frontier)
        enqueue(frontier, key="200")
        calls = []
        def fetch(url):
            calls.append(url)
            return (429, {"retry-after": "20"}, b"synthetic rate limit") if "zenodo.org" in url else response(url)
        with closing(CatalogDispatcher(frontier, fetch, ["zenodo", "ia"])) as dispatcher:
            first = turn(frontier, dispatcher, clock)
            assert first["attempted"] == 1 and first["blocked_providers"] == ["zenodo"]
            source_http_clock.observe(frontier.db, "zenodo.org", .01, observed_at=T + 1)
            clock[0] = T + 1
            enqueue(frontier, "ia", "synthetic-independent")
            independent = turn(frontier, dispatcher, clock)
            assert independent["attempted"] == independent["parsed_responses"] == 1
            waiting = turn(frontier, dispatcher, clock)
            assert waiting["attempted"] == 0
            assert waiting["next_provider_at"] == T + 20
            assert any(row["reason"] == "provider_cooldown" and row["next_epoch"] == T + 20
                       for row in waiting["catalog_admission_waits"])
            assert len(calls) == 2


def test_wake_deadline_uses_all_constraints_on_the_same_provider(tmp_path, clock):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        enqueue(frontier)
        frontier.run(providers=["zenodo"], limit=1, interval=0, fetch=response)
        enqueue(frontier, key="200")
        with frontier.db:
            frontier.db.execute("INSERT INTO catalog_rate VALUES('zenodo','detail',12,'synthetic provider contract')")
            frontier.db.execute("INSERT INTO cooldown VALUES('zenodo',?)", (T + 20,))
        with closing(CatalogDispatcher(frontier, response, ["zenodo", "ia"])) as dispatcher:
            clock[0] = T + 1
            waiting = turn(frontier, dispatcher, clock)
            assert waiting["attempted"] == 0 and waiting["next_provider_at"] == T + 20


def test_due_retry_can_wake_before_another_queued_providers_long_cooldown(tmp_path, clock):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        enqueue(frontier, "ia", "synthetic-interrupted")
        def failed(url):
            raise OSError("synthetic transport interruption")
        frontier.run(providers=["ia"], limit=1, interval=0, fetch=failed)
        retry_due = frontier.db.execute("SELECT next_epoch FROM catalog_retries").fetchone()[0]
        enqueue(frontier)
        with frontier.db:
            frontier.db.execute("INSERT INTO cooldown VALUES('zenodo',?)", (T + 120,))
        with closing(CatalogDispatcher(frontier, response, ["zenodo", "ia"])) as dispatcher:
            clock[0] = T + 1
            waiting = turn(frontier, dispatcher, clock)
            assert waiting["attempted"] == 0 and waiting["idle_reason"] == "provider_wait"
            assert waiting["next_provider_at"] == retry_due < T + 120


def test_follow_wakes_when_another_connection_relaxes_the_shared_clock(tmp_path, clock, monkeypatch):
    path = tmp_path / "source.sqlite"
    seeds = {"schema": SCHEMA, "seeds": [{"provider": "zenodo", "action": "detail",
             "family": "synthetic-catalog", "key": "100"}]}
    seed_path = tmp_path / "seeds.json"
    seed_path.write_text(json.dumps(seeds))
    with closing(Frontier(path)) as frontier:
        source_watch.initialize(frontier, seeds, ["zenodo"], ["zenodo"])
        source_http_clock.install(frontier.db)
        source_http_clock.reserve(frontier.db, "https://zenodo.org/files/other.tar.gz", 0, now=T)
        source_http_clock.observe(frontier.db, "zenodo.org", 30, observed_at=T)

    class Stop:
        stopped = False
        changed = False
        def is_set(self):
            return self.stopped
        def wait(self, seconds):
            clock[0] += seconds
            assert clock[0] <= T + 65, "fixture failed to make progress after its original deadline"
            if not self.changed:
                self.changed = True
                with closing(Frontier(path)) as other:
                    source_http_clock.observe(other.db, "zenodo.org", .5, observed_at=clock[0])
            return self.stopped

    stop, requests = Stop(), []
    def fetch(url):
        requests.append((clock[0], url))
        stop.stopped = True
        return response(url)
    monkeypatch.setattr(source_watch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(source_watch, "http_fetcher", lambda *args, **kwargs: fetch)
    original_tick = source_watch.tick
    monkeypatch.setattr(source_watch, "tick", lambda *args, **kwargs: original_tick(
        *args, **kwargs, now=datetime.fromtimestamp(clock[0], timezone.utc)))
    options = SimpleNamespace(db=path, seeds=seed_path, providers=["zenodo"], detail_providers=["zenodo"],
        daily_budget=None, interval=0, refresh_hours=168, idle_seconds=60, backfill_limit=10,
        follow=True, user_agent="Synthetic-Catalog-Fixture", stop_file=None, heartbeat=None,
        reviewed_decisions=None, reviewed_store=None, reviewed_authority=None, reviewed_catalog=None, reviewed_limit=None)
    reports = []
    source_watch.run_watch(options, stop=stop, report=reports.append)
    assert stop.changed and len(requests) == 1
    assert requests[0][0] < T + 2, "a relaxed shared rate must wake the follower before its old 30s deadline"
    assert sum(report["parsed_responses"] for report in reports) == 1


@pytest.mark.parametrize("budget", [0, None])
def test_unrelated_shared_db_writes_cannot_spin_idle_catalog_ticks(tmp_path, clock, monkeypatch, budget):
    path = tmp_path / "source.sqlite"
    seeds = {"schema": SCHEMA, "seeds": [{"provider": "zenodo", "action": "detail",
             "family": "synthetic-catalog", "key": "100"}]}
    seed_path = tmp_path / "seeds.json"
    seed_path.write_text(json.dumps(seeds))
    with closing(Frontier(path)) as frontier:
        source_watch.initialize(frontier, seeds, ["zenodo"], ["zenodo"])
        with frontier.db:
            frontier.db.execute("INSERT INTO cooldown VALUES('zenodo',?)", (T + 120,))

    class Stop:
        stopped = False
        waits = 0
        def is_set(self):
            return self.stopped
        def wait(self, seconds):
            self.waits += 1
            clock[0] += seconds
            self.stopped = self.waits == 4
            return self.stopped

    stop, reports = Stop(), []
    def report(result):
        reports.append(result)
        # A different component can commit metrics or metadata during every
        # turn even when no catalog work is ready or acquisition is paused.
        with closing(Frontier(path)) as other, other.db:
            other.db.execute("INSERT OR REPLACE INTO settings VALUES('synthetic-peer-write',?)", (str(len(reports)),))
        if len(reports) == 10:  # Bound the old zero-wait failure deterministically.
            stop.stopped = True

    def never(url):
        raise AssertionError("cooldown and pause cannot issue a request")
    monkeypatch.setattr(source_watch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(source_watch, "http_fetcher", lambda *args, **kwargs: never)
    original_tick = source_watch.tick
    monkeypatch.setattr(source_watch, "tick", lambda *args, **kwargs: original_tick(
        *args, **kwargs, now=datetime.fromtimestamp(clock[0], timezone.utc)))
    options = SimpleNamespace(db=path, seeds=seed_path, providers=["zenodo"], detail_providers=["zenodo"],
        daily_budget=budget, interval=0, refresh_hours=168, idle_seconds=60, backfill_limit=10,
        follow=True, user_agent="Synthetic-Catalog-Fixture", stop_file=None, heartbeat=None,
        reviewed_decisions=None, reviewed_store=None, reviewed_authority=None, reviewed_catalog=None, reviewed_limit=None)
    source_watch.run_watch(options, stop=stop, report=report)
    assert stop.waits == 4
    assert len(reports) == (1 if budget == 0 else 4)
    assert all(not report["attempted"] for report in reports)


@pytest.mark.parametrize("first_status", [200, 404])
def test_follow_refills_after_a_completion_only_turn_without_idle_sleep(tmp_path, clock, monkeypatch, first_status):
    seed_path = tmp_path / "seeds.json"
    seed_path.write_text(json.dumps({"schema": SCHEMA, "seeds": [
        {"provider": "ia", "action": "detail", "family": "synthetic-catalog", "key": key}
        for key in ("synthetic-first", "synthetic-second")]}))
    entered, release = Event(), Event()
    requests, reports, waits = [], [], []
    real_wait = source_watch.wait

    class Stop:
        stopped = False
        def is_set(self):
            return self.stopped
        def wait(self, seconds):
            clock[0] += seconds
            assert clock[0] <= T + 65, "fixture did not refill its ready provider"
            return self.stopped

    stop = Stop()
    def fetch(url):
        requests.append((clock[0], url))
        if len(requests) == 1:
            entered.set()
            assert release.wait(5), "the coordinator must release its pending response"
            if first_status != 200:
                return first_status, {}, b"synthetic missing catalog record"
        else:
            stop.stopped = True
        return response(url)

    def wait(futures, *, timeout, return_when):
        waits.append(True)
        if len(waits) == 1:
            assert entered.wait(5)
            return set(), set(futures)  # Model the first bounded pump wait expiring.
        release.set()
        return real_wait(futures, timeout=5, return_when=return_when)

    monkeypatch.setattr(source_watch, "wait", wait)
    monkeypatch.setattr(source_watch.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(source_watch, "http_fetcher", lambda *args, **kwargs: fetch)
    original_tick = source_watch.tick
    monkeypatch.setattr(source_watch, "tick", lambda *args, **kwargs: original_tick(
        *args, **kwargs, now=datetime.fromtimestamp(clock[0], timezone.utc)))
    options = SimpleNamespace(db=tmp_path / "source.sqlite", seeds=seed_path, providers=["ia"], detail_providers=["ia"],
        daily_budget=None, interval=0, refresh_hours=168, idle_seconds=60, backfill_limit=10,
        follow=True, user_agent="Synthetic-Catalog-Fixture", stop_file=None, heartbeat=None,
        reviewed_decisions=None, reviewed_store=None, reviewed_authority=None, reviewed_catalog=None, reviewed_limit=None)
    try:
        source_watch.run_watch(options, stop=stop, report=reports.append)
    finally:
        release.set()
    assert len(requests) == 2
    assert requests[1][0] - requests[0][0] < 1, "a completed request must refill before the 60s idle interval"
    assert any(report["attempted"] == 0 and report["completed_responses"] == 1 for report in reports)
