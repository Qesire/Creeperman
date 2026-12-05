"""Isolated provider coordination; fixture throughput is not production yield."""
from contextlib import closing
from datetime import timedelta
import json
from threading import Event, get_ident
from urllib.parse import unquote

from creeperman import catalog_flow, catalog_relevance, source_frontier
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, SCHEMA, digest, spec
from creeperman.source_watch import CatalogDispatcher, ServiceHeartbeat, tick


def queue(frontier, provider, key, *, reason="configured public seed", parent="seed:fixture"):
    # These transport fixtures explicitly authorize each concrete source lookup.
    # Its recorded discovery edge still tests intent attribution independently.
    with frontier.db:
        task = spec(provider, "detail", key)
        configured = [json.loads(row[0]) for row in frontier.db.execute("SELECT spec FROM source_catalog_seeds")]
        catalog_relevance.register_seeds(frontier.db, {"schema": SCHEMA, "seeds": [*configured, task]})
        return frontier.enqueue(task, "fixture", 1, 20, parent, reason)


def legacy_queue(frontier, provider, key, *, reason, parent="seed:fixture"):
    """Persist a pre-admission task for the old-intent migration regression."""
    task = spec(provider, "detail", key)
    identity = digest(task)
    with frontier.db:
        frontier.db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?,?,'queued',?)",
            (identity, provider, "detail", canonical(task).decode(), "fixture", 1, 20, 1))
        frontier.db.execute("INSERT INTO edges VALUES(?,?,?)", (parent, identity, reason))
    return identity


def response(url):
    key = unquote(url.rsplit("/", 1)[-1])
    if "archive.org" in url:
        return 200, {}, json.dumps({"metadata": {"identifier": key}, "files": []}).encode()
    doi = unquote(url.split("/dois/", 1)[1])
    return 200, {}, json.dumps({"data": {"id": doi, "attributes": {"doi": doi}}}).encode()


def turn(frontier, dispatcher, *, budget=None):
    return tick(frontier, {}, ["ia", "datacite"], daily_budget=budget, interval=0,
        refresh=timedelta(days=7), scan_limit=10, fetch=dispatcher.fetch,
        nonblocking=True, detail_providers=["ia", "datacite"], dispatcher=dispatcher)


def test_fast_provider_refills_while_other_provider_http_remains_open(tmp_path):
    slow_entered, release_slow = Event(), Event()
    coordinator = get_ident()
    requests = []
    def fetch(url):
        assert get_ident() != coordinator
        requests.append(url)
        if "archive.org" in url:
            slow_entered.set()
            assert release_slow.wait(8), "the test must release its slow provider"
        else:
            assert slow_entered.wait(5)
        return response(url)
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        slow_id = queue(frontier, "ia", "slow", reason="Crossref reference")
        for number in range(3):
            queue(frontier, "datacite", "10.1234/fast" + str(number))
        dispatcher = CatalogDispatcher(frontier, fetch, ["ia", "datacite"])
        try:
            for number in range(3):
                outcome = turn(frontier, dispatcher)
                assert outcome["parsed_responses"] == 1
                assert outcome["http_in_flight_count"] == 1
                assert outcome["in_flight_providers"] == ["ia"]
                assert not release_slow.is_set()
                assert frontier.db.execute("SELECT count(*) FROM attempts WHERE status='parsed'").fetchone()[0] == number + 1
                assert outcome["queue_kind"] == "catalog_metadata"
                assert outcome["eligible_queued_unit"] == "catalog_http_operation"
            assert len(requests) == 4
            queue(frontier, "ia", "slow", reason="configured public seed")
            assert frontier.db.execute("SELECT intent FROM catalog_task_intents WHERE task_id=?", (slow_id,)).fetchone()[0] == "source_locator"
        finally:
            release_slow.set()
            dispatcher.close()
        assert dict(frontier.db.execute("SELECT status,count(*) FROM attempts GROUP BY status")) == {"parsed": 4}
        totals = catalog_flow.snapshot(frontier.db)
        assert sum(row["completed_requests"] for row in totals["by_provider_action_intent"]) == 4
        assert next(row for row in totals["by_provider_action_intent"] if row["provider"] == "ia")["intent"] == "bibliographic"


def test_started_parallel_requests_reserve_finite_budget_before_completion(tmp_path):
    entered, release = Event(), Event()
    def fetch(url):
        if "archive.org" in url:
            entered.set()
            assert release.wait(8)
        else:
            assert entered.wait(5)
        return response(url)
    with closing(Frontier(tmp_path / "budget.sqlite")) as frontier:
        queue(frontier, "ia", "slow")
        for number in range(3):
            queue(frontier, "datacite", "10.1234/fast" + str(number))
        dispatcher = CatalogDispatcher(frontier, fetch, ["ia", "datacite"])
        try:
            outcome = turn(frontier, dispatcher, budget=2)
            assert outcome["attempted"] == outcome["requests_today"] == 2
            assert outcome["http_in_flight_count"] == 1
            assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2
            release.set()
            dispatcher.close()
        finally:
            release.set()
            dispatcher.close()
        with closing(CatalogDispatcher(frontier, fetch, ["ia", "datacite"])) as second:
            outcome = turn(frontier, second, budget=2)
        assert outcome["attempted"] == 0 and outcome["idle_reason"] == "budget_exhausted"
        assert outcome["eligible_queued"] == 2


def test_retry_after_commits_before_provider_can_be_refilled(tmp_path):
    requests = []
    def fetch(url):
        requests.append(url)
        if "datacite" in url:
            return 429, {"retry-after": "600"}, b"retry later"
        return response(url)
    with closing(Frontier(tmp_path / "cooldown.sqlite")) as frontier:
        queue(frontier, "datacite", "10.1234/first")
        queue(frontier, "datacite", "10.1234/next")
        dispatcher = CatalogDispatcher(frontier, fetch, ["ia", "datacite"])
        try:
            first = turn(frontier, dispatcher)
            assert first["attempted"] == 1 and first["blocked_providers"] == ["datacite"]
            queue(frontier, "ia", "independent")
            other = turn(frontier, dispatcher)
            assert other["attempted"] == other["parsed_responses"] == 1
            waiting = turn(frontier, dispatcher)
            assert waiting["attempted"] == 0 and waiting["idle_reason"] == "provider_wait"
            assert len(requests) == 2
            retry = frontier.db.execute("SELECT next_epoch FROM catalog_retries").fetchone()[0]
            cooldown = frontier.db.execute("SELECT until_epoch FROM cooldown WHERE provider='datacite'").fetchone()[0]
            assert retry >= cooldown
        finally:
            dispatcher.close()


def test_heartbeat_counts_multiple_fetches_until_last_one_finishes():
    heartbeat = ServiceHeartbeat(None, "test")
    first, second = Event(), Event()
    release = Event()
    from concurrent.futures import ThreadPoolExecutor
    def fetch(url):
        if url == "first":
            first.set()
            assert release.wait(5)
        else:
            assert first.wait(5)
            second.set()
        return 200, {}, b""
    with ThreadPoolExecutor(max_workers=2) as executor:
        wrapped = heartbeat.wrap_fetch(fetch)
        slow = executor.submit(wrapped, "first")
        fast = executor.submit(wrapped, "second")
        try:
            assert second.wait(5)
            fast.result()
            heartbeat.report({"work_state": "provider_wait"})
            assert heartbeat.state["http_in_flight_count"] == 1
            assert heartbeat.state["work_active"] and heartbeat.state["http_in_flight"]
        finally:
            release.set()
        slow.result()
    assert heartbeat.state["http_in_flight_count"] == 0


def test_retained_edge_migration_preserves_unknown_and_inherits_doi_route(tmp_path):
    path = tmp_path / "legacy.sqlite"
    with closing(Frontier(path)) as frontier:
        reference = legacy_queue(frontier, "doi", "10.1234/reference", reason="Crossref reference", parent="old-paper")
        routed = legacy_queue(frontier, "crossref", "10.1234/reference", reason="DOI registration agency response", parent=reference)
        unknown = legacy_queue(frontier, "doi", "10.1234/unknown", reason="older unclassified operation")
        with frontier.db:
            frontier.db.execute("DELETE FROM catalog_task_intents")
            frontier.db.execute("DELETE FROM catalog_flow_meta")
    with closing(Frontier(path)) as frontier:
        intents = dict(frontier.db.execute("SELECT task_id,intent FROM catalog_task_intents"))
        assert intents[reference] == intents[routed] == "bibliographic"
        assert intents[unknown] == "unknown"
        assert dict(frontier.db.execute("SELECT state,count(*) FROM tasks GROUP BY state")) == {"queued": 3}
        assert catalog_flow.snapshot(frontier.db)["by_provider_action_intent"] == []
        queue(frontier, "crossref", "10.1234/reference", reason="configured public seed")
        assert frontier.db.execute("SELECT intent FROM catalog_task_intents WHERE task_id=?", (routed,)).fetchone()[0] == "source_locator"


def test_source_routes_are_prioritized_but_authorized_bibliographic_route_gets_exploration(tmp_path):
    with closing(Frontier(tmp_path / "lanes.sqlite")) as frontier:
        old = queue(frontier, "crossref", "10.1234/old-reference", reason="Crossref reference")
        for number in range(8):
            queue(frontier, "crossref", "10.1234/source" + str(number))
        seen = []
        def fetch(url):
            doi = unquote(url.split("/works/", 1)[1])
            seen.append(doi)
            return 200, {}, json.dumps({"message": {"DOI": doi, "reference": []}}).encode()
        result = frontier.run(providers=["crossref"], limit=5, interval=0, fetch=fetch)
        assert result["attempted_this_run"] == 5
        assert all("/source" in doi for doi in seen[:4])
        assert seen[4] == "10.1234/old-reference"
        assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (old,)).fetchone()[0] == "parsed"
        statements = []
        frontier.db.set_trace_callback(statements.append)
        snapshot = catalog_flow.snapshot(frontier.db)
        frontier.db.set_trace_callback(None)
        assert sum(row["completed_requests"] for row in snapshot["by_provider_action_intent"]) == 5
        assert all("attempts" not in statement and "observations" not in statement for statement in statements)


def test_dispatch_retains_shared_host_clock_and_published_spacing(tmp_path):
    from creeperman import source_http_clock
    with closing(Frontier(tmp_path / "shared.sqlite")) as frontier:
        source_http_clock.install(frontier.db)
        queue(frontier, "datacite", "10.1234/first")
        queue(frontier, "datacite", "10.1234/second")
        def fetch(url):
            return response(url)
        fetch.catalog_limits = {("datacite", "*"): (600, "fixture provider contract")}
        with closing(CatalogDispatcher(frontier, fetch, ["ia", "datacite"])) as dispatcher:
            first = turn(frontier, dispatcher)
            assert first["attempted"] == first["parsed_responses"] == 1
            with frontier.db:
                wait_seconds = source_http_clock.reserve(frontier.db, "https://api.datacite.org/dois/10.1234/other", 0)
            assert wait_seconds > 590
            waiting = turn(frontier, dispatcher)
            assert waiting["attempted"] == 0 and waiting["idle_reason"] == "provider_wait"
            assert waiting["catalog_http_mode"] == "independent_providers"
            assert waiting["catalog_scheduler_mode"] == "source_intent_with_fair_exploration"
