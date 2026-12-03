from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
import sqlite3

import pytest

from creeperman import optical_catalog as catalog
from creeperman import optical_leases as leases
from creeperman.source_frontier import Frontier, digest


ROOT = "http://cd.textfiles.com/disc/"
OTHER = "http://cd.textfiles.com/other/"


@pytest.fixture
def hub(tmp_path):
    with closing(Frontier(tmp_path / "hub.sqlite")) as f:
        catalog.initialize(f, [ROOT, OTHER])
        leases.initialize(f)
        yield f


def seed(f, *names, body=b"original", root=ROOT):
    with f.db:
        for name in names:
            catalog.register_lead(f, root + name + "/", snapshot=body)


def report(task, result):
    return {**{k: task[k] for k in ("url", "sha", "token")}, "result": result}


def apply(f, row, result):
    doc = digest(["optical-catalog-v1", row["url"], row["sha"]])
    f.db.execute("INSERT INTO optical_results VALUES(?,?,?,'expanded',NULL,0)", (doc, row["url"], row["sha"]))
    f.db.execute("UPDATE optical_tasks SET state='expanded' WHERE url=?", (row["url"],))
    if "broken" in result:
        raise ValueError("invalid member after an earlier write")


def states(outcomes):
    return [row["status"] for row in outcomes]


def test_expired_claim_late_ack_and_restart(hub, tmp_path):
    seed(hub, "a")
    first, = leases.claim(hub, "A", now=100, lease_seconds=5)
    assert not leases.claim(hub, "B", now=104.999)
    assert states(leases.complete(hub, "A", [report(first, {})], apply, now=105)) == ["stale"]
    second, = leases.claim(hub, "B", now=105, lease_seconds=5)
    assert first["token"] != second["token"] and second["body"] == b"original"
    assert states(leases.complete(hub, "A", [report(first, {}), report(second, {})], apply, now=106)) == ["stale", "stale"]
    assert states(leases.complete(hub, "B", [report(second, {"a": 1, "b": 2})], apply, now=106)) == ["committed"]
    with closing(Frontier(tmp_path / "hub.sqlite")) as reopened:
        leases.initialize(reopened)
        outcomes = leases.complete(reopened, "B", [report(second, {"b": 2, "a": 1}), report(second, {})], apply, now=300)
        assert states(outcomes) == ["replayed", "conflict"]
        assert reopened.db.execute("SELECT count(*) FROM optical_results").fetchone()[0] == 1
        assert leases.status(reopened) == {"saved": 0, "leased": 0, "deferred": 0, "claimable": 0, "committed": 1}


def test_replacing_content_or_parser_metadata_fences_tokens_even_if_restored(hub):
    seed(hub, "a")
    first, = leases.claim(hub, "A", now=100)
    seed(hub, "a", body=b"replacement")
    seed(hub, "a", body=b"original")
    second, = leases.claim(hub, "B", now=101)
    assert second["sha"] == first["sha"] and second["token"] != first["token"]
    with hub.db:
        hub.db.execute("UPDATE optical_tasks SET content_type='local:optical-listing' WHERE url=?", (first["url"],))
    assert states(leases.complete(hub, "A", [report(first, {})], apply, now=102)) == ["stale"]
    assert states(leases.complete(hub, "B", [report(second, {})], apply, now=102)) == ["stale"]
    third, = leases.claim(hub, "C", now=103)
    assert third["content_type"] == "local:optical-listing"


def test_bindings_hold_even_when_other_work_in_batch_is_malformed(hub):
    seed(hub, "a", "b", "c")
    a, b, c = leases.claim(hub, "A")
    switched = {**report(c, {}), "url": a["url"]}
    outcomes = leases.complete(hub, "A", [report(a, {"broken": True}), None, report(b, {}), switched], apply)
    assert states(outcomes) == ["invalid", "invalid", "committed", "stale"]
    assert leases.status(hub)["leased"] == 2
    assert [r[0] for r in hub.db.execute("SELECT url FROM optical_results")] == [b["url"]]
    assert states(leases.complete(hub, "A", [report(a, {}), report(c, {})], apply)) == ["committed", "committed"]


def test_batch_is_byte_count_and_scope_bounded(hub):
    seed(hub, "a", body=b"x" * 100)
    seed(hub, "b", "c", "d", body=b"small")
    seed(hub, "e", root=OTHER)
    items = leases.claim(hub, "A", limit=3, max_bytes=11, roots=[ROOT])
    assert [row["url"] for row in items] == [ROOT + "b/", ROOT + "c/"]
    assert sum(len(row["body"]) for row in items) == 10
    assert not leases.claim(hub, "A", roots=[])
    last, = leases.claim(hub, "B", limit=1, max_bytes=5, roots=[ROOT])
    assert last["url"] == ROOT + "d/"
    other, = leases.claim(hub, "C", roots=[OTHER])
    assert other["url"] == OTHER + "e/"
    large, = leases.claim(hub, "D")
    assert large["url"] == ROOT + "a/"


def test_parallel_hubs_connections_get_disjoint_claims(hub, tmp_path):
    seed(hub, *(f"disc{i:02}" for i in range(21)))
    barrier = Barrier(3)
    def poll(worker):
        with closing(Frontier(tmp_path / "hub.sqlite")) as connection:
            barrier.wait(timeout=10)
            return leases.claim(connection, worker, limit=7, now=500)
    with ThreadPoolExecutor(max_workers=3) as pool:
        groups = list(pool.map(poll, ["A", "B", "C"]))
    assert [len(group) for group in groups] == [7, 7, 7]
    all_urls = {item["url"] for group in groups for item in group}
    assert len(all_urls) == 21
    assert leases.status(hub, now=510)["leased"] == 21
    assert leases.status(hub, now=620)["claimable"] == 21


def test_deferral_fenced_and_never_acknowledged_as_parse(hub):
    seed(hub, "a")
    task, = leases.claim(hub, "A", now=100)
    deferred = report(task, None)
    assert states(leases.complete(hub, "B", [deferred], apply, now=102)) == ["stale"]
    assert states(leases.complete(hub, "A", [deferred, deferred], apply, now=102)) == ["deferred", "deferred"]
    assert not leases.claim(hub, "B", now=400)
    assert leases.status(hub) == {"saved": 1, "leased": 0, "deferred": 1, "claimable": 0, "committed": 0}
    seed(hub, "a", body=b"new bytes")
    assert states(leases.complete(hub, "A", [deferred], apply, now=401)) == ["stale"]
    assert leases.claim(hub, "B", now=401)[0]["body"] == b"new bytes"


def test_infrastructure_error_rolls_back_entire_unconfirmed_batch(hub):
    seed(hub, "a", "b")
    a, b = leases.claim(hub, "A")
    def unavailable(f, row, result):
        apply(f, row, result)
        if row["url"] == b["url"]:
            raise OSError("disk full")
    reports = [report(a, {}), report(b, {})]
    with pytest.raises(OSError, match="disk full"):
        leases.complete(hub, "A", reports, unavailable)
    assert leases.status(hub)["leased"] == 2
    assert states(leases.complete(hub, "A", reports, apply)) == ["committed", "committed"]


def test_renew_cannot_resurrect_expired_reassigned_or_replaced_inputs(hub):
    seed(hub, "a", "b", "c")
    a, b, c = leases.claim(hub, "worker-A", now=100, lease_seconds=10)
    tokens = [a["token"], b["token"]]
    assert states(leases.renew(hub, "worker-B", tokens, now=104)) == ["stale", "stale"]
    seed(hub, "b", body=b"replacement")
    assert states(leases.renew(hub, "worker-A", tokens, lease_seconds=10, now=108)) == ["renewed", "stale"]
    # A reordered, shorter heartbeat cannot shorten the live grant.
    assert states(leases.renew(hub, "worker-A", [a["token"]], lease_seconds=5, now=109)) == ["renewed"]
    assert states(leases.renew(hub, "worker-A", [c["token"]], now=110)) == ["stale"]
    claimed = leases.claim(hub, "worker-B", now=110, lease_seconds=10)
    assert {item["url"] for item in claimed} == {b["url"], c["url"]}
    assert states(leases.renew(hub, "worker-A", [c["token"]], now=111)) == ["stale"]
    assert states(leases.complete(hub, "worker-A", [report(a, {})], apply, now=117)) == ["committed"]
    assert states(leases.renew(hub, "worker-A", [a["token"]], now=117)) == ["stale"]


def test_lost_claim_reply_replays_same_pull_without_capping_machine_at_one_batch(hub, tmp_path):
    seed(hub, *(f"disc{i:03}" for i in range(110)))
    pull = "1" * 32
    first = leases.claim(hub, "A", limit=8, now=100, lease_seconds=10, pull_id=pull)
    second = leases.claim(hub, "A", limit=32, now=101, pull_id="2" * 32)
    third = leases.claim(hub, "A", limit=32, now=102, pull_id="3" * 32)
    assert (len(first), len(second), len(third)) == (8, 32, 32)
    assert leases.status(hub, now=103)["leased"] == 72
    with closing(Frontier(tmp_path / "hub.sqlite")) as reopened:
        leases.initialize(reopened)
        assert leases.claim(reopened, "A", limit=32, now=103, pull_id=pull) == first
        # Another worker can take independent work, even with the same request ID.
        independent = leases.claim(reopened, "B", limit=32, now=103, pull_id=pull)
        assert len(independent) == 32
        assert not {row["url"] for row in first + second + third} & {row["url"] for row in independent}
        assert states(leases.complete(reopened, "A", [report(first[0], {})], apply, now=104)) == ["committed"]
        assert leases.claim(reopened, "A", limit=32, now=104, pull_id=pull) == first[1:]
        assert leases.claim(reopened, "A", limit=32, now=110, pull_id=pull) == []


def test_worker_history_reports_commits_without_claiming_workers_are_online(hub):
    seed(hub, "a", "b")
    first, = leases.claim(hub, "cp-aws", limit=1, now=100)
    leases.claim(hub, "desk", limit=1, now=100)
    assert states(leases.complete(hub, "cp-aws", [report(first, {})], apply, now=103)) == ["committed"]
    workers = {row["worker"]: row for row in leases.worker_status(hub, now=300)}
    assert workers["cp-aws"]["committed_inputs"] == 1
    assert workers["cp-aws"]["seconds_since_commit"] == 197
    assert workers["cp-aws"]["active_leases"] == workers["desk"]["active_leases"] == 0
    assert workers["desk"]["last_commit_utc"] is None


def test_empty_polls_do_not_accumulate_receipts(hub):
    pull = "f" * 32
    for _ in range(3):
        assert not leases.claim(hub, "A", pull_id=pull)
    assert hub.db.execute("SELECT count(*) FROM optical_parse_pulls").fetchone()[0] == 0
    seed(hub, "a")
    assert len(leases.claim(hub, "A", pull_id=pull)) == 1
    assert hub.db.execute("SELECT count(*) FROM optical_parse_pulls").fetchone()[0] == 1


def test_local_fallback_releases_writer_and_excludes_concurrent_edges(hub, tmp_path):
    seed(hub, "a", "b")
    edge, = leases.claim(hub, "edge", now=100, limit=1)
    assert states(leases.complete(hub, "edge", [report(edge, None)], apply, now=100)) == ["deferred"]
    local, = leases.reserve_local(hub, now=101, only_deferred=True)
    assert not hub.db.in_transaction
    with closing(Frontier(tmp_path / "hub.sqlite")) as other:
        assert leases.status(other, now=102) == {"saved": 2, "leased": 1, "deferred": 1, "claimable": 1, "committed": 0}
        worker, = leases.claim(other, "worker", now=102)
        assert worker["url"] != local["url"]
        assert states(leases.complete(other, "worker", [report(worker, {})], apply, now=103)) == ["committed"]
    parsed = catalog.parse_payload(local, local["body"])
    assert leases.finish_local(hub, local, parsed, catalog.apply_result, now=103)[0] == "invalid"
    assert leases.finish_local(hub, local, parsed, catalog.apply_result, now=103) is None
    assert leases.status(hub, now=104) == {"saved": 0, "leased": 0, "deferred": 0, "claimable": 0, "committed": 1}


def test_local_reservation_cannot_overwrite_newer_bytes(hub):
    seed(hub, "a")
    original, = leases.reserve_local(hub, now=100)
    seed(hub, "a", body=b"replacement")
    different, = leases.claim(hub, "edge", now=100)
    assert leases.finish_local(hub, original, {}, apply, now=101) is None
    assert different["sha"] != original["sha"]
    with pytest.raises(ValueError, match="identity"):
        leases.complete(hub, "hub@parser", [report(different, {})], apply)


def test_hybrid_crossover_disjoint_on_equality_and_honors_explicit_local_fallback(hub):
    seed(hub, "small", body=b"x" * 7)
    seed(hub, "equal", body=b"x" * 8)
    seed(hub, "outlier", body=b"x" * 9)
    edge = leases.claim(hub, "edge", min_bytes=8, now=200)
    assert [len(item["body"]) for item in edge] == [8, 9]
    assert states(leases.complete(hub, "edge", [report(edge[1], None)], apply, now=201)) == ["deferred"]
    local = leases.reserve_local(hub, only_deferred=True, limit=8, local_below_bytes=8, now=201)
    assert {len(item["body"]) for item in local} == {7, 9}
    assert not leases.claim(hub, "other", min_bytes=8, now=201)
    for item in local:
        result = catalog.parse_payload(item, item["body"])
        assert leases.finish_local(hub, item, result, catalog.apply_result, now=201)
    assert states(leases.complete(hub, "edge", [report(edge[0], {})], apply, now=201)) == ["committed"]
    with pytest.raises(ValueError, match="threshold"):
        leases.claim(hub, "bad", min_bytes=-1)


def test_distributed_schema_is_atomic_on_an_already_running_frontier(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as f:
        catalog.initialize(f)
        def deny_acks(action, table, *args):
            return (sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_CREATE_TABLE and table == "optical_parse_acks"
                    else sqlite3.SQLITE_OK)
        f.db.set_authorizer(deny_acks)
        with pytest.raises(sqlite3.DatabaseError):
            leases.initialize(f)
        f.db.set_authorizer(None)
        assert not f.db.execute("SELECT 1 FROM sqlite_master WHERE name='optical_parse_leases'").fetchone()
        leases.initialize(f)
        assert leases.status(f)["claimable"] == 0
