"""Real tiny files and durable queue transactions; no production source bytes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import threading

import pytest

from creeperman import source_cache
from creeperman.source_execution import parse_bytes
from creeperman.source_queue import SourceQueue
from test_source_cache import stored, register, task, take
from test_source_queue import CDX


def parsed(queue, root, worker="node"):
    original, cache, _ = stored(root, worker, CDX)
    identity, _ = queue.enqueue({**task(original), "format": "cdxj"})
    item, = take(queue, worker, formats=["cdxj"])["items"]
    queue.acquired(worker, item["token"], original, cache)
    manifest, data = parse_bytes({**item["task"], "input": original}, CDX)
    queue.upload_path(item["token"], manifest["result"]["sha256"], worker).write_bytes(data)
    assert queue.complete(worker, item["token"], manifest, cache)["status"] == "committed"
    return original, cache, item, manifest, data


def check(queue, worker, grant, **kwargs):
    return source_cache.release_check(queue, worker, grant["sha256"], grant["path"], grant["release_id"], **kwargs)


def finish(queue, worker, grant):
    return source_cache.release_complete(queue, worker, grant["sha256"], grant["path"], grant["release_id"])


def test_single_complete_original_is_released_without_pressure_or_second_copy(tmp_path):
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        original, cache, item, manifest, data = parsed(queue, tmp_path)
        before = [tuple(row) for row in queue.db.execute("SELECT * FROM source_acquisitions")]
        grant, = source_cache.maintain(queue, "node", 0, [])["releases"]
        assert grant["reason"] == "consumed" and grant["receiver"] is None
        proof = grant["retention_proof"]
        assert proof["schema"] == "source-consumed-v1" and proof["input"] == original
        assert (proof["job_count"], proof["full_results"], proof["review_only_results"]) == (1, 1, 0)
        assert check(queue, "node", grant)["allowed"] is True
        Path(cache["path"]).unlink()
        assert finish(queue, "node", grant) == {"status": "released"}
        assert finish(queue, "node", grant) == {"status": "released"}
        summary = source_cache.summary(queue.db, queue.clock())
        assert summary["consumed_releases"]["released"] == {"copies": 1, "bytes": original["bytes"]}
        assert summary["locations"] == {"released": {"copies": 1, "bytes": original["bytes"]}}
        assert source_cache.locations(queue.db, original, fallback=cache) == []
        assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == data
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM source_acquisitions")] == before
        assert queue.complete("node", item["token"], manifest, cache)["status"] == "duplicate"
        queue.acquired("node", item["token"], original, cache)
        assert source_cache.locations(queue.db, original) == []


def test_all_completed_replicas_can_retire_concurrently(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        original, cache, item, _, _ = parsed(queue, tmp_path)
        _, second, _ = stored(tmp_path, "peer", CDX)
        register(queue, original, second, "verified-peer-copy", job=item["id"])
    barrier = threading.Barrier(2)

    def retire(worker):
        with closing(SourceQueue(state)) as queue:
            barrier.wait(timeout=10)
            grant, = source_cache.maintain(queue, worker, 0, [])["releases"]
            assert check(queue, worker, grant)["allowed"]
            Path(grant["path"]).unlink()
            finish(queue, worker, grant)
            return grant

    with ThreadPoolExecutor(2) as pool:
        grants = list(pool.map(retire, ["node", "peer"]))
    assert all(g["reason"] == "consumed" for g in grants)
    with closing(SourceQueue(state)) as queue:
        assert source_cache.summary(queue.db)["consumed_releases"]["released"] == {"copies": 2, "bytes": 2 * original["bytes"]}
        assert not source_cache.locations(queue.db, original)


@pytest.mark.parametrize("binding", ["input", "checksums"])
def test_shared_unconsumed_sha_is_protected_before_acquisition(tmp_path, binding):
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        original, _, _, _, _ = parsed(queue, tmp_path)
        next_task = {**task(original, "new-source"), "format": "cdxj"}
        if binding == "input":
            next_task["input"] = original
            next_task.pop("checksums")
        queue.enqueue(next_task)
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == []


def test_enqueue_before_final_check_cancels_grant_and_reuses_original(tmp_path):
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        original, cache, _, _, _ = parsed(queue, tmp_path)
        grant, = source_cache.maintain(queue, "node", 0, [])["releases"]
        identity, _ = queue.enqueue({**task(original, "new-source"), "format": "cdxj"})
        assert check(queue, "node", grant) == {"allowed": False, "reason": "original_release_cancelled", "terminal": True}
        acquired, = take(queue, "node", pull="new-source", formats=["cdxj"])["items"]
        assert acquired["id"] == identity and acquired["original_transfer"]["sha256"] == original["sha256"]
        assert Path(cache["path"]).is_file()
        with pytest.raises(ValueError, match="cancelled"):
            finish(queue, "node", grant)


def test_final_check_fences_new_claims_and_replays_after_restart(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        original, cache, _, _, _ = parsed(queue, tmp_path)
        grant, = source_cache.maintain(queue, "node", 0, [])["releases"]
        allowed = check(queue, "node", grant)
        assert allowed["allowed"]
        identity, _ = queue.enqueue({**task(original, "later-source"), "format": "cdxj"})
        assert take(queue, "node", pull="before-delete", formats=["cdxj"])["items"] == []
    with closing(SourceQueue(state)) as queue:
        assert check(queue, "node", grant) == allowed
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == [grant]
        Path(cache["path"]).unlink()
        assert finish(queue, "node", grant)["status"] == "released"
        acquired, = take(queue, "node", pull="after-delete", formats=["cdxj"])["items"]
        assert acquired["id"] == identity
        assert "original_transfer" not in acquired  # Explicit new work can refetch its bound remote bytes.


def test_missing_committed_result_and_lost_result_before_check_prevent_retirement(tmp_path):
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        original, cache, _, manifest, data = parsed(queue, tmp_path)
        result = queue.result_path(manifest["result"]["sha256"])
        result.unlink()
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == []
        result.write_bytes(data)
        grant, = source_cache.maintain(queue, "node", 0, [])["releases"]
        result.unlink()
        assert check(queue, "node", grant) == {"allowed": False, "reason": "consumed_result_unavailable"}
        assert Path(cache["path"]).is_file()


def test_completed_originals_are_not_transferred_to_another_storage_node(tmp_path):
    with closing(SourceQueue(tmp_path / "hub", original_roots=[tmp_path / "node" / "objects"])) as queue:
        original, _, _, _, _ = parsed(queue, tmp_path)
        source_cache.maintain(queue, "node", original["bytes"], [original["sha256"]])
        assert source_cache.transfer_claim(queue, "spare-node", original["bytes"], "storage-only")["item"] is None
        assert source_cache.maintain(queue, "node", 0, [original["sha256"]])["releases"] == []
        assert len(source_cache.maintain(queue, "node", 0, [])["releases"]) == 1


def test_old_authorized_replica_grant_can_finish_with_consumed_proof(tmp_path):
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        original, _, item, _, _ = parsed(queue, tmp_path)
        _, second, _ = stored(tmp_path, "peer", CDX)
        register(queue, original, second, "peer-copy", job=item["id"])
        old, = source_cache.maintain(queue, "node", 1, [], release_consumed=False)["releases"]
        last, = source_cache.maintain(queue, "peer", 0, [])["releases"]
        assert last["reason"] == "consumed"
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == [old]
        assert check(queue, "node", old)["reason"] == "consumed"


def test_active_storage_transfer_waits_until_lease_finishes(tmp_path):
    clock = [100.0]
    with closing(SourceQueue(tmp_path / "hub", clock=lambda: clock[0])) as queue:
        original, _, _, _, _ = parsed(queue, tmp_path)
        with queue.db:
            queue.db.execute("INSERT INTO source_cache_transfers VALUES('in-flight','peer','request',?,'node',?,'leased',110,100,NULL)",
                             (original["sha256"], original["bytes"]))
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == []
        clock[0] = 111
        assert len(source_cache.maintain(queue, "node", 0, [])["releases"]) == 1


def test_existing_consumed_sources_migrate_without_reacquisition(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        original, _, _, _, _ = parsed(queue, tmp_path)
        queue.enqueue({**task(original, "not-yet-acquired"), "format": "cdxj"})
        with queue.db:
            queue.db.execute("DELETE FROM source_cache_jobs WHERE job IN (SELECT id FROM source_jobs WHERE state='queued')")
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-consumed-retention'")
    with closing(SourceQueue(state)) as queue:
        assert source_cache.maintain(queue, "node", 0, [])["releases"] == []


def test_review_only_commit_uses_sidecar_and_retained_parser_receipt(tmp_path):
    from test_source_queue_metrics import compact_delivery, task as metrics_task
    from creeperman.source_review import close_contexts
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        queue.enqueue(metrics_task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        try:
            queue.complete("worker", item["token"], manifest, cache, review,
                           result_delivery="review_only", parser_cache=parser_cache)
            grant, = source_cache.maintain(queue, "worker", 0, [])["releases"]
            assert grant["retention_proof"]["review_only_results"] == 1
            assert grant["retention_proof"]["full_results"] == 0
            assert check(queue, "worker", grant)["allowed"]
            assert Path(parser_cache["path"]).exists()
            assert not queue.result_path(manifest["result"]["sha256"]).exists()
        finally:
            close_contexts()


def test_upgrade_restores_old_successful_delete_check_before_new_consumer_binding(tmp_path):
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        original, _, item, _, _ = parsed(queue, tmp_path)
        _, peer, _ = stored(tmp_path, "peer", CDX)
        register(queue, original, peer, "peer-copy", job=item["id"])
        grant, = source_cache.maintain(queue, "node", 1, [], release_consumed=False)["releases"]
        checked = check(queue, "node", grant, release_consumed=False)
        assert checked["allowed"] and checked["receiver"]["worker"] == "peer"
        queue.enqueue({**task(original, "new-during-upgrade"), "format": "cdxj"})
        with queue.db:
            # Exact old schema semantics: the successful check is in immutable
            # receipts, but the original grant still says 'authorized'.
            queue.db.execute("UPDATE source_cache_releases SET state='authorized' WHERE id=?", (grant["release_id"],))
            queue.db.execute("DROP TABLE source_cache_delete_checks")
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-consumed-retention'")
    with closing(SourceQueue(state)) as queue:
        assert queue.db.execute("SELECT state FROM source_cache_releases WHERE id=?", (grant["release_id"],)).fetchone()[0] == "deleting"
        assert check(queue, "node", grant, release_consumed=False) == checked
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE worker='node'").fetchone()[0] == "releasing"
