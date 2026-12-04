"""Real Hub admission must be refreshed when local capacity actually changes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
from pathlib import Path
import threading
from types import SimpleNamespace

from creeperman import source_cache, source_cache_worker, source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving


def test_drain_refreshes_storage_wait_after_releasing_verified_duplicate(tmp_path, monkeypatch):
    """An empty claim predating deletion cannot finish a capacity-blocked drain."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = b"http://www.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])

    # A genuine duplicate has another verified, Hub-readable custodian. Model
    # an otherwise-full disk, gaining only the bytes this worker really deletes.
    spare = b"synthetic releasable original\n" * 600_000
    reference = {"sha256": hashlib.sha256(spare).hexdigest(), "bytes": len(spare)}
    roots = [tmp_path / "worker" / "objects", tmp_path / "receiver" / "objects"]
    copies = []
    for worker, root in zip(("fixture-worker", "fixture-receiver"), roots):
        root.mkdir(parents=True)
        path = root / reference["sha256"]
        path.write_bytes(spare)
        copies.append({**reference, "worker": worker, "path": str(path.resolve())})
    donor, receiver = (Path(copy["path"]) for copy in copies)
    monkeypatch.setattr(source_worker.shutil, "disk_usage",
                        lambda path: SimpleNamespace(free=0 if donor.exists() else len(spare)))
    with closing(SourceQueue(state, database, original_roots=roots)) as queue:
        queue.enqueue(descriptor(raw, url="https://source.example.org/fixture.urls", fmt="urls"))
        with queue.db:
            for copy in copies:
                source_cache.register(queue.db, reference, copy,
                                      receipt_id="fixture-copy-" + copy["worker"], now=queue.clock())

    blocked_claim, deleted = threading.Event(), threading.Event()
    claims = []
    call, release_copies = source_worker.Hub.call, source_cache_worker.release_copies

    def observe_claim(self, route, body):
        reply = call(self, route, body)
        if route == "claim":
            claims.append({"pull_id": body["pull_id"], "state": reply["claim_state"],
                           "available": body["storage"]["available_bytes"],
                           "after_delete": deleted.is_set()})
            if not blocked_claim.is_set():
                assert reply["claim_state"] == "storage_wait"
                assert reply["items"] == []
                assert reply["storage"]["skipped_for_storage"] == 1
                blocked_claim.set()
        return reply

    def release_after_blocked_claim(hub, journal, releases, busy_sha256s):
        assert blocked_claim.wait(5), "release must follow a real capacity-blocked claim"
        result = release_copies(hub, journal, releases, busy_sha256s)
        if result["deleted_bytes"]:
            assert result["deleted_bytes"] == (len(raw) if deleted.is_set() else len(spare))
            assert not donor.exists()
            deleted.set()
        return result

    monkeypatch.setattr(source_worker.Hub, "call", observe_claim)
    monkeypatch.setattr(source_cache_worker, "release_copies", release_after_blocked_claim)
    with serving(open_server(database, state, TOKEN, port=0, original_roots=roots)) as server:
        # A stale negative claim remains valid for 60 s without invalidation.
        # Event ordering, rather than a sleep race, makes deletion follow it.
        result = source_worker.work(args(tmp_path, server, slots=1, idle_seconds=60))

    assert blocked_claim.is_set() and deleted.is_set()
    assert result["cache_released_bytes"] == len(spare) + len(raw)
    assert result["claimed"] == result["downloaded"] == result["parsed"] == result["committed"] == 1
    assert result["failed"] == result["handed_off"] == result["remaining_local_jobs"] == 0
    assert result["stop_reason"] == "no_claimable_work"
    admitted = next(claim for claim in claims if claim["state"] == "claimed")
    assert claims[0]["available"] == 0 and claims[0]["after_delete"] is False
    assert admitted["after_delete"] is True and admitted["available"] >= len(raw)
    assert admitted["pull_id"] != claims[0]["pull_id"]
    assert receiver.read_bytes() == spare
    with closing(SourceQueue(state, database, original_roots=roots)) as queue:
        assert dict(queue.db.execute("SELECT state,count(*) FROM source_jobs GROUP BY state")) == {"parsed": 1}
        assert dict(queue.db.execute("SELECT worker,state FROM source_cache_locations WHERE sha=?",
                                    (reference["sha256"],))) == {
            "fixture-worker": "released", "fixture-receiver": "present"}
