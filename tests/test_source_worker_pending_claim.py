"""Claims must not delay a completed review or serve as stale drain proofs."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import threading

import pytest

from creeperman import source_worker
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving


def test_pending_empty_pull_allows_completion_and_requires_fresh_drain(tmp_path, monkeypatch):
    """Replay one lost ACK, hold the next empty reply until the first task is done."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    first, second = b"http://a.example.org/\n", b"http://b.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [first, second])
    replay = dict(worker="fixture-worker", count=1, formats=["urls"], pull_id="lost-reply")
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(first, url="https://source.example.org/a.txt", fmt="urls"))
        original, = queue.claim(**replay)["items"]
    pull_file = tmp_path / "worker" / "claim.json"
    pull_file.parent.mkdir()
    source_worker._json(pull_file, replay)

    lock = threading.Lock()
    held, committed, observed = threading.Event(), threading.Event(), threading.Event()
    claims = []
    call, parse, update = source_worker.Hub.call, source_worker._parse_job, source_worker.LeaseKeeper.set

    def parse_after_empty(*values, **kwargs):
        # Both in-process and loopback HTTP processing are real. Only the
        # parser's start and delivery of an already-empty response are gated.
        assert held.wait(5), "worker did not refill its free download slot"
        return parse(*values, **kwargs)

    def register(keeper, tokens, *values, **kwargs):
        update(keeper, tokens, *values, **kwargs)
        if committed.is_set() and not tokens:
            observed.set()  # scheduler collected the upload future

    def controlled(hub, route, body):
        if route not in {"claim", "claim-custody"}:
            answer = call(hub, route, body)
            if route == "complete" and body["token"] == original["token"]:
                assert answer["status"] == "committed"
                committed.set()
            return answer
        assert lock.acquire(blocking=False), "another pull started before the pending reply"
        try:
            assert body == source_worker._read(pull_file)
            assert body["pull_id"] not in claims
            claims.append(body["pull_id"])
            assert len(claims) < 20, "drain did not converge"
            reply = call(hub, route, body)
            if len(claims) == 1:
                assert body == replay
                assert [item["token"] for item in reply["items"]] == [original["token"]]
            if len(claims) == 2:
                assert reply["items"] == []
                held.set()
                assert observed.wait(5), "completion blocked by an unrelated claim"
                assert body == source_worker._read(pull_file)
                # The held response predates that ACK. A fresh poll is now
                # necessary even though the worker has zero active leases.
                with closing(SourceQueue(state, database)) as queue:
                    queue.enqueue(descriptor(second, url="https://source.example.org/b.txt", fmt="urls"))
            return reply
        finally:
            lock.release()

    monkeypatch.setattr(source_worker, "_parse_job", parse_after_empty)
    monkeypatch.setattr(source_worker.LeaseKeeper, "set", register)
    monkeypatch.setattr(source_worker.Hub, "call", controlled)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, download_slots=1, upload_slots=3,
                                         stream_parse=False, idle_seconds=.1))
    assert held.is_set() and committed.is_set() and observed.is_set()
    assert result["claimed"] == result["committed"] == result["parsed"] == 2
    assert result["remaining_local_jobs"] == result["failed"] == result["retries"] == 0
    assert result["stop_reason"] == "no_claimable_work"
    assert len(claims) >= 4 and not pull_file.exists()
    with closing(SourceQueue(state, database)) as queue:
        assert queue.summary()["states"] == {"parsed": 2}


@pytest.mark.parametrize("lost", [False, True], ids=["lease", "lost-ack"])
def test_stop_while_claim_pending_preserves_exact_recovery_point(tmp_path, monkeypatch, lost):
    """On shutdown either journal the late lease, or keep its exact pull for replay."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    raw = b"http://a.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://source.example.org/a.txt", fmt="urls"))
    stop = tmp_path / "stop"
    local = tmp_path / "worker"
    seen = threading.Event()
    captured = []
    call, update = source_worker.Hub.call, source_worker.LeaseKeeper.set

    def register(keeper, tokens, *values, **kwargs):
        update(keeper, tokens, *values, **kwargs)
        if (local / "parser-stop").exists() and not tokens:
            seen.set()

    def stop_during_reply(hub, route, body):
        reply = call(hub, route, body)
        if route == "claim":
            item, = reply["items"]
            captured.append((body, item["token"]))
            stop.touch()
            assert seen.wait(5), "scheduler could not observe shutdown during claim"
            assert source_worker._read(local / "claim.json") == body
            if lost:
                raise source_worker.RetryLater("simulated claim ACK loss after leasing")
        return reply

    monkeypatch.setattr(source_worker.LeaseKeeper, "set", register)
    monkeypatch.setattr(source_worker.Hub, "call", stop_during_reply)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, stop_file=stop))
    assert result["stop_reason"] == "stop_requested"
    assert result["downloaded"] == result["committed"] == 0
    (request, token), = captured
    if lost:
        assert result["remaining_local_jobs"] == 0
        assert source_worker._read(local / "claim.json") == request
        with closing(SourceQueue(state, database)) as queue:
            replay, = queue.claim(**request)["items"]
        assert replay["token"] == token
    else:
        assert not (local / "claim.json").exists()
        assert result["remaining_local_jobs"] == 1
        journal, = (local / "jobs").glob("*/job.json")
        job = source_worker._read(journal)
        assert job["token"] == token and job["phase"] == "claimed"


def test_one_pending_acquisition_overlaps_upload_but_precedes_complete(tmp_path, monkeypatch):
    """Staging immutable blobs may overlap an ACK. Committing may not."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(source_worker, "parser_capabilities",
                        lambda: {"formats": ["urls"], "unavailable_formats": {}})
    raw = b"http://a.example.org/\n"
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        queue.enqueue(descriptor(raw, url="https://source.example.org/a.txt", fmt="urls"))
    started, staged = threading.Event(), threading.Event()
    calls = []
    call, upload, parse = source_worker.Hub.call, source_worker.Hub.upload, source_worker._parse_job

    def after_acquisition(*values, **kwargs):
        assert started.wait(5), "acquisition was not independently scheduled"
        return parse(*values, **kwargs)

    def hold_ack(hub, route, body):
        if route == "acquired":
            calls.append("acquired")
            reply = call(hub, route, body)
            started.set()
            assert staged.wait(5), "upload waited for the announcement ACK"
            calls.append("release-ack")
            return reply
        if route == "complete":
            path, = (tmp_path / "worker" / "jobs").glob("*/acquired.json")
            assert source_worker._read(path)["acknowledged"]
            calls.append("complete")
        return call(hub, route, body)

    def stage(hub, *values, **kwargs):
        reply = upload(hub, *values, **kwargs)
        if kwargs.get("review"):
            calls.append("review")
            staged.set()
        else:
            calls.append("parser")
        return reply

    monkeypatch.setattr(source_worker, "_parse_job", after_acquisition)
    monkeypatch.setattr(source_worker.Hub, "call", hold_ack)
    monkeypatch.setattr(source_worker.Hub, "upload", stage)
    with serving(open_server(database, state, TOKEN, port=0)) as server:
        result = source_worker.work(args(tmp_path, server, slots=1, download_slots=1, upload_slots=3,
                                         result_delivery="full", stream_parse=False))
    assert calls == ["acquired", "parser", "review", "release-ack", "complete"]
    assert result["claimed"] == result["committed"] == result["parsed"] == 1
    assert result["remaining_local_jobs"] == result["failed"] == result["retries"] == 0
