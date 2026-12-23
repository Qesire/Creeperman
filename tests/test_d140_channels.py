"""Actual multiple durable journals on one node and a single threaded TLS-equivalent control service."""
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")
from d140_support import Fleet, KIND, cdx
from test_d140_direct import server
from test_d140_publication import enabled
from creeperman.d140 import direct, channels, transport
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, database, save, uid
from creeperman.d140.inbox import Inbox


def fixture(root):
    f = enabled(Fleet(root), claimants=["w"])
    f.central.clock = time.time
    f.central.idle_seconds = 1
    intake = direct.Intake(f.central, root/"spool", nodes=["w"], reserve=0)
    inbox = Inbox(root/"in", "pc", KIND, disk_reserve=0, backlog_bytes=64*MIB)
    cfg = dict(state="w", node_id="w", role="worker", data_kind=KIND, inputs="inputs",
               outbox=dict(soft=8*MIB, hard=16*MIB, reserve=0), capabilities=["cdxj"],
               push=True, concurrency=3, control={})
    save(root/"node.json", cfg)
    node = Node(root/"node.json")
    return f, intake, inbox, node


def test_concurrent_deletion_before_and_after_verifier(tmp_path):
    f, intake, inbox, node = fixture(tmp_path)
    for n in range(6):
        f.enqueue(cdx(f"x{n}.org"), str(n))
    with server(f, intake) as client, ExitStack() as stack:
        node.client = lambda cfg: client
        lane = channels.open_jobs(node, stack, 3)
        assert len(lane) == 3
        with ThreadPoolExecutor(3) as pool:
            tasks = list(pool.map(lambda j: j.tick(), lane.values()))
            assert len({j["task_id"] for j in tasks}) == 3
            intake.account("w")
            # Consume retired confirmations from the next claim before the first three ACKs.
            tasks += list(pool.map(lambda j: j.tick(), lane.values()))
            assert len({j["task_id"] for j in tasks}) == 6
            intake.account("w")
            assert direct.absorb(f.central, intake.root, inbox)["acked"] == 6
            with database(f.central.path) as db:
                assert dict(db.execute("SELECT state,count(*) FROM batches GROUP BY state")) == {
                    "CLEANED": 3, "RECEIVED": 3}
            assert all(r["state"] == "waiting" for r in pool.map(lambda j: j.tick(), lane.values()))
        for job in lane.values():
            assert not list(job.box.directory.iterdir())
            with database(job.box.path) as db:
                assert not db.execute("SELECT 1 FROM files").fetchone()
                assert not db.execute("SELECT 1 FROM anomalies").fetchone()
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 6


def test_grouped_empty_slots_wake_for_ready(tmp_path):
    f, intake, _, _ = fixture(tmp_path)
    with server(f, intake) as client, ThreadPoolExecutor(max_workers=1) as pool:
        requests = [f.claim(stream=dict(slot=slot, unlinked=[])) for slot in range(2)]
        pending = pool.submit(client.claim_slots, [(client, request) for request in requests])
        time.sleep(.1)
        task = f.enqueue(name="group-wake")
        result = pending.result(timeout=3)
        replies = result["replies"]
        assert set(replies) == {request["request_id"] for request in requests}
        assert [row["task_id"] for reply in replies.values() for row in reply["tasks"]] == [task]


def test_grouped_empty_slots_time_out_and_recover_after_busy(tmp_path, monkeypatch):
    f, intake, _, _ = fixture(tmp_path)
    original = f.central.wait_claim
    busy = True

    def contend_once(*args):
        nonlocal busy
        if busy:
            busy = False
            raise sqlite3.OperationalError("database is locked")
        return original(*args)

    monkeypatch.setattr(f.central, "wait_claim", contend_once)
    with server(f, intake) as client:
        requests = [f.claim(stream=dict(slot=slot, unlinked=[])) for slot in range(2)]
        with pytest.raises(transport.RemoteError) as failure:
            client.claim_slots([(client, request) for request in requests])
        assert failure.value.status == 503
        task = f.enqueue(name="group-after-busy")
        recovered = client.claim_slots([(client, request) for request in requests])
        assert [row["task_id"] for reply in recovered["replies"].values()
                for row in reply["tasks"]] == [task]

        empty_requests = [f.claim(stream=dict(slot=slot, unlinked=[])) for slot in range(2)]
        started = time.monotonic()
        empty = client.claim_slots([(client, request) for request in empty_requests])
        assert .5 <= time.monotonic() - started < 3
        assert not empty["more"] and all(not reply["tasks"] for reply in empty["replies"].values())
        assert client.claim_slots([(client, request) for request in empty_requests]) == empty
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1


def test_continuous_pool_recovers_when_resized(tmp_path, monkeypatch):
    f, intake, inbox, node = fixture(tmp_path)
    for n in range(9):
        f.enqueue(cdx(f"x{n}.org"), str(n))
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=tmp_path/"pause")
    replies = []
    finished = set()
    def log(result):
        replies.append(result)
        if result["state"] == "complete":
            finished.add(result["task_id"])
            if len(finished) == 9:
                args.stop_file.touch()
    with server(f, intake) as client:
        node.client = lambda cfg: client
        monkeypatch.setattr(channels, "width", lambda node: 3)
        timer = threading.Timer(30, args.stop_file.touch)
        try:
            timer.start()
            channels.run(node, args, log)
        finally:
            timer.cancel()
        intake.account("w")
        assert len(finished) == 9
        assert direct.absorb(f.central, intake.root, inbox)["acked"] == 9
        with ExitStack() as stack:
            jobs = channels.open_jobs(node, stack, 1)
            assert sorted(jobs) == [0, 1, 2]
            for job in jobs.values():
                job.tick(paused=True)
                assert job.box.journal()[0] is None
                with database(job.box.path) as db:
                    assert not db.execute("SELECT 1 FROM files").fetchone()


def test_first_connection_failure_of_new_slot_recovers(tmp_path, monkeypatch):
    """A lane opened after startup has its own retry counter on its first tick."""
    import ssl
    f, intake, _, node = fixture(tmp_path)
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=None)
    first = channels.open_jobs
    grow = channels._open_slot
    replies = []
    def open_slot(node, stack, primary, slot):
        worker = grow(node, stack, primary, slot)
        original = worker.tick
        def fail_once(*, paused):
            worker.tick = original
            raise ssl.SSLEOFError()
        worker.tick = fail_once
        return worker
    monkeypatch.setattr(channels, "open_jobs", lambda n, stack, slots: first(n, stack, 1))
    monkeypatch.setattr(channels, "_open_slot", open_slot)
    # Simulate a memory increase between startup and the first RAM refresh.
    monkeypatch.setattr(channels, "layout", lambda node, **kw: (3, 3, 3) if kw else (1, 1, 1))
    def log(reply):
        if reply["slot"] == 1:
            replies.append(reply)
            if len(replies) == 2:
                args.stop_file.touch()
    with server(f, intake) as client:
        node.client = lambda cfg: client
        timer = threading.Timer(12, args.stop_file.touch)
        try:
            timer.start()
            channels.run(node, args, log)
        finally:
            timer.cancel()
    assert [r["state"] for r in replies] == ["unavailable", "waiting"]
    assert replies[0]["error"] == "SSLEOFError"
    assert .5 <= replies[0]["retry_after_s"] <= 1.5


def test_rejected_claim_cannot_retire_someone_elses_payload(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    report = dict(batch_id="1"*64, attempt_id=uid(), sha256="a"*64)
    request = f.claim(stream=dict(slot=1, unlinked=[report]))
    with pytest.raises(ValueError, match="unbound"):
        f.central.claim_batch("w", request)
