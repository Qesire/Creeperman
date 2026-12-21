"""Independent durable claims sharing one RPC and one writer turn."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
import threading
import time

import pytest

pytest.importorskip("zstandard")

from d140_support import cdx
from test_d140_channels import fixture
from test_d140_direct import TOKEN
from test_d140_elastic import certificate, running
from creeperman.d140 import channels, claim_groups as cg, direct, transport
from creeperman.d140.common import database, uid, wire, MIB


def prepared(node, stack, n, *, ram=4*1024*MIB):
    jobs = channels.open_jobs(node, stack, n)
    for w in jobs.values():
        w.box.pool_size = lambda: (n, 1)
    peers = [(w.frontier, w.box.prepare_claim(w.limits, False, capabilities=["cdxj"], memory=ram))
             for w in jobs.values()]
    return jobs, peers


def setup(tmp_path, n=4, *, online=False):
    f, intake, box, node = fixture(tmp_path)
    for i in range(n):
        f.enqueue(cdx(f"slot{i}.org"), str(i), online=online)
    node.client = lambda cfg: f.central
    return f, intake, box, node


def pack(peers):
    return dict(version=cg.VERSION, claims=[body for _, body in peers])


def counts(f):
    with database(f.central.path) as db:
        return tuple(db.execute("""SELECT (SELECT count(*) FROM attempts),
            (SELECT count(*) FROM operations WHERE method='claim_batch'),
            (SELECT count(*) FROM tasks WHERE state='LEASED')""").fetchone())


def test_every_new_or_recovered_slot_inherits_the_primary_source_opener(tmp_path):
    _, _, _, node = setup(tmp_path, 0)
    def opener(*a, **kw):
        pytest.fail("did not request a source")
    original = node.job
    def configured(command):
        job = original(command)
        job.__self__.opener = opener
        return job
    node.job = configured
    for n in (3, 1):
        with ExitStack() as stack:
            jobs = channels.open_jobs(node, stack, n)
            assert len(jobs) == 3 and all(w.opener is opener for w in jobs.values())


def test_group_racing_single_slot_and_bad_child_rollback(tmp_path):
    f, _, _, node = setup(tmp_path)
    with ExitStack() as stack:
        _, peers = prepared(node, stack, 4)
    message = pack(peers[:2])
    with f.central._writers.serving(), ThreadPoolExecutor(4) as threads:
        grouped = [threads.submit(cg.process, f.central, "w", message) for _ in range(2)]
        single = [threads.submit(f.central.claim_batch, "w", body) for _, body in peers[:2]]
        first, second = [job.result(5) for job in grouped]
        assert first == second and not first["more"]
        for (_, body), job in zip(peers, single):
            assert first["replies"][body["request_id"]] == job.result(5)
    assert counts(f) == (2, 2, 2)
    bad = (f.central, dict(peers[1][1], memory_available_bytes=2*MIB))
    with pytest.raises(ValueError, match="conflicting request_id"):
        cg.process(f.central, "w", pack([peers[2], bad]))
    assert counts(f) == (2, 2, 2)
    with database(f.central.path) as db:
        assert db.execute("SELECT request_id FROM conflicts").fetchone()[0] == bad[1]["request_id"]
    assert len(cg.process(f.central, "w", pack(peers))["replies"]) == 4
    assert counts(f) == (4, 4, 4)


def test_shared_ram_and_actual_provider_restriction_are_checked_between_siblings(tmp_path):
    f, _, _, node = setup(tmp_path / "ram")
    with ExitStack() as stack:
        _, peers = prepared(node, stack, 4, ram=(224+2*48+4)*MIB)
    group = cg.process(f.central, "w", pack(peers))
    results = list(group["replies"].values())
    assert [len(r["tasks"]) for r in results] == [1, 1, 0, 0]
    assert {r["retry_reason"] for r in results[2:]} == {"memory_pressure"}
    assert counts(f) == (2, 4, 2)
    f, _, _, node = setup(tmp_path / "budget", online=True)
    with ExitStack() as stack:
        _, peers = prepared(node, stack, 4)
    group = cg.process(f.central, "w", pack(peers))
    assert sum(len(r["tasks"]) for r in group["replies"].values()) == 1
    assert counts(f) == (1, 4, 1)


def test_bound_response_rolls_back_first_nonfitting_child(tmp_path):
    f, _, _, node = setup(tmp_path, 6)
    f.central.limits = node.limits = replace(node.limits, rpc=8192)
    with ExitStack() as stack:
        _, peers = prepared(node, stack, 6)
    message = pack(peers)
    assert len(wire(message)) < node.limits.rpc
    first = cg.process(f.central, "w", message)
    n = len(first["replies"])
    assert 0 < n < 6 and first["more"] and len(wire(first)) <= node.limits.rpc
    assert list(first["replies"]) == [r["request_id"] for _, r in peers[:n]]
    assert counts(f) == (n, n, n)
    assert cg.process(f.central, "w", message) == first
    assert counts(f) == (n, n, n)
    for _, request in peers:
        assert len(f.central.claim_batch("w", request)["tasks"]) == 1
    assert counts(f) == (6, 6, 6)


def test_reject_duplicate_slot_request_foreign_node_renewal_and_discovery(tmp_path):
    f, _, _, node = setup(tmp_path, 2)
    with ExitStack() as stack:
        _, peers = prepared(node, stack, 2)
    first, second = [body for _, body in peers]
    for changes in [dict(stream=first["stream"]), dict(request_id=first["request_id"]),
                    dict(node_id="peer"), dict(renew={}), dict(discovery={}), dict(limit=2)]:
        with pytest.raises(ValueError):
            cg.process(f.central, "w", dict(version=cg.VERSION, claims=[first, dict(second, **changes)]))
    assert counts(f) == (0, 0, 0)


def test_tls_lost_group_reply_partial_local_accept_then_restart(tmp_path, monkeypatch):
    f, intake, box, node = setup(tmp_path)
    pem, key = certificate(tmp_path)
    server = transport.Server(("127.0.0.1", 0), TOKEN, frontier=f.central, intake=intake,
                              limits=f.limits, cert_file=pem, key_file=key)
    with running(server) as url:
        node.client = lambda cfg: transport.Client(url, TOKEN["w"], ca_file=pem, limits=f.limits)
        pool = cg.Batches(node.limits, threading.BoundedSemaphore(2))
        with ExitStack() as stack:
            jobs, peers = prepared(node, stack, 4)
            client, body = peers[0]
            first = pool.single(client, "w", body)
            assert pool.enabled
            other = transport.Client(url, TOKEN["peer"], ca_file=pem)
            with pytest.raises(ValueError, match="different slot authorities"):
                client.claim_slots([peers[0], (other, peers[1][1])])
            with pytest.raises(transport.RemoteError) as denied:
                other._rpc(cg.ROUTE, pack(peers))
            assert denied.value.status == 403
            original = transport.Client.claim_slots
            sent = []
            def lost(client, members):
                sent.append(original(client, members))
                raise ConnectionError("lost after commit")
            with monkeypatch.context() as patch, ThreadPoolExecutor(4) as runner:
                patch.setattr(transport.Client, "claim_slots", lost)
                wave = cg.Group(pool)
                pool.rtt = 10.
                calls = [channels.Calls(c, pool.semaphore, batches=pool) for c, _ in peers]
                for c in calls:
                    c.begin_tick(wave)
                wave.seal()
                futures = [runner.submit(c.claim_batch, "w", req) for c, (_, req) in zip(calls, peers)]
                for future in futures:
                    with pytest.raises(ConnectionError, match="lost"):
                        future.result(8)
            assert len(sent) == 1 and counts(f) == (4, 4, 4)
            assert all(worker.box.journal()[0] == "CLAIM" for worker in jobs.values())
            response = client.claim_slots(peers)
            assert response == sent[0] and response["replies"][body["request_id"]] == first
            assert all(c.server_time() >= time.time()-2 for c, _ in peers)
            # Only the first journal changed to RUN before power loss.
            jobs[0].box.accept_claim(body, first, node.limits)
        with ExitStack() as stack:
            resumed = channels.open_jobs(node, stack, 1)
            assert len(resumed) == 4
            replies = [w.tick() for w in resumed.values()]
            assert replies[0]["reason"] == "interrupted"
            assert [r["state"] for r in replies[1:]] == ["complete"] * 3
        intake.account("w")
        assert counts(f)[:2] == (4, 4)
        assert direct.absorb(f.central, intake.root, box)["acked"] == 3


def test_missing_advertisement_and_rolling_downgrade_keep_single_claims():
    class Legacy:
        def __init__(self):
            self.requests = []
            self.groups = 0

        def claim_batch(self, node, body):
            self.requests.append(body["request_id"])
            return dict(tasks=[])

        def claim_slots(self, members):
            self.groups += 1
            raise transport.RemoteError(404)
    client = Legacy()
    pool = cg.Batches(transport.DEFAULT_LIMITS, threading.BoundedSemaphore(1))
    requests = [dict(node_id="w", request_id=uid(), limit=1, stream={"slot": n}) for n in range(3)]
    assert not pool.single(client, "w", requests[0])["tasks"] and not pool.enabled
    pool.enabled, pool.rtt = True, 5.
    wave = cg.Group(pool)
    wave.schedule()
    wave.schedule()
    wave.seal()
    with ThreadPoolExecutor(2) as runner:
        jobs = [runner.submit(wave.claim, client, "w", body) for body in requests[1:]]
        assert all(not job.result(5)["tasks"] for job in jobs)
    assert client.groups == 1 and not pool.enabled
    assert sorted(client.requests) == sorted(r["request_id"] for r in requests)
