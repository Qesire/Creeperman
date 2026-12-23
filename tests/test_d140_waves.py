"""Actual TLS release replay, bounded multiplexing and PDF fault containment."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from threading import BoundedSemaphore, Event
import time

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import claim_groups as cg, pacing, transport
from creeperman.d140.common import database, DEFAULT_LIMITS, uid
from d140_support import Fleet, cdx
from test_d140_claim_groups import setup, prepared, certificate, running, TOKEN
from test_d140_pacing import sample


def test_one_corrupt_member_does_not_break_the_next_slot(tmp_path, monkeypatch):
    errors = pytest.importorskip("pypdf.errors")
    f = Fleet(tmp_path)
    f.enqueue()
    f.enqueue(cdx("two.org"), name="other")

    def bad(lease, cost):
        f.worker.parsing = True
        raise errors.PdfReadError("More than one /FontFile found")

    gate = BoundedSemaphore(1)
    gate.acquire()
    f.worker.parse_gate = gate
    with monkeypatch.context() as patch:
        patch.setattr(f.worker, "_run", bad)
        first = f.worker.tick()
        assert first["state"] == "blocked" and first["reason"] == "invalid_input_PdfReadError"
        assert not first["accepted"] and gate.acquire(False)
        gate.release()
    assert f.worker.tick()["state"] == "complete"
    with database(f.central.path) as db:
        assert sorted(x[0] for x in db.execute("SELECT outcome FROM attempts")) == ["blocked", "complete"]


def test_non_member_media_error_remains_retryable(tmp_path, monkeypatch):
    from creeperman.media_reader import MediaError
    f = Fleet(tmp_path)
    f.enqueue()

    def bad(lease, cost):
        raise MediaError("temporary range failure")

    monkeypatch.setattr(f.worker, "_run", bad)
    result = f.worker.tick()
    assert result["state"] == "retry" and result["reason"] == "MediaError"


def release_body(lease):
    return dict(attempt_id=lease["attempt_id"], grant_id=lease["grant"]["grant_id"],
                task_id=lease["task_id"], stage="verify", progress=1, network_done=pacing.network_cost(sample()))


def test_release_uses_the_original_operation_and_an_independent_protocol(tmp_path):
    f, intake, box, node = setup(tmp_path, 4, online=True)
    pem, key = certificate(tmp_path)
    server = transport.Server(("127.0.0.1", 0), TOKEN, frontier=f.central, intake=intake,
                              limits=f.limits, cert_file=pem, key_file=key)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=4")
    with running(server) as url, ExitStack() as stack:
        node.client = lambda cfg: transport.Client(url, TOKEN["w"], ca_file=pem)
        jobs, peers = prepared(node, stack, 4)
        lead, _ = peers[0]
        result = lead.claim_slots(peers)
        renew = []
        for i, (client, body) in enumerate(peers):
            assert client.slot_claims and client.slot_releases
            item = result["replies"][body["request_id"]]
            lease, = item["tasks"]
            jobs[i].box.accept_claim(body, item, node.limits)
            renew.append((client, jobs[i].box.prepare_claim(node.limits, True, renew=release_body(lease))))
        bad = renew[-1][1].copy()
        bad["renew"] = dict(bad["renew"], grant_id=uid())
        with pytest.raises(transport.RemoteError):
            lead.release_slots(renew[:-1] + [(lead, bad)])
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM network_finished").fetchone()[0] == 0
        result = lead.release_slots(renew)
        assert result == lead.release_slots(renew)
        for i, (client, body) in enumerate(renew):
            reply = result["replies"][body["request_id"]]
            assert reply == client.claim_batch("w", body)
            assert reply["renewal"]["active"] and reply["tasks"] == []
            jobs[i].box.accept_claim(body, reply)
            assert not jobs[i].box.pending_renewal()
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM network_finished").fetchone()[0] == 4
            assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 4
            assert db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 0
        with pytest.raises(transport.RemoteError):
            lead.claim_slots(renew)
        with pytest.raises(transport.RemoteError):
            lead.release_slots(peers)


def test_network_handoff_does_not_include_unrelated_operations():
    body = dict(node_id="w", limit=0, stream={"slot": 0}, renew={"stage": "verify", "network_done": {}})
    assert cg.network_release("w", body)
    for patch in (dict(limit=1), dict(limit=False), dict(renew={}), dict(cleaned_batches=["a"]),
                  dict(ack_after="x"), dict(discovery={}), dict(node_id="b"), dict(stream=None),
                  dict(renew={"stage": "download", "network_done": {}})):
        assert not cg.network_release("w", dict(body, **patch))


def test_followers_coalesce_behind_an_active_request_without_more_sockets():
    limits = replace(DEFAULT_LIMITS, connections=1, page=8)
    pool = cg.Batches(limits, BoundedSemaphore(1))
    assert pool.width() == 1
    pool.enabled, pool.release, pool.rtt = True, True, 8.
    assert pool.width() == 8
    started, finish = Event(), Event()
    calls = []

    class Client:
        def claim_batch(self, node, body):
            calls.append(("single", 1))
            started.set()
            assert finish.wait(8)
            return body["request_id"]

        def release_slots(self, pairs):
            calls.append(("release", len(pairs)))
            return dict(version=cg.RELEASE_VERSION, replies={b["request_id"]: b["request_id"]
                                                          for _, b in pairs}, more=False)
    def submit(n):
        return pool.single(Client(), "w", dict(node_id="w", limit=0, request_id=str(n),
            stream={"slot": n}, renew={"stage":"verify","network_done":{}}))

    with ThreadPoolExecutor(8) as executor:
        first = executor.submit(submit, 0)
        assert started.wait(5)
        rest = [executor.submit(submit, n) for n in range(1, 8)]
        deadline = time.monotonic()+1.5
        try:
            while len(pool.releases.pending) < 7 and time.monotonic() < deadline:
                time.sleep(.001)
        finally:
            finish.set()
        assert first.result(10) == "0"
        assert [r.result(10) for r in rest] == list("1234567")
    assert calls == [("single", 1), ("release", 7)]
    assert not pool.releases.pending and not pool.releases.active
