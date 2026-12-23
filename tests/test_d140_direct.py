"""Authenticated direct delivery, including both sides of the uncertain ACK window."""
import io
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx
from creeperman.d140 import direct, history, local, transport
from creeperman.d140.common import MIB, Limits, database, fingerprint, uid, wire
from creeperman.d140.inbox import Inbox
from creeperman.d140.worker import Worker

TOKEN = {"w": "a"*40, "peer": "b"*40, "pc": "c"*40}


def prepare(root, *, reserve=0):
    f = Fleet(root, limits=Limits(records=1))
    intake = direct.Intake(f.central, root/"spool", nodes=["w"], reserve=reserve)
    inbox = Inbox(root/"authority", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, limits=f.limits, clock=f.clock)
    return f, intake, inbox


@contextmanager
def server(fleet, intake):
    with transport.Server(("127.0.0.1", 0), TOKEN, frontier=fleet.central, limits=fleet.limits, intake=intake) as svc:
        thread = threading.Thread(target=svc.serve_forever, args=(.02,))
        thread.start()
        try:
            yield transport.Client("http://127.0.0.1:" + str(svc.server_address[1]), TOKEN["w"], limits=fleet.limits)
        finally:
            svc.shutdown()
            thread.join(10)


def staged(f):
    f.enqueue(cdx() + cdx("two.org"))

    def crash(report):
        raise ConnectionError("no response")

    f.worker._send = crash
    with pytest.raises(ConnectionError):
        f.worker.tick()
    assert f.box.journal()[0] == "REPORT"
    report = f.box.journal()[1]
    header, length = direct.envelope(report, f.limits)
    payload = b"".join(direct.stream(f.box, report, header))
    assert len(payload) == length
    return report, payload


def test_empty_http_claim_wakes_for_ready_without_holding_writer(tmp_path):
    f, intake, _ = prepare(tmp_path)
    f.central.clock = time.time
    f.central.idle_seconds = 45
    with server(f, intake) as client, ThreadPoolExecutor(max_workers=1) as pool:
        request = f.claim()
        started = time.monotonic()
        pending = pool.submit(client.claim_batch, "w", request)
        time.sleep(.1)
        with database(f.central.path, write=True) as db:
            assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
        task = f.enqueue(name="wake")
        answer = pending.result(timeout=3)
        assert time.monotonic() - started < 2
        assert [row["task_id"] for row in answer["tasks"]] == [task]
        assert client.claim_batch("w", request) == answer
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1


def test_empty_http_claim_timeout_and_busy_retry_preserve_request_identity(tmp_path, monkeypatch):
    f, intake, _ = prepare(tmp_path)
    f.central.clock = time.time
    f.central.idle_seconds = 45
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
        request = f.claim()
        with pytest.raises(transport.RemoteError) as failure:
            client.claim_batch("w", request)
        assert failure.value.status == 503
        task = f.enqueue(name="after-busy")
        claimed = client.claim_batch("w", request)
        assert [row["task_id"] for row in claimed["tasks"]] == [task]

        empty_request = f.claim()
        started = time.monotonic()
        empty = client.claim_batch("w", empty_request)
        assert not empty["tasks"] and .5 <= time.monotonic() - started < 3
        assert client.claim_batch("w", empty_request) == empty
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1


def test_http_custody_does_not_wait_for_settlement_or_control_writer(tmp_path):
    f, intake, inbox = prepare(tmp_path)
    report, raw = staged(f)
    with server(f, intake) as client:
        with database(f.central.path, write=True) as db:
            reply = client.submit_batch(f.box, report)
            assert reply["deposit"] == fingerprint(report)
            assert db.execute("SELECT reported FROM attempts").fetchone()[0] is None
            assert not db.execute("SELECT 1 FROM batches").fetchone()
        # The reply was lost. The retry must not call the original at all.
        retry = Worker(f.box, client, inputs=tmp_path/"offline", limits=f.limits, push=True)
        result = retry.tick()
        assert result["accepted"] == reply["accepted"]
        assert not list(f.box.directory.glob("*.ndjson.zst"))
        assert f.box.capacity()["used"] == 0
        intake.account("w")
        assert not f.pending()
        assert direct.absorb(f.central, intake.root, inbox) == dict(deposits=1, frames=2, acked=2, errors=[])
        assert direct.absorb(f.central, intake.root, inbox)["frames"] == 0
        assert intake.receive("w", io.BytesIO(raw), len(raw)) == reply
        assert retry.tick(paused=True)["acked"] == 2
        assert retry.tick(paused=True)["cleaned"] == 2
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 2
    with database(f.box.path) as db:
        assert not db.execute("SELECT 1 FROM files").fetchone()
        assert not db.execute("SELECT 1 FROM anomalies").fetchone()
    assert not list(intake.ready.rglob("report.json"))
    assert not list(intake.queue.iterdir())


@pytest.mark.parametrize("error", ["tampered", "unauthorized", "truncated", "size", "manifest", "grant", "duplicate",
                                   "false_receipt", "disk", "route", "cost", "request_id", "pace", "network", "retention"])
def test_no_unbound_cleanup_or_writes(tmp_path, error):
    f, intake, inbox = prepare(tmp_path, reserve=2**62 if error == "disk" else 0)
    body, raw = staged(f)
    changed = b""
    if error == "manifest":
        body["batches"][0]["node_id"] = "peer"
    if error == "grant":
        body["grant_id"] = uid()
    if error == "request_id":
        with database(f.central.path) as db:
            body["request_id"] = db.execute("SELECT request_id FROM operations LIMIT 1").fetchone()[0]
    if error == "cost":
        body["cost"]["requests"] = 99
    if error == "pace":
        body["cost"]["pace"] = {"count": 999}
    if error == "network":
        body["cost"]["network"] = {"header_ns": -1}
    if error == "retention":
        body["retain_input"] = uid()
    if error == "route":
        body["task_id"] = "../../test"
    if error == "duplicate":
        body["batches"][1] = body["batches"][0]
    if error == "false_receipt":
        response = {"attempt_id": body["attempt_id"], "accepted": [m["batch_id"] for m in body["batches"]]}
        with pytest.raises(ValueError, match="unbound custody"):
            f.box.accept_report(body, response, direct=True)
    else:
        changed = b"".join(direct.stream(f.box, body, direct.envelope(body, f.limits)[0]))
        data = changed[:-1] if error == "truncated" else (
            changed[:-1] + bytes([changed[-1] ^ 1]) if error == "tampered" else changed)
        with pytest.raises((ValueError, BlockingIOError)):
            intake.receive("peer" if error == "unauthorized" else "w", io.BytesIO(data),
                           len(changed) + (error == "size"))
    assert not list(intake.ready.rglob("report.json"))
    assert not list(intake.tmp.iterdir())
    assert f.box.journal()[0] == "REPORT" and f.box.cleanup() == 0
    assert len(list(f.box.directory.glob("*.ndjson.zst"))) == 2
    assert not inbox.ready(5) and not f.pending()


def test_concurrent_lost_reply_and_reuse_after_handback(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from d140_support import config
    f, intake, inbox = prepare(tmp_path)
    settings = config(tmp_path)
    history.freeze(inbox.root, settings, isolation="retained_only")
    report, raw = staged(f)
    with ThreadPoolExecutor(max_workers=6) as pool:
        replies = list(pool.map(lambda _: intake.receive("w", io.BytesIO(raw), len(raw)), range(7)))
    assert len({wire(reply) for reply in replies}) == 1
    # Durable evidence is sufficient after the collector disappears.
    f.box.accept_report(report, replies[0], direct=True)
    f.box.recover()
    assert not list(f.box.directory.glob("*.ndjson.zst"))
    reboot = direct.Intake(f.central, intake.root, nodes=["w"], reserve=0)
    assert reboot.account("w") == 1
    assert reboot.account("w") == 0
    assert direct.absorb(f.central, reboot.root, inbox)["acked"] == 2
    first = local.consume(inbox, settings, processes=1)
    assert first["state"] == "consumed" and len(first["batches"]) == 2
    assert local.consume(inbox, settings, processes=1)["state"] == "idle"
    assert reboot.receive("w", io.BytesIO(raw), len(raw)) == replies[0]
    assert direct.absorb(f.central, reboot.root, inbox)["deposits"] == 0
    changed = dict(report, reason="changed")
    altered = b"".join([direct.envelope(changed, f.limits)[0], raw[4+len(wire(report)):]])
    with pytest.raises(ValueError, match="changed deposit"):
        reboot.receive("w", io.BytesIO(altered), len(altered))


def test_missing_or_failed_frames_and_gap_replay(tmp_path, monkeypatch):
    f, intake, inbox = prepare(tmp_path)
    r, raw = staged(f)
    intake.receive("w", io.BytesIO(raw), len(raw))
    intake.account("w")
    with monkeypatch.context() as ctx:
        ctx.setattr(inbox, "_receipt_file", lambda entry, **options: (_ for _ in ()).throw(OSError("power")))
        assert direct.absorb(f.central, intake.root, inbox)["errors"]
    with monkeypatch.context() as ctx:
        ctx.setattr(f.central, "ack_batch", lambda *args: (_ for _ in ()).throw(OSError("power")))
        with pytest.raises(OSError):
            direct.absorb(f.central, intake.root, inbox)
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 2
    assert len(inbox.ready(16)) == 2


def test_push_without_any_frame_reports_cost(tmp_path):
    f, intake, inbox = prepare(tmp_path)
    f.enqueue()
    with server(f, intake) as client:
        worker = Worker(f.box, client, inputs=tmp_path/"missing", limits=f.limits, push=True)
        assert worker.tick()["accepted"] == []
        intake.account("w")
        assert direct.absorb(f.central, intake.root, inbox) == dict(deposits=1, acked=0, frames=0, errors=[])
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM direct_reports").fetchone()[0] == 1
        assert db.execute("SELECT reported FROM attempts").fetchone()[0] is not None
