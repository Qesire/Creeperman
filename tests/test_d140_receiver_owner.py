"""The local direct receiver never needs a second Frontier writer."""
from contextlib import contextmanager, closing
import sqlite3
import threading

import pytest

pytest.importorskip("zstandard")
from test_d140_direct import TOKEN, prepare
from test_d140_elastic import certificate, running
from test_d140_intake_overlap import cohort, deposit
from test_d140_portal import config
from creeperman.d140 import cloud, inbox as receiving, transport
from creeperman.d140.common import database, decode, save, wire


def controller(f, intake, box, listen=None):
    c = cloud.Controller.__new__(cloud.Controller)
    c.root, c.spool, c.inbox, c.control = box.root, intake.root, box, None
    c.fcfg, c.cfg = config(f), {}
    cfg = decode(c.fcfg.read_bytes())
    cfg["state"] = str(f.central.path.parent)
    cfg["direct"] = {"root": str(c.spool), "nodes": ["w"], "reserve": 0}
    if listen:
        cfg["listen"] = listen
    save(c.fcfg, cfg, replace=True)
    return c


@contextmanager
def service(root):
    f, intake, box, items = cohort(root, 2)
    for item in items:
        deposit(intake, item)
    assert intake.account("w") == len(items)
    pem, key = certificate(root)
    (root / "consumer.token").write_text(TOKEN["pc"], encoding="ascii")
    server = transport.Server(("127.0.0.1", 0), TOKEN, frontier=f.central, intake=intake,
                              limits=f.limits, cert_file=pem, key_file=key)
    with running(server):
        listen = dict(host="127.0.0.1", port=server.server_port, cert_file=pem.name,
                      key_file=key.name, token_files={"pc": "consumer.token"})
        yield controller(f, intake, box, listen), f


def pending(c):
    with database(c.inbox.path) as db:
        assert db.execute("SELECT count(*) FROM incoming WHERE state='RECEIVED'").fetchone()[0] == 2
        return decode(db.execute("SELECT request FROM pull").fetchone()[0])


def test_receiver_uses_authenticated_rpc_owner_then_replays_same_request_after_lost_reply(tmp_path, monkeypatch):
    with service(tmp_path) as (c, f):
        def unexpected(*a):
            pytest.fail("receiver attempted to open a second writer")
        monkeypatch.setattr(cloud.Node, "frontier", unexpected)
        owner = f.central._writers
        transaction = owner._transaction
        threads = []
        def observed(*args):
            threads.append(threading.current_thread().name)
            return transaction(*args)
        monkeypatch.setattr(owner, "_transaction", observed)
        client = c.frontier().client
        original, requests = client.ack_batch, []
        def lost(consumer, body):
            requests.append(wire(body))
            response = original(consumer, body)
            if len(requests) == 1:
                raise ConnectionResetError()
            return response
        monkeypatch.setattr(client, "ack_batch", lost)
        with pytest.raises(cloud._ReceiverBusy):
            c.receiver()
        saved = pending(c)
        assert c.receiver()["acked"] == 2
        assert requests == [wire(saved)] * 2
        assert len(threads) == 2 and all(name.startswith("frontier-db") for name in threads)
        with database(f.central.path) as db:
            assert db.execute("SELECT count(*) FROM operations WHERE method='ack_batch'").fetchone()[0] == 1
        assert len(c.inbox.ready(4)) == 2


def test_receiver_counts_durable_progress_across_lost_ack_reply(tmp_path, monkeypatch):
    with service(tmp_path) as (c, f):
        c.status = tmp_path
        c.fence = lambda: None
        stop = threading.Event()
        client = c.frontier().client
        original = client.ack_batch
        requests = []

        def lost_once(consumer, body):
            requests.append(wire(body))
            answer = original(consumer, body)
            if len(requests) == 1:
                raise ConnectionResetError()
            busy = decode((tmp_path/"receiver.json").read_bytes())
            assert busy["state"] == "busy" and busy["total"] == 2 and busy["acked_total"] == 0
            stop.set()
            return answer

        monkeypatch.setattr(client, "ack_batch", lost_once)
        c.run("receiver", stop)
        status = decode((tmp_path/"receiver.json").read_bytes())
        assert len(requests) == 2 and requests[0] == requests[1]
        assert status["state"] == "received" and status["frames"] == 0
        assert status["acked"] == status["acked_total"] == status["total"] == 2
        assert c.run("receiver", threading.Event(), once=True)["acked_total"] == 0


def test_bad_pin_wrong_token_and_uncommitted_ack_never_advance_the_receiver(tmp_path, monkeypatch):
    with service(tmp_path) as (c, f):
        client = c.frontier().client
        with monkeypatch.context() as patch:
            patch.setattr(client, "pin", "0" * 64)
            with pytest.raises(ValueError, match="certificate"):
                c.receiver()
        saved = pending(c)
        with monkeypatch.context() as patch:
            patch.setattr(client, "token", TOKEN["w"])
            with pytest.raises(transport.RemoteError) as error:
                c.receiver()
            assert error.value.status == 403
        with monkeypatch.context() as patch:
            patch.setattr(client, "ack_batch",
                          lambda actor, body: {"received": [r["batch_id"] for r in body["receipts"]]})
            with pytest.raises(ValueError, match="foreign Frontier ACK"):
                c.receiver()
        with monkeypatch.context() as patch:
            def unavailable(*args):
                raise transport.RemoteError(503, 7)
            patch.setattr(client, "ack_batch", unavailable)
            with pytest.raises(cloud._ReceiverBusy) as busy:
                c.receiver()
            assert busy.value.delay == 7
        assert pending(c) == saved
        with database(f.central.path) as db:
            assert not db.execute("SELECT 1 FROM operations WHERE method='ack_batch'").fetchone()
        assert c.receiver()["acked"] == 2


def test_receiver_legacy_and_explicit_mode(tmp_path, monkeypatch):
    f, intake, box = prepare(tmp_path)
    c = controller(f, intake, box)
    monkeypatch.setattr(cloud.Node, "frontier", lambda self: f.central)
    assert c.frontier() is f.central
    c.control = None
    c.cfg["ack_via_frontier"] = True
    with pytest.raises(ValueError, match="missing Frontier"):
        c.frontier()
    cfg = decode(c.fcfg.read_bytes())
    cfg["listen"] = dict(host="192.0.2.1", port=8443, cert_file="unused", token_files={"pc": "unused"})
    save(c.fcfg, cfg, replace=True)
    with pytest.raises(ValueError, match="outside Tailnet"):
        c.frontier()
    c.cfg["ack_via_frontier"] = False
    assert c.frontier() is f.central


def test_empty_poll_and_saved_replay_do_not_wait_for_the_review_writer(tmp_path, monkeypatch):
    f, _, box = prepare(tmp_path)
    @contextmanager
    def reader(path, **kwargs):
        assert not kwargs.get("write")
        with database(path) as db:
            db.execute("PRAGMA busy_timeout=0")
            yield db
    with database(box.path, write=True), monkeypatch.context() as patch:
        patch.setattr(receiving, "database", reader)
        assert box._ack(f.central) == 0
    f.enqueue()
    f.worker.tick()
    entry, = f.pending()
    assert box._select([entry])
    assert not box._receive(entry, {"w": f.box})
    calls = []
    def offline(consumer, body):
        calls.append(wire(body))
        raise ConnectionError()
    with monkeypatch.context() as patch:
        patch.setattr(f.central, "ack_batch", offline)
        with pytest.raises(ConnectionError):
            box._ack(f.central)
        with database(box.path, write=True):
            patch.setattr(receiving, "database", reader)
            with pytest.raises(ConnectionError):
                box._ack(f.central)
    assert len(calls) == 2 and calls[0] == calls[1]
    assert box._ack(f.central) == 1


def test_busy_after_ack_only_retries_the_local_commit(tmp_path, monkeypatch):
    f, _, box = prepare(tmp_path)
    f.enqueue()
    f.worker.tick()
    entry, = f.pending()
    assert box._select([entry])
    assert not box._receive(entry, {"w": f.box})
    attempts, acknowledgments, checks = [], [], []
    original, checked = f.central.ack_batch, receiving.checked
    def sent(*args):
        acknowledgments.append(args)
        return original(*args)
    def verify(*args):
        checks.append(args)
        return checked(*args)
    @contextmanager
    def contended(path, **kwargs):
        if kwargs.get("write") and acknowledgments:
            attempts.append(path)
            if len(attempts) == 1:
                with database(path, write=True), closing(sqlite3.connect(path, timeout=0)) as other:
                    other.execute("BEGIN IMMEDIATE")
        with database(path, **kwargs) as db:
            yield db
    monkeypatch.setattr(receiving, "database", contended)
    monkeypatch.setattr(receiving, "checked", verify)
    monkeypatch.setattr(f.central, "ack_batch", sent)
    assert box._ack(f.central) == 1
    assert len(checks) == len(acknowledgments) == 1 and len(attempts) == 2


def test_replay_lookup_cost_is_bounded_by_the_saved_page(tmp_path, monkeypatch):
    f, _, box = prepare(tmp_path)
    f.enqueue()
    f.worker.tick()
    entry, = f.pending()
    assert box._select([entry])
    assert not box._receive(entry, {"w": f.box})
    def offline(*args):
        raise ConnectionError()
    monkeypatch.setattr(f.central, "ack_batch", offline)
    with pytest.raises(ConnectionError):
        box._ack(f.central)
    with database(box.path, write=True) as db:
        db.executemany("""INSERT INTO incoming(batch_id,entry,state,received)
                        VALUES(?,'{}','RECEIVED',0)""", ((str(i),) for i in range(4000)))
    steps = []
    @contextmanager
    def counted(path, **kwargs):
        with database(path, **kwargs) as db:
            db.set_progress_handler(lambda: steps.append(1) or 0, 100)
            yield db
    monkeypatch.setattr(receiving, "database", counted)
    with pytest.raises(ConnectionError):
        box._ack(f.central)
    assert len(steps) < 30


def test_busy_receiver_retries_but_once_and_nonbusy_errors_propagate(tmp_path):
    c = cloud.Controller.__new__(cloud.Controller)
    c.root = c.status = tmp_path
    c.fence = lambda: None
    stop = threading.Event()
    calls = []
    def receiver():
        calls.append(1)
        if len(calls) == 1:
            exc = sqlite3.OperationalError("conflicting snapshot")
            exc.sqlite_errorcode = sqlite3.SQLITE_BUSY_SNAPSHOT
            raise exc
        state = decode((c.status / "receiver.json").read_bytes())
        assert state["state"] == "busy" and state["reason"] == "SQLITE_BUSY"
        stop.set()
        return {"state": "idle"}
    c.receiver = receiver
    c.run("receiver", stop)
    assert len(calls) == 2
    calls.clear()
    stop.clear()
    with pytest.raises(sqlite3.OperationalError):
        c.run("receiver", stop, once=True)
    def full():
        exc = sqlite3.OperationalError("database or disk full")
        exc.sqlite_errorcode = sqlite3.SQLITE_FULL
        raise exc
    c.receiver = full
    with pytest.raises(sqlite3.OperationalError, match="disk full"):
        c.run("receiver", stop)
