"""Isolated receiver tests. Native socket paths require Linux; TLS runs everywhere."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
import socket
import ssl
import stat
import sys
import threading
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")
from test_d140_direct import TOKEN
from test_d140_elastic import certificate
from test_d140_intake_overlap import cohort, deposit
from test_d140_receiver_owner import controller, pending
from creeperman.d140 import cloud, transport, unix_ack
from creeperman.d140.common import DEFAULT_LIMITS, database, decode, save, wire
from creeperman.locking import CollectorBusy

linux = pytest.mark.skipif(sys.platform != "linux", reason="Linux SO_PEERCRED and /proc/self/fd")


def test_disconnect_before_request_line_is_quiet_but_dispatch_errors_surface(monkeypatch):
    handler = transport._Handler.__new__(transport._Handler)
    def failed_read(limit):
        raise BrokenPipeError()
    handler.rfile = SimpleNamespace(readline=failed_read)
    handler.handle_one_request()
    assert handler.close_connection

    def failed(*args):
        raise BrokenPipeError()
    handler.rfile = SimpleNamespace(readline=lambda limit: b"POST /v1/ack_batch HTTP/1.0\r\n")
    handler.command = "POST"
    monkeypatch.setattr(handler, "parse_request", lambda: True)
    monkeypatch.setattr(handler, "do_POST", failed)
    with pytest.raises(BrokenPipeError):
        handler.handle_one_request()


def configured(root):
    f, intake, box, items = cohort(root, 2)
    for item in items:
        deposit(intake, item)
    assert intake.account("w") == 2
    pem, key = certificate(root)
    (root / "consumer.token").write_text(TOKEN["pc"], encoding="ascii")
    listen = dict(host="127.0.0.1", port=8443, cert_file=pem.name, key_file=key.name,
                  token_files={"pc": "consumer.token"}, ack_unix=True)
    c = controller(f, intake, box, listen)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem, key)
    return c, SimpleNamespace(frontier=f.central, limits=f.limits, tokens=TOKEN, context=context)


@contextmanager
def pairs(monkeypatch, owner):
    """Substitute only the local stream and Linux credential checks for Windows."""
    futures = []
    with monkeypatch.context() as patch:
        patch.setattr(unix_ack, "socket", SimpleNamespace(AF_UNIX=123))
        patch.setattr(unix_ack.socketserver.TCPServer, "__init__", lambda *a, **k: None)
        listener = unix_ack._Listener("unused", owner)
    assert listener.tokens == {"pc": TOKEN["pc"]}

    def answer(raw):
        try:
            with raw, owner.context.wrap_socket(raw, server_side=True) as tls:
                transport._Handler(tls, ("local-ack", 0), listener)
        except (ConnectionAbortedError, ConnectionResetError, ssl.SSLEOFError):
            # A client rejecting the pin may close before the server finishes TLS.
            pass

    def pair(root, timeout):
        assert root == owner.frontier.path.parent
        a, b = socket.socketpair()
        a.settimeout(timeout)
        b.settimeout(timeout)
        futures.append(pool.submit(answer, b))
        return a

    with ThreadPoolExecutor(1) as pool:
        monkeypatch.setattr(unix_ack, "_connect", pair)
        yield
    for future in futures:
        future.result()


def guard(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("receiver attempted another writer, registry authorization or TCP")
    monkeypatch.setattr(cloud, "socket", SimpleNamespace(socket=unexpected, AF_INET=2, AF_INET6=10))
    monkeypatch.setattr(cloud.Node, "frontier", unexpected)
    monkeypatch.setattr(transport.registry, "authenticate", unexpected)
    monkeypatch.setattr(socket, "create_connection", unexpected)


def test_only_ack_with_pinned_tls_consumer_token_and_local_database(tmp_path, monkeypatch):
    c, owner = configured(tmp_path)
    guard(monkeypatch)
    client = c.frontier().client
    assert client.ack_root == owner.frontier.path.parent
    assert client.context.verify_mode == ssl.CERT_REQUIRED and client.context.check_hostname
    with pytest.raises(ValueError, match="only accepts ACK"):
        client.claim_batch("w", {})
    with pairs(monkeypatch, owner), owner.frontier._writers.serving():
        # A raw local peer also cannot access a second HTTP route.
        for method, path in [("GET", "/v1/list_pending"), ("POST", "/v1/claim_batch"),
                             ("POST", "/v1/report_batch"), ("GET", "/ops"), ("GET", "/v1/ack_batch")]:
            conn = unix_ack.LocalTLS(client.ack_root, client.url.hostname, client.url.port,
                                     context=client.context, timeout=5)
            try:
                conn.request(method, path, headers={"Authorization": "Bearer " + TOKEN["pc"]})
                with conn.getresponse() as response:
                    assert response.status == 404
            finally:
                conn.close()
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
            patch.setattr(client, "ack_batch", lambda actor, body:
                          {"received": [r["batch_id"] for r in body["receipts"]]})
            with pytest.raises(ValueError, match="foreign Frontier ACK"):
                c.receiver()
        assert pending(c) == saved
        assert c.receiver()["acked"] == 2
        assert len(c.inbox.ready(4)) == 2


def test_lost_reply_replays_through_original_writer(tmp_path, monkeypatch):
    c, owner = configured(tmp_path)
    guard(monkeypatch)
    writer = owner.frontier._writers
    original, calls = writer._transaction, []

    def observed(*args):
        calls.append(threading.current_thread().name)
        return original(*args)

    monkeypatch.setattr(writer, "_transaction", observed)
    client = c.frontier().client
    ack, requests = client.ack_batch, []

    def lost(actor, body):
        requests.append(wire(body))
        result = ack(actor, body)
        if len(requests) == 1:
            raise ConnectionResetError
        return result

    monkeypatch.setattr(client, "ack_batch", lost)
    with pairs(monkeypatch, owner), writer.serving():
        with pytest.raises(cloud._ReceiverBusy):
            c.receiver()
        request = pending(c)
        assert c.receiver()["acked"] == 2
        assert requests == [wire(request)] * 2
        assert len(calls) == 2 and all(t.startswith("frontier-db") for t in calls)
        with database(owner.frontier.path) as db:
            assert db.execute("SELECT count(*) FROM operations WHERE method='ack_batch'").fetchone()[0] == 1


def test_local_mode_is_opt_in_and_fails_closed(tmp_path, monkeypatch):
    c, owner = configured(tmp_path)
    guard(monkeypatch)
    c.cfg["ack_via_frontier"] = False
    with pytest.raises(ValueError, match="Frontier owner"):
        c.frontier()
    c.cfg.clear()
    cfg = decode(c.fcfg.read_bytes())
    cfg["listen"]["ack_unix"] = "false"
    save(c.fcfg, cfg, replace=True)
    with pytest.raises(ValueError, match="boolean"):
        c.frontier()
    with pytest.raises(ValueError, match="pinned TLS"):
        transport.Client("http://127.0.0.1", TOKEN["pc"], ack_root=tmp_path)
    with pytest.raises(ValueError, match="TLS Frontier"):
        transport.Server(("127.0.0.1", 0), TOKEN, frontier=owner.frontier, ack_unix=True)


def test_peer_requires_same_effective_uid(monkeypatch):
    monkeypatch.setattr(unix_ack, "os", SimpleNamespace(geteuid=lambda: 1000))
    monkeypatch.setattr(unix_ack, "socket", SimpleNamespace(SOL_SOCKET=1, SO_PEERCRED=17))
    for uid in (0, 1000, 1001):
        def creds(level, option, length):
            assert (level, option, length) == (1, 17, 12)
            return unix_ack._CRED.pack(202, uid, 1000)
        peer = SimpleNamespace(getsockopt=creds)
        if uid == 1000:
            unix_ack._peer(peer)
        else:
            with pytest.raises(PermissionError):
                unix_ack._peer(peer)


@linux
def test_linux_long_path_missing_server_stale_inode_and_restart(tmp_path, monkeypatch):
    root = tmp_path / ("nested" * 18)
    root.mkdir()
    c, owner = configured(root)
    guard(monkeypatch)
    directory = owner.frontier.path.parent / ".ack-local"
    path = directory / "ack.sock"
    assert len(os.fsencode(path)) > 108
    with pytest.raises(cloud._ReceiverBusy):
        c.receiver()
    saved = pending(c)
    with unix_ack._directory(owner.frontier.path.parent, create=True) as (_, _, address):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as dead:
            dead.bind(address)
    assert path.is_socket()
    with owner.frontier._writers.serving():
        with unix_ack.serving(owner):
            assert stat.S_IMODE(directory.stat().st_mode) == 0o700
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
            assert path.stat().st_uid == os.geteuid()
            with pytest.raises(CollectorBusy), unix_ack.serving(owner):
                pytest.fail("second owner")
        assert not path.exists()
        assert pending(c) == saved
        with unix_ack.serving(owner):
            assert c.receiver()["acked"] == 2
        assert len(c.inbox.ready(4)) == 2 and not path.exists()


@linux
def test_linux_preserves_foreign_swapped_and_live_paths(tmp_path):
    owner = SimpleNamespace(frontier=SimpleNamespace(path=tmp_path / "frontier.sqlite", consumer="pc"),
                            limits=DEFAULT_LIMITS, tokens=TOKEN, context=object())
    directory = tmp_path / ".ack-local"
    path = directory / "ack.sock"
    directory.mkdir(mode=0o700)
    directory.chmod(0o755)
    with pytest.raises(ValueError, match="private"), unix_ack.serving(owner):
        pytest.fail("non-private parent")
    directory.chmod(0o700)
    path.symlink_to(tmp_path / "absent")
    with pytest.raises(ValueError, match="foreign"), unix_ack.serving(owner):
        pytest.fail("symlink")
    assert path.is_symlink()
    path.unlink()
    with unix_ack._directory(tmp_path) as (_, _, address):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as active:
            active.bind(address)
            active.listen()
            with pytest.raises(CollectorBusy), unix_ack.serving(owner):
                pytest.fail("live socket")
            assert path.is_socket()
        with unix_ack.serving(owner):
            path.unlink()
            path.write_bytes(b"replacement")
        assert path.read_bytes() == b"replacement"
        with pytest.raises(ValueError, match="foreign"), unix_ack.serving(owner):
            pytest.fail("regular file")
