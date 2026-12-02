from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import http.client
import io
import json
from pathlib import Path
import runpy
import socket
import threading

import pytest

from creeperman import optical_hub
from creeperman import replica_inbox as inbox


TOKEN = "replica-token-" * 3


@contextmanager
def serve(tmp_path, enabled=True):
    directory = tmp_path / "received"
    with optical_hub.open_server(tmp_path / "optical.sqlite", TOKEN, port=0,
                                 replica_inbox=directory if enabled else None) as server:
        job = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        job.start()
        try:
            yield server.server_address[:2], directory
        finally:
            server.shutdown()
            job.join(5)


def request(addr, method, digest, data=None, token=TOKEN, **headers):
    with closing(http.client.HTTPConnection(*addr, timeout=5)) as conn:
        conn.request(method, "/v1/replica/" + digest, body=data,
                     headers={"Authorization": "Bearer " + token, **headers})
        with conn.getresponse() as resp:
            return resp.status, resp.getheader("ETag"), resp.read()


def test_auth_bound_and_collision_safe_atomic_upload(tmp_path):
    body = b"an immutable payload" * 50
    digest = hashlib.sha256(body).hexdigest()
    with serve(tmp_path, False) as (addr, directory):
        assert request(addr, "PUT", digest, body)[0] == 404 and not directory.exists()
        packet = tmp_path / (digest + ".cdxr.gz")
        packet.write_bytes(body)
        with pytest.raises(ValueError, match="replica inbox unavailable"):
            inbox.deliver(f"http://{addr[0]}:{addr[1]}", packet, TOKEN)
    with serve(tmp_path) as (addr, directory):
        assert request(addr, "HEAD", digest)[0] == 404
        assert request(addr, "HEAD", digest, token="wrong")[0] == 401
        assert request(addr, "PUT", digest, body, token="wrong")[0] == 401
        assert request(addr, "PUT", digest, b"bad")[0] == 422
        assert request(addr, "PUT", digest, b"", **{"Content-Length": str(inbox.packet_limit() + 1)})[0] == 413
        assert request(addr, "PUT", "../escape", body)[0] == 404
        assert list(directory.iterdir()) == []
        with pytest.raises(ValueError, match="truncated"):
            inbox.receive(directory, digest, io.BytesIO(body[:10]), len(body))
        assert not list(directory.iterdir())
        with ThreadPoolExecutor(2) as pool:
            a, b = pool.map(lambda _: request(addr, "PUT", digest, body), range(2))
        assert sorted(r[0] for r in [a, b]) == [200, 201]
        assert a[1:] == b[1:] == ('"' + digest + '"', b"")
        packet, = directory.iterdir()
        assert packet.name == digest + ".cdxr.gz" and packet.read_bytes() == body
        assert request(addr, "HEAD", digest) == (200, '"' + digest + '"', b"")
        packet.write_bytes(b"corrupt")
        assert request(addr, "HEAD", digest)[0] == 409
        assert request(addr, "PUT", digest, body)[0] == 409
        assert packet.read_bytes() == b"corrupt"


def test_real_cli_delivery_lost_confirmation_resumes_without_duplicate_put(tmp_path, monkeypatch, capsys):
    from creeperman import replica_transfer

    make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]
    baseline, audit, model, _ = make(tmp_path / "authority")
    shard = tmp_path / "disk" / "first.cdxj"
    shard.parent.mkdir()
    shard.write_bytes(b'- 19970101000000 {"url":"http://preserved.example/"}\n')
    outbox = tmp_path / "disk-outbox"
    replica_transfer.pack_directory(shard.parent, baseline, audit, model, tmp_path / "index",
                                    "disk-A", "independent edition", outbox)
    packet, = outbox.glob("*.cdxr.gz")
    original = optical_hub._Handler.end_headers
    puts = []

    def lose_first_put_reply(handler):
        if handler.command == "PUT" and not puts:
            puts.append(handler.path)
            handler.close_connection = True
            handler.connection.shutdown(socket.SHUT_RDWR)
            return
        return original(handler)

    monkeypatch.setattr(optical_hub._Handler, "end_headers", lose_first_put_reply)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    with serve(tmp_path) as (addr, directory):
        cli = ["deliver", "--hub", f"http://{addr[0]}:{addr[1]}", "--packet", str(outbox)]
        inbox.main(cli)
        result = json.loads(capsys.readouterr().out)
        assert result == {"uploaded": 1, "skipped": 0, "body_bytes": packet.stat().st_size, "retries": 1, "reconciled": 1}
        inbox.main(cli)
        assert json.loads(capsys.readouterr().out) == {"uploaded": 0, "skipped": 1, "body_bytes": 0, "retries": 0, "reconciled": 0}
        received, = directory.glob("*.cdxr.gz")
        assert len(puts) == 1 and received.name == packet.name and received.read_bytes() == packet.read_bytes()
