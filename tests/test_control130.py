"""Verify shutdown boundaries, clock isolation and repeated upstream holds."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
import socket
import threading
import time
from datetime import datetime, timezone

from creeperman import source_hub, source_http_clock, source_inspection as inspection
from creeperman.source_network import NetworkGate
from creeperman.source_queue import SourceQueue
from creeperman.sqlite_runtime import connect
from test_source_hub import TOKEN
from test_source_inspection import _queue, _claim, _receipt
from test_source_inspection_deferral import _intent, _gate
from test_source_queue import task


def test_cooldown_can_extend_again_but_only_for_same_recovery(tmp_path):
    with closing(_queue(tmp_path)) as q:
        inspection.configure(q, {"max_concurrency": "auto"})
        now = q.clock()
        q.clock = lambda: now
        first, = _claim(q)["items"]
        inspection.report(q, "one", first["token"], _receipt(first))
        details = _intent(first)
        _gate(q, tmp_path, first, details)
        def recover():
            return q.recover("one", first["token"], "inspection_deferred", "upstream_cooldown", details)
        ack = recover()
        with q.db:
            q.db.execute("UPDATE d122_mode SET mode=2")
        for seq in range(3):
            now += 60
            with q.db:
                q.db.execute("INSERT OR REPLACE INTO source_network_hosts(host,next_epoch) VALUES('archive.example',?)",
                             (now + 60,))
            res = _claim(q, pull=f"deferred-{seq}", custody_only=True, storage={"available_bytes": 4 << 20})
            assert res["items"] == [] and res["storage"]["continuation_cooldown_skipped"] == 1
            assert recover() == ack
            assert tuple(q.db.execute("SELECT attempts,available FROM source_jobs").fetchone()) == (1, now+60)
        with q.db:
            q.db.execute("UPDATE d122_todo SET prior='different'")
            q.db.execute("UPDATE source_network_hosts SET next_epoch=?", (now+300,))
            assert not q._cooling_continuation(first["id"], "one", now+60)


def test_first_host_seed_never_holds_lease_writer(tmp_path, monkeypatch):
    catalog = tmp_path / "source.db"
    with closing(connect(catalog)) as db, db:
        db.execute("CREATE TABLE attempts(url TEXT, started TEXT)")
        db.execute("CREATE INDEX by_start ON attempts(started)")
        db.execute("INSERT INTO attempts VALUES(?,?)",
                   (task()["source_url"], datetime.fromtimestamp(99, timezone.utc).isoformat()))
    with closing(SourceQueue(tmp_path / "queue", clock=lambda: 100.)) as q:
        q.enqueue(task())
        item, = q.claim("one", 1, ["cdxj"], "first")["items"]
        gate = NetworkGate(catalog, q.path, clock=q.clock, require_lease=True)
        gate.bind_source(item["token"], "one", task()["source_url"])
        blocked, release = threading.Event(), threading.Event()
        original = source_http_clock._historical_start
        def slow(*args):
            blocked.set()
            assert release.wait(8)
            return original(*args)
        monkeypatch.setattr(source_http_clock, "_historical_start", slow)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(gate._reserve, task()["source_url"], item["token"], "one", "source", 5,
                                 request_id="unique")
            try:
                assert blocked.wait(5)
                with closing(connect(q.path, timeout=.05)) as probe, probe:
                    probe.execute("BEGIN IMMEDIATE")
                    assert not probe.execute("SELECT 1 FROM source_network_grants").fetchall()
            finally:
                release.set()
            reply = future.result(timeout=4)
        assert reply["reason"] == "upstream_pacing" and reply["wait_seconds"] == 4
        with closing(connect(catalog)) as db:
            assert not source_http_clock.seed_history(db, task()["source_url"])
            assert tuple(db.execute("SELECT last_started,next_epoch FROM source_http_clocks").fetchone()) == (99, 0)


def test_parked_keepalive_does_not_wait_30s_to_drain(tmp_path):
    with source_hub.open_server(None, tmp_path / "q", TOKEN, port=0) as server:
        loop = threading.Thread(target=server.serve_forever, args=(.02,))
        loop.start()
        conn = HTTPConnection(*server.server_address, timeout=4)
        try:
            conn.request("GET", "/v1/status", headers={"Authorization": "Bearer " + TOKEN})
            resp = conn.getresponse()
            assert resp.status == 200
            resp.read()
            assert conn.sock
            time.sleep(.1)
            start = time.monotonic()
            server.shutdown()
            loop.join(3)
            assert conn.sock.recv(1) == b""
            assert time.monotonic()-start < 3
        finally:
            conn.close()
            if loop.is_alive():
                server.shutdown()
                loop.join(3)


def test_buffered_second_request_survives_and_active_body_drains(tmp_path):
    with source_hub.open_server(None, tmp_path / "q", TOKEN, port=0) as server:
        loop = threading.Thread(target=server.serve_forever, args=(.02,))
        loop.start()
        try:
            with socket.create_connection(server.server_address, timeout=5) as sock:
                request = f"GET /v1/status HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\r\n".encode()
                sock.sendall(request + request.replace(b"\r\n\r\n", b"\r\nConnection: close\r\n\r\n"))
                buf = b"".join(iter(lambda: sock.recv(65536), b""))
                assert buf.count(b"HTTP/1.1 200") == 2
            with socket.create_connection(server.server_address, timeout=5) as sock:
                data = json.dumps({"worker":"one","tokens":[]}).encode()
                header = (f"POST /v1/renew HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n"
                          f"Expect: 100-continue\r\nContent-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n")
                sock.sendall(header.encode())
                assert b"100 Continue" in sock.recv(4096)
                sock.sendall(data[:1])
                server.shutdown()
                sock.sendall(data[1:])
                buf = b"".join(iter(lambda: sock.recv(65536), b""))
                assert b"HTTP/1.1 200" in buf and b'"items":[]' in buf
        finally:
            server.shutdown()
            loop.join(3)
