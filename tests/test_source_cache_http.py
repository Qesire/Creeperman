"""Lease-bound original HTTP streams use tiny local fixtures only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import io
from pathlib import Path
import socket
import sqlite3
import threading

import pytest

from creeperman import source_cache, source_hub
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.source_frontier import Frontier
from test_source_cache import register, stored, take, task, legacy_custody_job
from test_source_hub import TOKEN, request
from relevance_fixtures import target_task


@contextmanager
def serving(tmp_path, *, source=None, roots=()):
    with source_hub.open_server(source, tmp_path / "hub", TOKEN, port=0, original_roots=roots) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join(timeout=10)
            assert not thread.is_alive()


def headers(worker, token, **extra):
    return {"X-Worker-ID": worker, "X-Lease-Token": token, **extra}


def custody(server, ref, cache):
    with server.queue() as queue:
        register(queue, ref, cache, "synthetic:" + ref["sha256"], job=legacy_custody_job(queue, ref))
        source_cache.maintain(queue, cache["worker"], 1, [])
        return source_cache.transfer_claim(queue, "receiver", ref["bytes"], "copy")["item"]


def raw_get(server, sha, fields):
    with socket.create_connection(server.server_address[:2], timeout=10) as connection:
        lines = ["GET /v1/objects/" + sha + " HTTP/1.1", "Host: localhost",
                 "Authorization: Bearer " + TOKEN, "Connection: close"]
        lines.extend(key + ": " + value for key, value in fields.items())
        connection.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("ascii"))
        chunks = []
        while block := connection.recv(65536):
            chunks.append(block)
        return b"".join(chunks)


def test_business_and_custody_tokens_are_bound_to_worker_object_and_route(tmp_path):
    first, donor, root = stored(tmp_path, "donor", b"first retained original")
    second, other, _ = stored(tmp_path, "donor", b"another retained original")
    with serving(tmp_path, roots=[root]) as server:
        with server.queue() as queue:
            job, _ = queue.enqueue(task(first))
            register(queue, first, donor, "business-original", job=job)
            business, = take(queue, "parser")["items"]
        transfer = custody(server, second, other)
        business_headers = headers("parser", business["token"])
        transfer_headers = headers("receiver", transfer["token"])
        assert request(server, "GET", "/v1/objects/" + first["sha256"], headers=business_headers)[2] == b"first retained original"
        assert request(server, "GET", "/v1/objects/" + second["sha256"], headers=transfer_headers)[2] == b"another retained original"
        for sha, fields in ((second["sha256"], business_headers), (first["sha256"], transfer_headers),
                            (first["sha256"], headers("receiver", business["token"])),
                            (second["sha256"], headers("parser", transfer["token"]))):
            assert request(server, "GET", "/v1/objects/" + sha, headers=fields)[0] == 400
        upload = "/v1/results/" + transfer["token"] + "/" + hashlib.sha256(b"").hexdigest()
        assert request(server, "PUT", upload, raw=b"", headers={"X-Worker-ID": "receiver", "X-Offset": "0"})[0] == 400
        assert request(server, "POST", "/v1/permit", {"worker": "receiver", "token": transfer["token"],
            "url": task(second)["source_url"], "kind": "source", "request_id": "forbidden"})[0] == 400
        with server.queue() as queue:
            assert queue.db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0


def test_local_original_range_etag_and_invalid_boundary(tmp_path):
    raw = b"0123456789abcdef"
    ref, cache, root = stored(tmp_path, "donor", raw)
    with serving(tmp_path, roots=[root]) as server:
        item = custody(server, ref, cache)
        base = headers("receiver", item["token"], **{"If-Match": '"' + ref["sha256"] + '"'})
        status, metadata, body = request(server, "GET", "/v1/objects/" + ref["sha256"],
                                         headers={**base, "Range": "bytes=5-"})
        assert status == 206 and body == raw[5:]
        assert metadata["Content-Range"] == "bytes 5-15/16" and metadata["Content-Length"] == "11"
        assert metadata["ETag"] == '"' + ref["sha256"] + '"'
        for value in ("bytes=16-", "bytes=17-", "bytes=-1", "bytes=1-3", "bytes=1-,2-"):
            assert 400 <= request(server, "GET", "/v1/objects/" + ref["sha256"], headers={**base, "Range": value})[0] < 500
        assert request(server, "GET", "/v1/objects/" + ref["sha256"],
                       headers={**base, "If-Match": '"' + "0" * 64 + '"'})[0] == 400


def test_sqlite_retained_original_still_supports_exact_range_without_local_cache(tmp_path):
    raw = b"<html><a href='http://retained.example.org/'>retained bytes</a></html>"
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier, frontier.db:
        url = "https://source.example.org/retained"
        frontier.import_document_bytes(raw, "html", url, "synthetic-retained", role="original",
            source_scope={"source_semantics": target_task({"source_url": url})["source_semantics"]})
    with serving(tmp_path, source=source) as server:
        with server.queue() as queue:
            assert queue.intake()["retained"] == 1
            item, = queue.claim("parser", 1, ["html"], "first")["items"]
        sha = item["task"]["input"]["sha256"]
        status, metadata, body = request(server, "GET", "/v1/objects/" + sha,
            headers=headers("parser", item["token"], **{"Range": "bytes=7-", "If-Match": '"' + sha + '"'}))
        assert status == 206 and body == raw[7:]
        assert metadata["Content-Range"] == f"bytes 7-{len(raw)-1}/{len(raw)}"
        with server.queue() as queue:
            assert queue.db.execute("SELECT count(*) FROM source_cache_locations").fetchone()[0] == 0
            assert queue.db.execute("SELECT count(*) FROM source_network_permits").fetchone()[0] == 0


@pytest.mark.parametrize("failure", [sqlite3.OperationalError, ValueError])
def test_midstream_failure_closes_body_without_appending_a_second_http_response(tmp_path, monkeypatch, failure):
    raw = b"x" * 256
    ref, cache, root = stored(tmp_path, "donor", raw)
    stream = source_hub.SourceHandler._stream_original

    class BrokenBody(io.BytesIO):
        def read(self, size=-1):
            if self.tell():
                raise failure("synthetic original read failure after headers")
            return super().read(min(size, 3))

    def interrupted(self, body, sha, size):
        return stream(self, BrokenBody(raw), sha, size)

    monkeypatch.setattr(source_hub.SourceHandler, "_stream_original", interrupted)
    with serving(tmp_path, roots=[root]) as server:
        item = custody(server, ref, cache)
        response = raw_get(server, ref["sha256"], headers("receiver", item["token"]))
        head, body = response.split(b"\r\n\r\n", 1)
        assert head.startswith(b"HTTP/1.1 200")
        assert response.count(b"HTTP/1.1") == 1
        assert body == raw[:3]


def test_inflight_read_holds_original_lock_and_can_finish_after_lease_expiry(tmp_path, monkeypatch):
    raw = b"preserved original after admitted stream expires"
    ref, cache, root = stored(tmp_path, "donor", raw)
    stream = source_hub.SourceHandler._stream_original
    started, finish = threading.Event(), threading.Event()

    def paused(self, body, sha, size):
        started.set()
        assert finish.wait(10)
        return stream(self, body, sha, size)

    monkeypatch.setattr(source_hub.SourceHandler, "_stream_original", paused)
    with serving(tmp_path, roots=[root]) as server, ThreadPoolExecutor(1) as clients:
        item = custody(server, ref, cache)
        fields = headers("receiver", item["token"])
        future = clients.submit(request, server, "GET", "/v1/objects/" + ref["sha256"], headers=fields)
        try:
            assert started.wait(10)
            with pytest.raises(CollectorBusy):
                with collector_lock(cache["path"]):
                    pytest.fail("reader's original lock was not held")
            with server.queue() as queue, queue.db:
                queue.db.execute("UPDATE source_cache_transfers SET until_epoch=0 WHERE token=?", (item["token"],))
            # A new request must reauthorize; the already admitted stream owns
            # an open original until it finishes and does not delete its bytes.
            assert request(server, "GET", "/v1/objects/" + ref["sha256"], headers=fields)[0] == 400
        finally:
            finish.set()
        assert future.result(timeout=10)[2] == raw
        with collector_lock(cache["path"]):
            assert Path(cache["path"]).read_bytes() == raw
