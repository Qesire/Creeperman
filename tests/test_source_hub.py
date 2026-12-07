"""Transport regressions using isolated fixture ledgers, never production data."""
from contextlib import contextmanager, closing
import hashlib
import http.client
import json
import threading

from creeperman.core import canonical
from creeperman.source_execution import parse_to_file
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task

TOKEN = "source-fixture-token-" + "a" * 32


@contextmanager
def serving(tmp_path, source_db=None):
    with open_server(source_db, tmp_path / "hub", TOKEN, port=0) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def request(server, method, path, value=None, headers=None, raw=None):
    connection = http.client.HTTPConnection(*server.server_address[:2], timeout=10)
    values = {"Authorization": "Bearer " + TOKEN, **(headers or {})}
    data = raw
    if value is not None:
        values["Content-Type"] = "application/json"
        data = canonical(value)
    try:
        connection.request(method, path, body=data, headers=values)
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


def task(**kw):
    return target_task({"source_id": "fixture", "origin_family": "fixture", "source_url": "https://example.org/a.cdxj",
                        "format": "cdxj", **kw})


def claim(server, worker="aws-fixture", formats=None, pull_id="first"):
    code, _, body = request(server, "POST", "/v1/claim", {"worker": worker, "count": 2,
        "formats": formats or ["cdxj"], "pull_id": pull_id})
    assert code == 200
    return json.loads(body)["items"]


def test_retained_page_is_streamed_only_to_its_lease(tmp_path):
    source = tmp_path / "source.sqlite"
    raw = b'<a href="https://old.example.org/">Historical web directory</a>'
    with closing(Frontier(source)) as frontier, frontier.db:
        frontier.import_document_bytes(raw, "html", "https://example.org/catalog/", "fixture-pages",
            role="original", role_basis="explicit synthetic historical directory",
            source_scope={"source_semantics": target_task({"source_url": "https://example.org/catalog/"})["source_semantics"]})
    with serving(tmp_path, source) as server:
        with server.queue() as queue:
            assert queue.intake()["retained"] == 1
            assert queue.intake()["retained"] == 0
        item = claim(server, formats=["html"])[0]
        sha = item["task"]["input"]["sha256"]
        headers = {"X-Worker-ID": "aws-fixture", "X-Lease-Token": item["token"]}
        code, metadata, body = request(server, "GET", "/v1/objects/" + sha, headers=headers)
        assert code == 200 and body == raw and metadata["ETag"] == '"' + sha + '"'
        assert request(server, "GET", "/v1/objects/" + "0" * 64, headers=headers)[0] == 400
        assert request(server, "GET", "/v1/objects/" + sha,
                       headers={**headers, "X-Worker-ID": "other-fixture"})[0] == 400
        with closing(Frontier(source)) as frontier:
            assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_chunk_resume_commit_and_duplicate_ack(tmp_path):
    with serving(tmp_path) as server:
        with server.queue() as queue:
            queue.enqueue(task())
        item = claim(server)[0]
        assert claim(server) == [item]  # Lost claim response replays the same lease.
        assert claim(server, "windows-fixture") == []
        original, result = tmp_path / "original", tmp_path / "parsed"
        raw = b'org,example)/ 20010102030405 {"url":"http://example.org/","status":"200","mime":"text/html"}\n' * 66
        original.write_bytes(raw)
        ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        manifest = parse_to_file({**item["task"], "input": ref}, original, result)
        content = result.read_bytes()
        path = f"/v1/results/{item['token']}/{manifest['result']['sha256']}"
        headers = {"X-Worker-ID": "aws-fixture"}
        code, metadata, _ = request(server, "HEAD", path, headers=headers)
        assert code == 200 and metadata["X-Received-Bytes"] == "0" and metadata["X-Result-Present"] == "0"
        # Prefix retained across independent connections and a repeated chunk.
        for offset, part in ((0, content[:500]), (0, content[:500]), (500, content[500:])):
            code, _, reply = request(server, "PUT", path, headers={**headers, "X-Offset": str(offset)}, raw=part)
            assert code == 200 and json.loads(reply)["offset"] == offset + len(part)
        code, metadata, _ = request(server, "HEAD", path, headers=headers)
        assert metadata["X-Received-Bytes"] == str(len(content)) and metadata["X-Result-Present"] == "1"
        payload = {"worker": "aws-fixture", "token": item["token"], "manifest": manifest,
                   "raw_cache": {**ref, "worker": "aws-fixture", "path": str(original)}}
        code, _, reply = request(server, "POST", "/v1/complete", payload)
        assert code == 200 and json.loads(reply)["status"] == "committed"
        code, _, reply = request(server, "POST", "/v1/complete", payload)
        assert code == 200 and json.loads(reply)["status"] == "duplicate"
        code, _, status = request(server, "GET", "/v1/status")
        status = json.loads(status)
        assert code == 200 and status["states"] == {"parsed": 1}
        assert status["observation_records"] == 66 and status["qualified_new_host_years"] is None


def test_empty_result_persists_and_wrong_bearer_cannot_claim(tmp_path):
    with serving(tmp_path) as server:
        assert request(server, "POST", "/v1/claim", {}, headers={"Authorization": "Bearer wrong"})[0] == 401
        with server.queue() as queue:
            queue.enqueue(task())
        item = claim(server)[0]
        empty_sha = hashlib.sha256(b"").hexdigest()
        path = f"/v1/results/{item['token']}/{empty_sha}"
        headers = {"X-Worker-ID": "aws-fixture", "X-Offset": "0"}
        assert request(server, "PUT", path, headers=headers, raw=b"")[0] == 200
        _, metadata, _ = request(server, "HEAD", path, headers=headers)
        assert metadata["X-Result-Present"] == "1" and metadata["X-Received-Bytes"] == "0"


def test_delayed_source_retry_is_not_reported_as_ready_to_dispatch(tmp_path):
    with serving(tmp_path) as server:
        with server.queue() as queue:
            queue.enqueue(task())
        item = claim(server)[0]
        with server.queue() as queue:
            reply = queue.fail("aws-fixture", item["token"], "fixture parser failure", retry_after=300, phase="parse")
        status = server.activity()
        assert status["ready"] is True and status["states"] == {"queued": 1}
        assert status["work_state"] == "waiting_for_source_retry"
        assert status["next_queued_available_epoch"] == reply["next_epoch"]
        assert status["queued_ready_by_time"] is False


def test_large_completion_manifest_reaches_handler_without_relaxing_other_routes(tmp_path):
    from creeperman.source_hub import JSON_BYTES

    with serving(tmp_path) as server:
        body = {"metadata": "x" * JSON_BYTES}
        code, _, reply = request(server, "POST", "/v1/complete", body)
        assert code == 400 and "request frame too large" not in json.loads(reply)["error"]
        # The ordinary route rejects the declared length before reading bytes.
        # Sending its body races the server's intentional connection close.
        code, headers, reply = request(server, "POST", "/v1/status", raw=b"", headers={
            "Content-Type": "application/json", "Content-Length": str(len(canonical(body)))})
        assert code == 400 and json.loads(reply)["error"] == "request frame too large"
        assert headers["Connection"] == "close"
