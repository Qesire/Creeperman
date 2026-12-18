"""Transport regressions using isolated fixture ledgers, never production data."""
from contextlib import contextmanager, closing
import hashlib
import http.client
import json
import sqlite3
import threading
from types import SimpleNamespace

from creeperman.core import canonical
from creeperman.source_execution import parse_to_file
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task

TOKEN = "source-fixture-token-" + "a" * 32


@contextmanager
def serving(tmp_path, source_db=None, **options):
    with open_server(source_db, tmp_path / "hub", TOKEN, port=0, **options) as server:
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


def test_source_hub_keeps_detailed_metrics_out_of_its_liveness_snapshot(tmp_path):
    with serving(tmp_path) as server:
        activity = server.activity(include_metrics=False)
        assert activity["ready"] and "metrics" not in activity
        code, _, raw = request(server, "GET", "/v1/status")
        assert code == 200 and "series" in json.loads(raw)["metrics"]


def test_empty_scan_yields_its_writer_and_replays_a_parallel_pull(tmp_path, monkeypatch):
    from creeperman import source_queue

    with closing(SourceQueue(tmp_path / "hub")) as original, closing(SourceQueue(tmp_path / "hub")) as peer:
        original.enqueue(task())
        # Claim start and both lock timestamps precede the scan timer.
        stamps = iter((0.0, 0.0, 0.0, 0.0, .6))
        peer_results = []

        def let_peer_claim(_):
            peer_results.append(peer.claim("worker", 1, ["cdxj"], "same-pull"))

        monkeypatch.setattr(source_queue, "time", SimpleNamespace(
            monotonic=lambda: next(stamps, .6), sleep=let_peer_claim))
        result = original.claim("worker", 1, ["cdxj"], "same-pull")

        assert len(peer_results) == 1
        assert result["items"] == peer_results[0]["items"]
        assert len(result["items"]) == 1
        assert original.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1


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


def test_worker_reviewed_sync_validates_chain_and_recovers_from_corrupt_delta(tmp_path):
    from creeperman.a_sync import SCHEMA, delta_name, update_membership_digest
    from creeperman.source_worker import Hub

    authority = "a" * 64
    pointer_path = tmp_path / "pointer.json"
    cache = tmp_path / "worker"

    def publication(revision, keys, base=None, bad_additions=False):
        checkpoint = tmp_path / f"checkpoint-{revision}.jsonl"
        membership = hashlib.sha256()
        with checkpoint.open("wb") as stream:
            for hostname, year in keys:
                update_membership_digest(membership, hostname, year)
                stream.write(canonical({"authority": authority, "hostname": hostname, "year": year}))
        fingerprint = hashlib.sha256(checkpoint.read_bytes()).hexdigest()
        pointer = {"authority": authority, "ledger": checkpoint.name, "sha256": fingerprint,
                   "revision": revision, "host_years": len(keys), "membership_sha256": membership.hexdigest()}
        if base:
            additions = [{"hostname": "wrong.com" if bad_additions else keys[-1][0], "year": keys[-1][1]}]
            body = canonical({"schema": SCHEMA, "authority": authority, "revision": revision,
                              "base_revision": base["revision"], "base_sha256": base["sha256"],
                              "base_delta_sha256": base.get("delta_sha256"), "result_sha256": fingerprint,
                              "additions": additions, "retractions": []})
            digest = hashlib.sha256(body).hexdigest()
            (tmp_path / delta_name(revision, digest)).write_bytes(body)
            pointer["delta_sha256"] = digest
        pointer_path.write_bytes(canonical(pointer))
        return pointer

    keys = [("a.com", 1996)]
    one = publication(1, keys)
    with serving(tmp_path, reviewed_pointer=pointer_path) as server:
        assert request(server, "GET", "/v1/reviewed-a/pointer", headers={"Authorization": "Bearer wrong"})[0] == 401
        hub = Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)
        with closing(hub):
            assert hub.sync_reviewed(cache, authority, lambda: None)["mode"] == "checkpoint"
            keys += [("b.com", 1997)]
            two = publication(2, keys, one)
            keys += [("c.com", 1998)]
            three = publication(3, keys, two)
            assert hub.sync_reviewed(cache, authority, lambda: None) == {"mode": "delta", "applied": 2, "revision": 3}
            keys += [("d.com", 1999)]
            publication(4, keys, three, bad_additions=True)
            assert hub.sync_reviewed(cache, authority, lambda: None)["mode"] == "checkpoint"
        with closing(sqlite3.connect(cache / "reviewed-a.sqlite3")) as db:
            assert db.execute("SELECT hostname,year FROM a_sync_accepted ORDER BY hostname").fetchall() == keys


def test_worker_negotiates_optional_lossless_parquet_review_transport(tmp_path):
    from creeperman.review_parquet import available
    from creeperman.source_worker import Hub
    import pytest

    if not available():
        pytest.skip("Parquet transport requires pyarrow")
    raw = canonical({"record_type": "candidate", "hostname": "old.example.org", "year": 1999,
                     "witness": "retained original evidence " * 100}) * 60
    review_path = tmp_path / "worker-review.jsonl"
    review_path.write_bytes(raw)
    reference = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}

    class TrackingHub(Hub):
        def call(self, route, body):
            if route == "review-parquet":
                self.parquet_bytes = body["parquet"]["bytes"]
            return super().call(route, body)

    for capability in (False, True):
        with serving(tmp_path / str(capability)) as server:
            server.review_parquet = capability
            with server.queue() as queue:
                queue.enqueue(task())
            item = claim(server)[0]
            hub = TrackingHub(f"http://127.0.0.1:{server.server_port}", TOKEN)
            with closing(hub):
                hub.upload_review("aws-fixture", item["token"], review_path, reference)
            with server.queue() as queue:
                stage = queue.upload_path(item["token"], reference["sha256"], "aws-fixture")
                assert stage.read_bytes() == raw
                assert list(stage.parent.glob("*.part")) == [stage]
            if capability:
                assert 0 < hub.parquet_bytes < len(raw)
            else:
                assert not hasattr(hub, "parquet_bytes")
