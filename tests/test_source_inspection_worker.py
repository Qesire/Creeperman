from contextlib import closing
import hashlib
import io
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from creeperman import source_inspection, source_inspection_worker, source_worker
from creeperman.media_reader import RangeReader
from creeperman.source_inspection_worker import GatedRanges


def _require_closed_metadata_connections(monkeypatch):
    """Hold connections alive and enforce Windows' close-before-delete rule."""
    connections = []

    class MetadataConnection(sqlite3.Connection):
        explicitly_closed = False

        def close(self):
            super().close()
            self.explicitly_closed = True

    def connect(*args, **kwargs):
        connection = sqlite3.connect(*args, **kwargs, factory=MetadataConnection)
        connections.append(connection)
        return connection

    remove = source_inspection_worker.shutil.rmtree

    def checked_remove(*args, **kwargs):
        assert all(connection.explicitly_closed for connection in connections), \
            "inspection metadata connection remained open while deleting its cache"
        return remove(*args, **kwargs)

    monkeypatch.setattr(source_inspection_worker, "sqlite3", SimpleNamespace(connect=connect))
    monkeypatch.setattr(source_inspection_worker, "shutil", SimpleNamespace(rmtree=checked_remove))
    return connections


@pytest.mark.parametrize("year", [1998, 2024])
def test_verified_local_original_is_inspected_without_provider_request(tmp_path, year):
    original = (f'org,example)/ {year}0101000000 '
                '{"url":"http://local.example.org/","status":"200","mime":"text/html"}\n').encode()
    sha = hashlib.sha256(original).hexdigest()
    source_db = tmp_path / "source.sqlite"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://archive.example.org/records.cdxj",
                "size": len(original), "declared_sha256": sha,
                "description": "Historical web archive capture records"}),
                "file-descriptors", "https://catalog.example.org/inventory", "historical-captures")
    with closing(SourceQueue(tmp_path / "hub", source_db)) as queue:
        queue.intake()
        item = queue.claim("local-worker", 1, ["cdxj"], "claim-local", inspection_capable=True)["items"][0]
        task_before = canonical(item["task"])
        journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "local-worker")
        (journal.objects / sha).write_bytes(original)
        job = journal.add(item)

        class LocalHub:
            calls = []
            def call(self, route, body):
                self.calls.append(route)
                if route == "admission":
                    return queue.admission(item["task"], job=item["id"])
                if route == "acquired":
                    return queue.acquired(body["worker"], body["token"], body["input"], body["raw_cache"], body.get("timings"))
                if route == "inspection":
                    return source_inspection.report(queue, body["worker"], body["token"], body["receipt"])
                raise AssertionError("unexpected provider or transfer operation: " + route)

        hub = LocalHub()
        cached = source_worker.acquire(hub, journal, job)
        assert cached["sha256"] == sha and cached["bytes"] == len(original)
        assert queue.admission(item["task"], job=item["id"])["action"] == "consume"
        assert canonical(job["task"]) == task_before
        assert hub.calls == ["admission", "acquired", "inspection"]
        row = queue.db.execute("SELECT receipt,bytes_read,requests FROM source_inspections WHERE job=?", (item["id"],)).fetchone()
        receipt = json.loads(row["receipt"])
        assert receipt["retained_input"] == {"sha256": sha, "bytes": len(original)}
        assert row["bytes_read"] == row["requests"] == 0
        assert receipt["status"] == ("content_scope_observed" if year == 1998 else "complete_without_scope")
        assert not (journal.root / "inspections" / item["id"]).exists()


def test_interrupted_range_get_is_receipted_before_a_fresh_request(tmp_path):
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "node")
    job = {"id": "original-job", "token": "new-lease", "task": {}}
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    url = "https://archive.example.org/history.cdxj"
    source_worker._json(directory / "request.json", {"state": "started", "permit_id": "old-permit",
        "token": "old-lease", "request_id": "old-request", "url": url, "range_header": "bytes=0-5",
        "etag": None, "status": 206, "headers": {"etag": '"v1"', "content-range": "bytes 0-5/6"}})
    (directory / "response.body").write_bytes(b"ab")

    class Hub:
        receipts = []
        def call(self, route, body):
            assert route == "http-result"
            self.receipts.append(body)
            return {"recorded": True}

    hub = Hub()
    with journal.space.reserve("recovery", 0) as space:
        transport = GatedRanges(hub, journal, job, directory, space, lambda: None, lambda *args: None)
        with RangeReader(url, 6, directory / "range.sqlite", block_size=2048, transport=transport) as reader:
            with reader.db:
                rid = reader.db.execute("INSERT INTO media_requests(url,start,end,started,bytes) VALUES(?,0,5,0,0)", (url,)).lastrowid
                reader.db.execute("INSERT INTO media_meta VALUES('unresolved_request',?)", (str(rid),))
            assert transport.recover(reader)
            assert reader.meta("unresolved_request") is None
            assert reader.meta("etag") == '"v1"'
            assert reader.db.execute("SELECT count(*) FROM media_chunks").fetchone()[0] == 0
            row = reader.db.execute("SELECT bytes,error FROM media_requests").fetchone()
            assert row[0] == 2 and "actual_bytes_unknown" in row[1]
    assert len(hub.receipts) == 1
    assert hub.receipts[0]["token"] == "old-lease"
    assert hub.receipts[0]["permit_id"] == "old-permit"
    assert hub.receipts[0]["bytes"] == 2
    assert job["inspection_http_cost"]["bytes_read"] == 2
    assert job["inspection_http_cost"]["requests"] == 1
    assert not (directory / "request.json").exists()


@pytest.mark.parametrize("failure,stopped", [
    (source_worker.WorkStopped("source worker stop requested"), True),
    (OSError("source worker stop requested"), True),
    (OSError("fixture transport cannot read the original"), False),
], ids=["typed-stop", "io-translated-stop", "real-read-error"])
def test_inspection_preserves_stop_control_and_http_cost(tmp_path, monkeypatch, failure, stopped):
    url = "https://archive.example.org/fixture.iso"
    size = 128 * 1024
    admission = {"action": "inspect", "inspection": {"max_bytes": size, "max_requests": 8}}
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "node")
    job = journal.add({"id": "fixture", "token": "lease", "task": {
        "source_url": url, "format": "iso9660", "expected_bytes": size, "acquisition_key": "fixture-key"}})
    calls = []

    class Response:
        status = 206

        def getheaders(self):
            return [("ETag", '"fixture"'), ("Content-Range", f"bytes 0-{size - 1}/{size}")]

        def read(self, amount):
            assert amount > 0
            if not getattr(self, "received_prefix", False):
                self.received_prefix = True
                return b"partial"
            raise failure

        def close(self): pass

    class Connection:
        def request(self, *args, **kwargs): pass
        def getresponse(self): return Response()
        def close(self): pass

    class Hub:
        def call(self, route, body):
            calls.append((route, body))
            if route == "inspection-permit":
                return {"allowed": True, "permit_id": "fixture", "user_agent": "Fixture"}
            if route == "http-result":
                return {"recorded": True}
            if route == "inspection":
                return {"action": "pause", "reason": "inspection_unsupported"}
            raise AssertionError(route)

    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/fixture.iso"))
    expected = source_worker.WorkStopped if stopped else source_worker.InspectionPaused
    with pytest.raises(expected):
        source_inspection_worker.acquire(Hub(), journal, job, admission,
                                         check_stop=lambda: None, progress=lambda *args: None)
    receipt, = [body for route, body in calls if route == "http-result"]
    assert receipt["bytes"] == len(b"partial") and receipt["error"] == str(failure)
    statuses = [body["receipt"]["status"] for route, body in calls if route == "inspection"]
    if stopped:
        assert statuses == []
        assert (journal.root / "inspections" / job["id"] / "response.body").is_file()
    else:
        assert statuses == ["unsupported", "cache_released"]


@pytest.mark.parametrize("existing_metadata", [False, True], ids=["empty-cache", "resumed-cache"])
@pytest.mark.parametrize("invalid_image", [False, True], ids=["capture-index", "missing-iso-volume"])
def test_reopened_empty_cache_uses_bound_validator_and_prior_cost(tmp_path, monkeypatch, existing_metadata, invalid_image):
    original = b'org,example)/ 19980101000000 {"url":"http://reopened.example.org/","status":"200","mime":"text/html"}\n'
    source_format = "cdxj"
    if invalid_image:
        pytest.importorskip("pycdlib")
        original = b"\0" * 65536
        source_format = "iso9660"
    sha = hashlib.sha256(original).hexdigest()
    url = "https://archive.example.org/reopened." + ("iso" if invalid_image else "cdxj")
    policy = {"max_bytes": 256 * 1024, "max_requests": 32, "bytes_read": 65536, "requests": 1,
              "version": {"size": len(original), "etag": '"prior-version"', "validator_url": url}}
    admission = {"allowed": True, "action": "inspect", "inspection": policy}
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "node")
    job = journal.add({"id": "reopened-original", "token": "new-lease", "admission": admission,
        "task": {"acquisition": "remote", "source_id": "historical-original", "source_url": url,
                 "origin_family": "historical-captures", "format": source_format, "expected_bytes": len(original),
                 "checksums": {"sha256": sha}, "acquisition_key": "original-version-key"}})
    if existing_metadata:
        with RangeReader(url, len(original), journal.root / "inspections" / job["id"] / "range.sqlite",
                         block_size=source_inspection_worker.BLOCK_BYTES) as retained:
            with retained.db:
                retained.db.execute("INSERT INTO media_meta VALUES('validator_url',?)", (url,))
    connections = _require_closed_metadata_connections(monkeypatch)
    requested, receipts = [], []

    class Response(io.BytesIO):
        status = 206
        def getheaders(self):
            return [("Content-Length", str(len(original))), ("ETag", '"prior-version"'),
                    ("Content-Range", f"bytes 0-{len(original)-1}/{len(original)}")]

    class Connection:
        def request(self, method, target, headers):
            requested.append(headers)
        def getresponse(self): return Response(original)
        def close(self): pass

    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(), "/reopened.cdxj"))

    class Hub:
        def call(self, route, body):
            if route == "admission": return admission
            if route == "inspection-permit":
                assert body["etag"] == '"prior-version"'
                return {"allowed": True, "permit_id": "actual-new-range", "user_agent": "Fixture/1.0",
                        "max_response_bytes": len(original), "validator_etag": '"prior-version"', "validator_url": url}
            if route == "http-result": return {"recorded": True}
            if route == "inspection":
                receipts.append(body["receipt"])
                if invalid_image:
                    return {"status": "committed", "action": "pause", "phase": "terminal", "lease_active": False}
                return {"status": "committed", "action": "consume", "phase": "consume", "lease_active": True,
                        "inspection": {**policy, "max_bytes": len(original), "max_requests": None}}
            raise AssertionError(route)

    if invalid_image:
        with pytest.raises(source_worker.InspectionPaused):
            source_worker.acquire(Hub(), journal, job)
        assert [receipt["status"] for receipt in receipts] == ["unsupported", "cache_released"]
        assert receipts[0]["reason"].startswith("unsupported_optical_filesystem:")
        assert not receipts[0]["inspection_complete"]
        assert not (journal.root / "inspections" / job["id"]).exists()
    else:
        cached = source_worker.acquire(Hub(), journal, job)
        assert cached["sha256"] == sha
        assert [receipt["status"] for receipt in receipts] == ["content_scope_observed"]
    assert len(requested) == 1 and requested[0]["If-Match"] == '"prior-version"'
    assert receipts[0]["bytes_read"] == 65536 + len(original)
    assert receipts[0]["requests"] == 2
    assert len(connections) == int(existing_metadata)
    assert all(connection.explicitly_closed for connection in connections)


def test_negative_receipt_closes_metadata_before_releasing_cache(tmp_path, monkeypatch):
    journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "node")
    directory = journal.root / "inspections" / "negative-original"
    job = journal.add({"id": "negative-original", "token": "lease", "inspection_cache": str(directory),
                       "task": {"acquisition_key": "negative-acquisition"}})
    with RangeReader("https://archive.example.org/original.cdxj", 65536, directory / "range.sqlite"):
        pass
    connections = _require_closed_metadata_connections(monkeypatch)
    statuses = []

    class Hub:
        def call(self, route, body):
            assert route == "inspection"
            statuses.append(body["receipt"]["status"])
            return {"status": "committed", "action": "pause", "phase": "terminal", "lease_active": False}

    with pytest.raises(source_worker.InspectionPaused):
        source_inspection_worker.pause_failure(Hub(), journal, job, "response body stopped at inspection byte budget")
    assert statuses == ["unsupported", "cache_released"]
    assert len(connections) == 1 and connections[0].explicitly_closed
    assert not directory.exists()
