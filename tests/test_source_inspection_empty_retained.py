"""Offline replay of a zero-byte, fully inspected text original."""
from contextlib import closing, contextmanager
import hashlib

import pytest

from creeperman import source_inspection, source_worker
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


EMPTY_SHA = hashlib.sha256(b"").hexdigest()


@contextmanager
def _empty_task(tmp_path):
    source_db = tmp_path / "source.sqlite"
    with closing(Frontier(source_db)) as frontier, frontier.db:
        frontier.import_document_bytes(canonical({
            "url": "https://archive.example.org/records.txt",
            "size": 0, "declared_sha256": EMPTY_SHA,
            "description": "Historical web archive capture records",
        }), "file-descriptors", "https://catalog.example.org/inventory", "historical-captures")
    with closing(SourceQueue(tmp_path / "hub", source_db)) as queue:
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("local-worker", 1, ["text"], "claim-local", inspection_capable=True)["items"]
        assert item["admission"]["action"] == "inspect"
        assert item["task"]["expected_bytes"] == 0
        yield queue, item


def test_bound_zero_byte_text_closes_without_requests_or_award(tmp_path):
    with _empty_task(tmp_path) as (queue, item):
        journal = source_worker.Journal(tmp_path / "worker", "http://127.0.0.1:8790", "local-worker")
        original = journal.objects / EMPTY_SHA
        original.write_bytes(b"")
        job = journal.add(item)
        calls = []

        class LocalHub:
            def call(self, route, body):
                calls.append(route)
                if route == "admission":
                    return queue.admission(item["task"], job=item["id"])
                if route == "acquired":
                    return queue.acquired(body["worker"], body["token"], body["input"], body["raw_cache"])
                if route == "inspection":
                    return source_inspection.report(queue, body["worker"], body["token"], body["receipt"])
                raise AssertionError(route)

        with pytest.raises(source_worker.InspectionPaused, match="empty_completed") as exc:
            source_worker.acquire(LocalHub(), journal, job)
        assert calls == ["admission", "acquired", "inspection", "inspection"]
        reply = exc.value.reply
        assert reply["action"] == "pause" and reply["lease_active"] is False
        assert reply["inspection"]["version"] == {
            "kind": "retained_input", "size": 0, "sha256": EMPTY_SHA, "source_url": item["task"]["source_url"]}
        receipt = job["inspection_receipt"]
        assert receipt["status"] == "complete_without_scope"
        assert receipt["requests"] == receipt["bytes_read"] == receipt["local_bytes_read"] == 0
        assert receipt["qualified_new_eed"] is None
        assert source_inspection.report(queue, "local-worker", item["token"], receipt) == reply
        assert job["inspection_cache_release_ack"]["status"] == "cache_released"
        assert queue.lease(item["token"], "local-worker", require_active=False)["state"] == "inspection_paused"
        assert original.read_bytes() == b""


@pytest.mark.parametrize("field,change", [
    ("inspection_complete", False),
    ("coverage", {"complete": 1}),
    ("bytes_read", 1),
    ("local_bytes_read", 1),
    ("coverage", {"complete": True, "skipped": 1}),
    ("records", {"total": 1, "observations": 0, "source_links": 0, "rejections": 1, "other": 0}),
    ("status", "partial"),
    ("evidence", {"kind": "explicit_directory_edition", "year": 1999, "locator": "x", "excerpt": "1999"}),
    ("retained_input", {"sha256": "1" * 64, "bytes": 0}),
    ("retained_input", {"sha256": EMPTY_SHA, "bytes": False}),
    ("remote", {"size": 0, "etag": '"empty"', "validator_url": "https://archive.example.org/records.txt"}),
    ("unbound", {"size": 0, "kind": "retained_input", "sha256": EMPTY_SHA}),
])
def test_zero_byte_receipt_cannot_authorize_work(tmp_path, field, change):
    with _empty_task(tmp_path) as (queue, item):
        original = {"sha256": EMPTY_SHA, "bytes": 0}
        path = tmp_path / "empty.txt"
        path.write_bytes(b"")
        queue.acquired("local-worker", item["token"], original,
                       {**original, "worker": "local-worker", "path": str(path)})
        receipt = {
            "acquisition_key": item["task"]["acquisition_key"], "retained_input": original,
            "status": "complete_without_scope", "bytes_read": 0, "requests": 0,
            "inspection_complete": True, "coverage": {"complete": True},
            "records": dict.fromkeys(("total", "observations", "source_links", "rejections", "other"), 0),
        }
        if field in ("remote", "unbound"):
            del receipt["retained_input"]
            receipt["version"] = change
        else:
            receipt[field] = change
        with pytest.raises(ValueError):
            source_inspection.report(queue, "local-worker", item["token"], receipt)
        assert queue.lease(item["token"], "local-worker")["state"] == "leased"
        assert not queue.db.execute("SELECT 1 FROM source_inspection_receipts").fetchone()
