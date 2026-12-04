"""A saved lease cannot skip current relevance by reusing local input bytes."""
import hashlib

import pytest

from creeperman import source_worker
from relevance_fixtures import target_task


@pytest.mark.parametrize("saved_input", ["original", "http_partial"])
def test_current_admission_precedes_cached_original_and_recorded_partial(tmp_path, monkeypatch, saved_input):
    raw = b"http://historical.example.org/\n"
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    task = target_task({"source_id": "synthetic-relevance-resume", "origin_family": "fixture",
        "source_url": "https://publisher.example/original.urls", "format": "urls", "acquisition": "remote",
        "checksums": {"sha256": ref["sha256"]}, "expected_bytes": len(raw)})
    journal = source_worker.Journal(tmp_path / "worker", "https://hub.example", "fixture-worker")
    job = journal.add({"id": "synthetic-job", "token": "synthetic-token", "task": task})
    if saved_input == "original":
        path = journal.objects / ref["sha256"]
        path.write_bytes(raw)
        job["raw_cache"] = {**ref, "worker": journal.worker, "path": str(path)}
    else:
        path = journal.directory(job["token"]) / "http-fixture-permit.partial"
        path.write_bytes(raw)
        body = {"permit_id": "fixture-permit", "worker": journal.worker, "token": job["token"],
                "status": 200, "headers": {}, **ref}
        journal.receipt(job, body, path)
        job["source_request"] = {"state": "recorded", "permit_id": "fixture-permit"}
    journal.save(job)
    calls = []

    class Hub:
        def call(self, route, body):
            calls.append(route)
            if route == "http-result":
                return {"recorded": True}
            assert route == "admission", "irrelevant input must never ask for a source permit"
            # The durable task predates a newer, contrary metadata observation.
            return {"allowed": False, "reason": "outside_target_years"}

    def cannot_read_cached_bytes(*args, **kwargs):
        raise AssertionError("current relevance must be checked before hashing or reusing saved bytes")

    monkeypatch.setattr(journal, "cache", cannot_read_cached_bytes)
    with pytest.raises(source_worker.SourceFailure, match="outside_target_years"):
        source_worker.acquire(Hub(), journal, job)
    assert calls == (["http-result", "admission"] if saved_input == "http_partial" else ["admission"])
    assert path.read_bytes() == raw  # A declined acquisition does not fabricate a successful cleanup.
    assert job["phase"] == "claimed"
