"""Content scope follows the probed representation through acquisition."""
import hashlib
import io
from pathlib import Path

import pytest

from relevance_fixtures import target_task
from creeperman import source_worker
from creeperman.source_queue_relevance import _candidate_conflict


URL = "https://archive.example.org/history.cdxj"
MIRROR = "https://mirror.example.org/history.cdxj"
RAW = b'org,example)/ 19960101000000 {"url":"http://example.org/"}\n'
PROBE = {"etag": '"edition-one"', "validator_url": URL, "receipt_sha256": "a" * 64}


def acquire_fixture(tmp_path, monkeypatch, responses, *, task_updates=None):
    task = target_task({"schema": "source-execution-v1", "source_id": "scope-fixture",
        "origin_family": "synthetic-fixture", "source_url": URL, "format": "cdxj",
        "acquisition": "remote", "expected_bytes": len(RAW), "source_scope_probe": PROBE,
        **(task_updates or {})})
    calls, reads, receipts = [], [], []

    class Response(io.BytesIO):
        def __init__(self, url, status, headers, raw):
            super().__init__(raw)
            self.url, self.status, self.headers = url, status, headers

        def getheaders(self):
            return list(self.headers.items())

        def read(self, size=-1):
            reads.append(self.url)
            return super().read(size)

    class Connection:
        def __init__(self, url):
            self.url = url

        def request(self, method, target, headers):
            calls.append((self.url, headers))

        def getresponse(self):
            return Response(self.url, *responses[self.url])

        def close(self):
            pass

    class Hub:
        def close(self):
            pass

        def call(self, route, body):
            if route == "permit":
                return {"allowed": True, "permit_id": "permit-" + str(len(calls)), "user_agent": "Fixture/1"}
            if route == "admission":
                from creeperman.source_relevance import evaluate
                return evaluate(task)
            receipts.append(body)
            return {"status": "recorded"}

    monkeypatch.setattr(source_worker, "_source_connection", lambda url: (Connection(url), "/"))
    journal = source_worker.Journal(tmp_path, "https://hub.example.org", "scope-fixture")
    job = journal.add({"id": "scope-fixture", "token": "b" * 32, "task": task})
    return lambda: source_worker.acquire(Hub(), journal, job), calls, reads, receipts, journal


@pytest.mark.parametrize("echo", [True, False])
def test_conditional_source_get_uses_probe_validator_without_requiring_echo(tmp_path, monkeypatch, echo):
    headers = {"Content-Length": str(len(RAW)), **({"ETag": PROBE["etag"]} if echo else {})}
    acquire, calls, _, receipts, _ = acquire_fixture(tmp_path, monkeypatch, {URL: (200, headers, RAW)})
    cache = acquire()
    assert Path(cache["path"]).read_bytes() == RAW
    assert calls[0][1]["If-Match"] == PROBE["etag"]
    assert receipts[-1]["status"] == 200


@pytest.mark.parametrize("status,etag", [(412, PROBE["etag"]), (200, '"edition-two"')])
def test_changed_probe_version_fails_before_body_or_parser_input(tmp_path, monkeypatch, status, etag):
    acquire, calls, reads, receipts, journal = acquire_fixture(tmp_path, monkeypatch,
        {URL: (status, {"ETag": etag, "Content-Length": str(len(RAW))}, RAW)})
    with pytest.raises(source_worker.SourceFailure, match="source_version_changed"):
        acquire()
    assert calls[0][1]["If-Match"] == PROBE["etag"]
    assert not reads
    assert receipts[-1]["bytes"] == 0 and receipts[-1]["status"] == status
    assert not list(journal.objects.iterdir())


def test_redirect_sends_validator_only_to_probed_representation(tmp_path, monkeypatch):
    probe = {**PROBE, "validator_url": MIRROR}
    acquire, calls, _, receipts, _ = acquire_fixture(tmp_path, monkeypatch, {
        URL: (302, {"Location": MIRROR}, b""),
        MIRROR: (200, {"ETag": probe["etag"]}, RAW)}, task_updates={"source_scope_probe": probe})
    assert Path(acquire()["path"]).read_bytes() == RAW
    assert "If-Match" not in calls[0][1]
    assert calls[1][1]["If-Match"] == probe["etag"]
    assert [row["status"] for row in receipts] == [302, 200]


@pytest.mark.parametrize("digest_bound", [False, True])
def test_new_mirror_requires_independent_whole_object_binding(tmp_path, monkeypatch, digest_bound):
    updates = {"checksums": {"sha256": hashlib.sha256(RAW).hexdigest()}} if digest_bound else {}
    acquire, calls, reads, receipts, _ = acquire_fixture(tmp_path, monkeypatch, {
        URL: (302, {"Location": MIRROR}, b""), MIRROR: (200, {}, RAW)}, task_updates=updates)
    if digest_bound:
        assert Path(acquire()["path"]).read_bytes() == RAW
    else:
        with pytest.raises(source_worker.SourceFailure, match="source_version_changed"):
            acquire()
        assert MIRROR not in reads and receipts[-1]["bytes"] == 0
    assert "If-Match" not in calls[1][1]


@pytest.mark.parametrize("old,field", [({}, "scope_probe_etag"),
    ({**PROBE, "etag": '"older"'}, "scope_probe_etag"),
    ({**PROBE, "validator_url": MIRROR}, "scope_probe_validator_url"), (PROBE, None)])
def test_old_task_cannot_borrow_new_representation_scope(old, field):
    assert _candidate_conflict({"source_scope_probe": old}, {"source_scope_probe": PROBE}, None) == field
