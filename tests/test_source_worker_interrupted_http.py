"""Hard interruption of a leased GET with a real, offline network gate."""
import hashlib
from pathlib import Path
import os

import pytest

from creeperman import source_worker as sw
from test_source_network import bind, make_gate, permit_rows


URL = "https://data.example.org/archive.cdxj"
DATA = b"incomplete body\n" * 512


class Hub:
    def __init__(self, gate):
        self.gate = gate
        self.calls = []

    def call(self, route, body):
        assert route == "http-result"
        self.calls.append(body)
        return self.gate.record(**body)


def interrupted(tmp_path, *, finished=False):
    gate, _ = make_gate(tmp_path)
    owner = bind(gate, URL)
    permit = gate.permit(URL, **owner, request_id="get-01")
    assert permit["allowed"]
    journal = sw.Journal(tmp_path / "worker", "mock", owner["worker"])
    job = journal.add({"id": "test", "token": owner["token"], "task": {"source_url": URL}})
    job.update(phase="finished" if finished else "downloading",
               source_request={"state": "started", "permit_id": permit["permit_id"], "request_id": "get-01",
                               "url": URL, "status": 200, "headers": {"content-length": str(len(DATA) + 8192)}})
    if finished:
        job["acknowledgement"] = {"status": "stale"}
    journal.save(job)
    path = journal.directory(job["token"]) / ("http-" + permit["permit_id"] + ".partial")
    path.write_bytes(DATA)
    return Hub(gate), journal, job, path


def restart(journal):
    restarted = sw.Journal(journal.root, journal.origin, journal.worker)
    job, = restarted.pending()
    if not job.get("receipts_only"):
        job.update(stale=True, phase="returning_receipts")
        restarted.save(job)
    return restarted, job


@pytest.mark.parametrize("finished", [False, True])
def test_recovered_attempt_is_recorded_before_release(tmp_path, finished):
    hub, journal, _, path = interrupted(tmp_path, finished=finished)
    other = path.with_name("http-another.partial")
    other.write_bytes(b"independent")
    journal, job = restart(journal)
    assert bool(job.get("receipts_only")) == finished
    assert sw.send_pending(hub, journal, job)["status"] == "stale"
    body, = hub.calls
    assert body["sha256"] == hashlib.sha256(DATA).hexdigest()
    assert body["bytes"] == len(DATA) and body["error"] == "worker interrupted during source request"
    permit, = [r for r in permit_rows(hub.gate) if r["id"] == body["permit_id"]]
    assert permit["ended"] is not None and permit["bytes"] == len(DATA) and permit["error"] == body["error"]
    saved = journal.request_receipt(job)
    assert saved["acknowledged"] and saved["body_retention"] == "released"
    assert not path.exists() and other.read_bytes() == b"independent"
    assert not journal.pending()
    path.write_bytes(b"later generation")
    assert not journal.pending() and path.read_bytes() == b"later generation"


@pytest.mark.parametrize("failure", ["lost", "wrong_permit", "denied"])
def test_unconfirmed_attempt_keeps_bytes_and_replays_identical_receipt(tmp_path, failure):
    hub, journal, _, path = interrupted(tmp_path, finished=True)
    journal, job = restart(journal)

    class Fault:
        def call(self, route, body):
            result = hub.call(route, body)
            if failure == "lost":
                raise ConnectionError("reply lost")
            if failure == "wrong_permit":
                return {**result, "permit_id": "different"}
            return {**result, "recorded": False}

    with pytest.raises((ConnectionError, sw.RetryLater)):
        sw.send_pending(Fault(), journal, job)
    assert not journal.request_receipt(job)["acknowledged"]
    assert path.read_bytes() == DATA
    journal, job = restart(journal)
    sw.send_pending(hub, journal, job)
    assert len(hub.calls) == 2 and hub.calls[0] == hub.calls[1]
    assert not path.exists() and not journal.pending()


@pytest.mark.parametrize("kind", ["unbound", "unsafe_id", "different_permit", "not_started", "linked", "cache"])
def test_unbound_or_shared_bytes_cannot_be_discarded(tmp_path, kind):
    hub, journal, job, path = interrupted(tmp_path, finished=True)
    req = job["source_request"]
    if kind == "unbound":
        req.pop("request_id")
    elif kind == "unsafe_id":
        req["permit_id"] = "../bad"
    elif kind == "different_permit":
        req["permit_id"] = "different"
    elif kind == "not_started":
        req["state"] = "requested"
    elif kind == "linked":
        os.link(path, tmp_path / "another-user")
    else:
        job["raw_cache"] = {"path": str(path)}
    journal.save(job)
    assert not journal.pending()
    assert path.read_bytes() == DATA and not hub.calls


def test_acknowledged_prefix_is_only_released_after_finish(tmp_path):
    hub, journal, _, path = interrupted(tmp_path)
    journal, job = restart(journal)
    journal.recover_interrupted_http(job)
    journal.receipts(hub, job)
    assert journal.discard_http_body(job, journal.request_receipt(job)) == 0
    assert path.read_bytes() == DATA
    job.update(phase="finished", acknowledgement={"status": "stale"})
    journal.save(job)
    assert not journal.pending() and not path.exists()


def test_changed_identity_after_ack_preserves_replacement(tmp_path):
    hub, journal, _, path = interrupted(tmp_path)
    journal, job = restart(journal)

    class Replace:
        def call(self, route, body):
            reply = hub.call(route, body)
            replacement = path.with_name("replacement")
            replacement.write_bytes(b"y" * len(DATA))
            os.replace(replacement, path)
            return reply

    sw.send_pending(Replace(), journal, job)
    assert not journal.pending()
    assert path.read_bytes() == b"y" * len(DATA)


def test_foreign_permit_never_claims_an_interrupted_file(tmp_path):
    hub, journal, job, path = interrupted(tmp_path)
    stolen = journal.add({"id": "other", "token": "other", "task": {}})
    stolen.update(source_request=job["source_request"].copy(), stale=True)
    location = journal.directory(stolen["token"]) / path.name
    location.write_bytes(DATA)
    journal.save(stolen)
    with pytest.raises(ValueError, match="ownership mismatch"):
        sw.send_pending(hub, journal, stolen)
    assert not journal.request_receipt(stolen)["acknowledged"]
    assert location.exists() and path.exists()
