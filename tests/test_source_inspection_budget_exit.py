"""Budget overruns retain cost and end ownership instead of trapping an outbox."""
from contextlib import closing
import hashlib
import io
import json

import pytest

from creeperman import source_inspection as si, source_inspection_worker as iw, source_worker as sw
from creeperman.core import canonical
from creeperman.source_network import NetworkGate
from test_source_inspection import _queue, _claim, _receipt
from test_source_network import resolver


BUDGET = 12_386_925
READ = 12_322_010
UNKNOWN = 262_144


def uncertain_permit(queue, tmp_path, item, *, received=0):
    """One exact physical request, with only its retained prefix known."""
    gate = NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
                       fetch=lambda _: (404, {}, b""), resolver=resolver)
    request = "synthetic-uncertain-request"
    region = f"bytes=0-{UNKNOWN - 1}"
    url = item["task"]["source_url"]
    assert si.range_permit(queue, "one", item["token"], url, region, request_id=request)["allowed"]
    gate.bind_source(item["token"], "one", url)
    grant = gate.permit(url, worker="one", token=item["token"], request_id=request, range_header=region)
    assert grant["allowed"]
    args = (grant["permit_id"], "one", item["token"], None, {}, received,
            hashlib.sha256(b"x" * received).hexdigest(), "inspection interrupted: actual_bytes_unknown")
    gate.record(*args)
    return gate, args


def configure(queue):
    si.configure(queue, {"step_bytes": BUDGET, "total_max_bytes": 128 * 1024 * 1024})


@pytest.mark.parametrize("status", ["partial", "content_scope_observed", "complete_without_scope", "unsupported", "exhausted"])
def test_reported_overrun_releases_slot_without_resetting_grant_or_cost(tmp_path, status):
    with closing(_queue(tmp_path, count=2)) as queue:
        configure(queue)
        item, = _claim(queue)["items"]
        gate, args = uncertain_permit(queue, tmp_path, item)
        with closing(gate):
            receipt = _receipt(item, used=READ, requests=13, status=status,
                               inspection_complete=status == "complete_without_scope")
            receipt["version"]["validator_url"] = item["task"]["source_url"]
            if status == "content_scope_observed":
                receipt["evidence"] = {"kind": "native_capture_timestamp", "year": 1998,
                    "locator": "record:0", "original_url": "http://fixture.example/",
                    "capture_timestamp": "19980101000000"}
            before = canonical(receipt)
            reply = si.report(queue, "one", item["token"], receipt)
            assert reply["status"] == "committed" and reply["action"] == "pause"
            assert reply["reason"] == "inspection_budget_exceeded" and not reply["lease_active"]
            assert reply["budget_overrun"] == {
                "budget_bytes": BUDGET, "bytes_read": READ, "uncertain_bytes": UNKNOWN,
                "charged_bytes": 12_584_154, "excess_bytes": 197_229,
                "requests": 13, "max_requests": 32, "excess_requests": 0,
            }
            assert reply["inspection"]["max_bytes"] == BUDGET
            saved = queue.db.execute("SELECT * FROM source_inspections WHERE job=?", (item["id"],)).fetchone()
            assert saved["budget_bytes"] == BUDGET and saved["bytes_read"] == READ
            assert saved["uncertain_bytes"] == UNKNOWN and canonical(json.loads(saved["receipt"])) == before
            assert queue.renew("one", [item["token"]])["items"][0]["status"] == "stale"
            assert si.claim_slots(queue, queue.clock()) == 1
            # Both the exact HTTP result and checkpoint replay are idempotent.
            assert gate.record(*args)["idempotent"]
            assert si.report(queue, "one", item["token"], receipt) == reply
            assert si._unknown_cost(queue, item["id"]) == UNKNOWN
            assert queue.db.execute("SELECT count(*) FROM source_inspection_receipts WHERE job=?",
                                    (item["id"],)).fetchone()[0] == 1
            other, = _claim(queue, worker="two", pull="after-overrun")["items"]
            assert other["id"] != item["id"]
            assert queue.summary()["qualified_new_eed"] is None


def test_uncertain_cost_is_only_the_unknown_remainder_of_the_same_permit(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        configure(queue)
        item, = _claim(queue)["items"]
        gate, args = uncertain_permit(queue, tmp_path, item, received=100)
        with closing(gate):
            assert si._unknown_cost(queue, item["id"]) == UNKNOWN - 100
            receipt = _receipt(item, used=100)
            reply = si.report(queue, "one", item["token"], receipt)
            assert reply["inspection"]["bytes_read"] + reply["inspection"]["uncertain_bytes"] == UNKNOWN
            for _ in range(3):
                assert gate.record(*args)["idempotent"]
                assert si.report(queue, "one", item["token"], receipt) == reply
            # A later full result cannot overwrite the immutable unknown receipt.
            # Resolving that uncertainty would require a separate, provenance-bound
            # correction record; totals alone cannot justify reducing the cost.
            with pytest.raises(ValueError, match="immutable"):
                gate.record(args[0], "one", item["token"], 206,
                            {"etag": '"fixture-v1"', "content-range": f"bytes 0-{UNKNOWN - 1}/1048576"},
                            UNKNOWN, hashlib.sha256(b"x" * UNKNOWN).hexdigest())
            assert si._unknown_cost(queue, item["id"]) == UNKNOWN - 100
            assert si.report(queue, "one", item["token"], receipt) == reply


def test_distinct_permits_for_same_range_preserve_unknown_cost_and_block_more_spend(tmp_path):
    """A later 206 proves its own transfer, not the earlier request's outcome."""
    total = 16 * 1024 * 1024
    region = "bytes=2949120-3211263"
    with closing(_queue(tmp_path, size=total)) as queue:
        now = [queue.clock()]
        queue.clock = lambda: now[0]
        si.configure(queue, {"step_bytes": 2 * UNKNOWN, "total_max_bytes": total})
        item, = _claim(queue)["items"]
        url = item["task"]["source_url"]
        with closing(NetworkGate(None, tmp_path / "hub" / "queue.sqlite3", interval=0,
                fetch=lambda _: (404, {}, b""), resolver=resolver, clock=lambda: now[0])) as gate:
            gate.bind_source(item["token"], "one", url)
            grants = []
            for request in ("synthetic-old-unknown", "synthetic-later-206"):
                allowance = si.range_permit(queue, "one", item["token"], url, region,
                                            request_id=request)
                assert allowance["allowed"]
                grant = gate.permit(url, worker="one", token=item["token"],
                                    request_id=request, range_header=region)
                assert grant["allowed"]
                grants.append(grant["permit_id"])
                assert si._pending_cost(queue, item["id"]) == (len(grants) * UNKNOWN, len(grants))
                if len(grants) == 1:
                    old_result = (grant["permit_id"], "one", item["token"], None, {}, 0,
                        hashlib.sha256(b"").hexdigest(), "inspection interrupted: actual_bytes_unknown")
                    gate.record(*old_result)
                    assert si._pending_cost(queue, item["id"]) == (UNKNOWN, 1)
                    now[0] += 31  # Respect the failed request's 30-second provider cooldown.
                else:
                    new_result = (grant["permit_id"], "one", item["token"], 206,
                        {"etag": '"fixture-v1"', "content-range": f"bytes 2949120-3211263/{total}"},
                        UNKNOWN, hashlib.sha256(b"x" * UNKNOWN).hexdigest(), None)
                    gate.record(*new_result)
            assert grants[0] != grants[1]
            for _ in range(3):
                assert gate.record(*old_result)["idempotent"]
                assert gate.record(*new_result)["idempotent"]
                assert si._unknown_cost(queue, item["id"]) == UNKNOWN
                assert si._pending_cost(queue, item["id"]) == (2 * UNKNOWN, 2)
            denied = si.range_permit(queue, "one", item["token"], url,
                "bytes=3211264-3211264", etag='"fixture-v1"', request_id="synthetic-over-budget")
            assert denied["allowed"] is False and denied["reason"] == "inspection_budget_exhausted"
            assert queue.db.execute("SELECT count(*) FROM source_inspection_ranges WHERE job=?",
                                    (item["id"],)).fetchone()[0] == 2
            receipt = _receipt(item, used=UNKNOWN, requests=2, status="exhausted",
                version={"etag": '"fixture-v1"', "validator_url": url, "size": total})
            reply = si.report(queue, "one", item["token"], receipt)
            assert reply["action"] == "pause" and not reply["lease_active"]
            assert reply["inspection"]["bytes_read"] == UNKNOWN
            assert reply["inspection"]["uncertain_bytes"] == UNKNOWN
            assert reply["inspection"]["max_bytes"] == 2 * UNKNOWN
            assert si.report(queue, "one", item["token"], receipt) == reply
            assert si._pending_cost(queue, item["id"]) == (0, 0)
            assert si._unknown_cost(queue, item["id"]) == UNKNOWN


def test_unknown_cost_without_retained_permit_provenance_is_not_written_off(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        with queue.db:
            queue.db.execute("UPDATE source_inspections SET uncertain_bytes=? WHERE job=?", (UNKNOWN, item["id"]))
        reply = si.report(queue, "one", item["token"], _receipt(item, used=0, requests=0))
        assert reply["action"] == "pause"
        assert reply["inspection"]["uncertain_bytes"] == UNKNOWN


def test_request_overrun_is_retained_as_a_terminal_result(tmp_path):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        reply = si.report(queue, "one", item["token"], _receipt(item, used=0, requests=33))
        assert reply["action"] == "pause" and reply["budget_overrun"]["excess_requests"] == 1
        assert reply["inspection"]["requests"] == 33


class RejectedResponse(io.BytesIO):
    status = 400

    def getheader(self, name):
        return None


@pytest.mark.parametrize("lost_ack", [False, True])
def test_existing_failure_outbox_finishes_after_exact_old_hub_budget_rejection(tmp_path, lost_ack):
    with closing(_queue(tmp_path)) as queue:
        item, = _claim(queue)["items"]
        journal = sw.Journal(tmp_path / "worker", "mock", "one")
        job = journal.add(item)
        cache = journal.root / "inspections" / item["id"]
        cache.mkdir(parents=True)
        (cache / "response.body").write_bytes(b"kept until committed pause")
        original = _receipt(item, used=64 * 1024 + 1)
        job.update(inspection_cache=str(cache), inspection_outbox=original, phase="returning_failure",
                   outbox={"route": "fail", "body": {"worker": "one", "token": item["token"],
                           "reason": "earlier checkpoint rejected", "retry_after": 60, "phase": "download"}})
        journal.save(job)

        class OldHub:
            rejected = 0
            lost = False

            def call(self, route, body):
                if route == "fail":
                    return queue.fail(body["worker"], body["token"], body["reason"], body["retry_after"], body["phase"])
                assert route == "inspection"
                if body["receipt"]["status"] == "partial":
                    self.rejected += 1
                    response = RejectedResponse(canonical({"error": "inspection exceeded its cumulative grant"}))
                    return sw.Hub._response(self, response, route="inspection")
                reply = si.report(queue, "one", item["token"], body["receipt"])
                if lost_ack and not self.lost and body["receipt"]["status"] == "exhausted":
                    self.lost = True
                    raise sw.RetryLater("reply lost after durable pause")
                return reply

        hub = OldHub()
        if lost_ack:
            with pytest.raises(sw.RetryLater):
                sw.send_pending(hub, journal, job)
            assert cache.exists() and si.claim_slots(queue, queue.clock()) == 1
            assert job["inspection_outbox"]["status"] == "exhausted"
        assert sw.send_pending(hub, journal, job)["status"] == "stale"
        assert hub.rejected == 1 and not cache.exists() and journal.pending() == []
        preserved, = (journal.directory(item["token"]) / "inspection-rejections").glob("*.json")
        assert preserved.read_bytes() == canonical(original)
        assert preserved.stem == hashlib.sha256(canonical(original)).hexdigest()
        assert job["inspection_receipt"]["bytes_read"] == original["bytes_read"]
        assert "inspection_outbox" not in job


@pytest.mark.parametrize("error", [
    sw.HubRequestRejected(400, "inspection", "inspection receipt belongs to another acquisition"),
    sw.HubRequestRejected(400, "review", "inspection exceeded its cumulative grant"),
    sw.RetryLater("response interrupted before outcome was known"),
    ValueError("source hub rejected request with HTTP 400: inspection exceeded its cumulative grant"),
])
def test_unrelated_or_unknown_rejection_preserves_original_checkpoint(tmp_path, error):
    journal = sw.Journal(tmp_path / "worker", "mock", "one")
    job = journal.add({"id": "synthetic-job", "token": "synthetic-token", "task": {}})
    body = {"status": "partial", "bytes_read": 100, "requests": 1}
    job["inspection_outbox"] = body
    journal.save(job)

    class Hub:
        def call(self, *args):
            raise error

    with pytest.raises(type(error)):
        iw.reconcile(Hub(), journal, job)
    assert job["inspection_outbox"] == body
    assert not (journal.directory(job["token"]) / "inspection-rejections").exists()
