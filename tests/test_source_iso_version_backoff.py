"""Exercise ISO parse cooldown through durable worker and Hub receipts, offline."""
from contextlib import closing
import hashlib

import pytest

from creeperman import source_worker
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task


REASON = "File structure version expected to be 1"


def task(fmt="iso9660", version="v1"):
    return target_task(dict(source_id="fixture-disc", source_url="https://data.example.org/disc.iso",
                            origin_family="fixture-media", format=fmt, version=version))


def original(content):
    return dict(sha256=hashlib.sha256(content).hexdigest(), bytes=len(content))


def copy(ref, worker):
    return dict(ref, worker=worker, path="fixture-" + ref["sha256"])


def attempt(queue, clock, seq, *, body=b"aaa", reason=REASON, phase="parse", delay=60, fmt="iso9660"):
    worker = "reader"
    item, = queue.claim(worker, 1, [fmt], "claim-" + str(seq))["items"]
    token = item["token"]
    if body is not None:
        ref = original(body)
        queue.acquired(worker, token, ref, copy(ref, worker))
    reply = queue.fail(worker, token, reason, retry_after=delay, phase=phase)
    assert reply["status"] == "retry_scheduled"
    assert queue.fail(worker, token, reason, retry_after=delay, phase=phase) == reply
    wait = reply["next_epoch"] - clock[0]
    clock[0] = reply["next_epoch"]
    return wait


def test_third_identical_failure_sleeps_and_fresh_version_runs_immediately(tmp_path):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        old, _ = queue.enqueue(task())
        assert [attempt(queue, clock, i) for i in range(3)] == [60, 120, 21600]
        clock[0] -= 21599
        assert not queue.claim("reader", 1, ["iso9660"], "early")["items"]
        new, _ = queue.enqueue(task(version="v2"))
        assert new != old
        item, = queue.claim("reader", 1, ["iso9660"], "fresh")["items"]
        assert item["id"] == new
        assert queue.fail("reader", item["token"], REASON, phase="parse")["next_epoch"] == clock[0] + 60


@pytest.mark.parametrize("kwargs,expected", [
    ({"body": None}, [60, 120, 240]),
    ({"phase": "download"}, [60, 60, 60]),
    ({"phase": "review"}, [60, 60, 60]),
    ({"reason": REASON + " (other)"}, [60, 120, 240]),
    ({"fmt": "cdxj"}, [60, 120, 240]),
    ({"delay": 90}, [90, 90, 90]),
])
def test_no_other_retry_change(tmp_path, kwargs, expected):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        queue.enqueue(task(kwargs.get("fmt", "iso9660")))
        assert [attempt(queue, clock, i, **kwargs) for i in range(3)] == expected


@pytest.mark.parametrize("second", [b"aaa", None])
def test_changed_bytes_or_missing_receipt_do_not_inherit_optical_delay(tmp_path, second):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        samples = [b"aaa", second, b"bbb", b"bbb", b"bbb"]
        assert [attempt(queue, clock, i, body=b) for i, b in enumerate(samples)] == [60, 120, 240, 480, 21600]


def test_worker_announces_acquisition_before_returning_parse_failure(tmp_path):
    clock = [100.]
    with closing(SourceQueue(tmp_path / "hub", clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "reader")
        routes = []

        class Hub:
            def call(self, route, body):
                routes.append(route)
                if route == "acquired":
                    return queue.acquired(body["worker"], body["token"], body["input"], body["raw_cache"])
                assert route == "fail"
                return queue.fail(**body)

        for i, delay in enumerate((60, 120, 21600)):
            item, = queue.claim("reader", 1, ["iso9660"], str(i))["items"]
            job = journal.add(item)
            job.update(phase="returning_failure", raw_cache=copy(original(b"aaa"), "reader"),
                       outbox={"route": "fail", "body": dict(worker="reader", token=item["token"],
                                                              reason=REASON, phase="parse", retry_after=60)})
            journal.save(job)
            receipt = source_worker.send_pending(Hub(), journal, job)
            assert receipt["next_epoch"] == clock[0] + delay
            clock[0] += delay
        assert routes == ["acquired", "fail"] * 3
