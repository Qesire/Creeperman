"""Run against isolated, synthetic Hub SQLite ledgers. Never open a cloud connection."""
from contextlib import closing
import hashlib
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from creeperman import source_stage_retention as stages
from creeperman.core import canonical
from creeperman.locking import collector_lock
from creeperman.source_hub import lifecycle
from creeperman.source_queue import SourceQueue
from test_source_queue import delivery, task
from test_source_hub import serving


@pytest.fixture
def queue(tmp_path):
    with closing(SourceQueue(tmp_path / "hub", lease_seconds=5, clock=lambda: 100)) as q:
        yield q


def stale(queue, job, n, data=b'synthetic output\n', *, sha=None, status="expired"):
    token = f"{n:032x}"
    sha = sha or hashlib.sha256(data).hexdigest()
    with queue.db:
        queue.db.execute("INSERT INTO source_leases VALUES(?,?,?,10,20,21,?)",
                         (token, job, "fixture", status))
    p = queue.upload_path(token, sha, "fixture")
    p.write_bytes(data)
    os.utime(p, (100, 100))
    return p


def pair(queue):
    jid, _ = queue.enqueue(task())
    return stale(queue, jid, 1), stale(queue, jid, 2)


def published(queue):
    jid, _ = queue.enqueue(task())
    first, = queue.claim("old", 1, ["cdxj"], "1")["items"]
    manifest, _, raw = delivery(queue, first, "old")
    sha = manifest["result"]["sha256"]
    stage = queue.upload_path(first["token"], sha, "old")
    os.utime(stage, (100, 100))
    queue.clock = lambda: 106
    second, = queue.claim("new", 1, ["cdxj"], "2")["items"]
    manifest, cache, same = delivery(queue, second, "new")
    assert same == raw
    assert queue.complete("new", second["token"], manifest, cache)["status"] == "committed"
    return jid, stage, queue.result_path(sha), Path(cache["path"])


def test_actual_expired_retry_published_hash_and_replacement_fence(queue):
    jid, stage, result, original = published(queue)
    original_raw, raw = original.read_bytes(), result.read_bytes()
    # An old but still committed token may upload a replacement review.
    worker, token = queue.db.execute("SELECT worker,token FROM source_jobs WHERE id=?", (jid,)).fetchone()
    review_stage = queue.upload_path(token, result.stem, worker)
    review_stage.write_bytes(raw)
    os.utime(review_stage, (100, 100))
    locks = set(stage.parent.glob("*.lock"))  # The original completion already locked its upload.
    dry = stages.sweep(queue.state)
    assert dry["verified_redundant"] == 1 and not dry["removed"] and stage.exists()
    assert set(stage.parent.glob("*.lock")) == locks
    count = queue.db.total_changes
    report = stages.sweep(queue.state, apply=True)
    assert report["removed"] == report["from_published"] == 1 and report["removed_bytes"] == len(raw)
    assert not stage.exists() and result.read_bytes() == raw == review_stage.read_bytes()
    assert original.read_bytes() == original_raw
    assert queue.db.total_changes == count
    assert stages.sweep(queue.state, apply=True)["removed"] == 0


@pytest.mark.parametrize("damage", ["published", "part", "missing", "wrong_receipt", "no_initial_review"])
def test_absent_or_unverifiable_publication_is_not_a_proof(queue, damage):
    jid, stage, result, original = published(queue)
    if damage in ("part", "published"):
        path = stage if damage == "part" else result
        path.write_bytes(b"x" * path.stat().st_size)
        os.utime(path, (100, 100))
    elif damage == "missing":
        result.unlink()
    elif damage == "wrong_receipt":
        with queue.db:
            queue.db.execute("UPDATE source_deliveries SET result_delivery='review_only' WHERE job=?", (jid,))
    else:
        stage = stale(queue, jid, 51, b"no review")
        queue.result_path(hashlib.sha256(b"no review").hexdigest()).write_bytes(b"no review")
    stages.sweep(queue.state, apply=True)
    assert stage.exists() and original.exists()


def test_initial_review_bound_to_same_job(queue):
    jid, old, _, _ = published(queue)
    raw = b"review fixture"
    sha = hashlib.sha256(raw).hexdigest()
    stage = stale(queue, jid, 42, raw)
    result = queue.result_path(sha)
    result.write_bytes(raw)
    with queue.db:
        queue.db.execute("UPDATE source_initial_reviews SET manifest=? WHERE job=?",
                         (canonical({"result": {"sha256":sha, "bytes":len(raw)}}).decode(), jid))
    report = stages.sweep(queue.state, apply=True)
    assert report["from_published"] == 2 and not old.exists() and not stage.exists()
    assert result.read_bytes() == raw


def test_identical_unpublished_pairs_keep_one_per_task_and_digest(queue):
    first, other = pair(queue)
    job = queue.db.execute("SELECT id FROM source_jobs").fetchone()[0]
    different, _ = queue.enqueue(task(source_url="https://example.org/other.cdxj"))
    single = stale(queue, different, 3)
    review1, review2 = stale(queue, job, 4, b"review"), stale(queue, job, 5, b"review")
    exp = other.stat().st_size + review2.stat().st_size
    report = stages.sweep(queue.state, apply=True)
    assert report["removed"] == report["from_duplicates"] == 2
    assert report["removed_bytes"] == exp
    assert first.is_file() and review1.is_file() and single.is_file()
    assert not other.exists() and not review2.exists()
    assert not list((queue.state / "results").iterdir())
    assert not stages.sweep(queue.state, apply=True)["removed"]


def test_new_parse_does_not_strand_verified_duplicates_of_an_older_result(queue):
    jid, old_published, current, original = published(queue)
    current_bytes, original_bytes = current.read_bytes(), original.read_bytes()
    a, b = stale(queue, jid, 101, b"old parser"), stale(queue, jid, 102, b"old parser")
    only = stale(queue, jid, 103, b"old review")
    report = stages.sweep(queue.state, apply=True)
    assert report["from_duplicates"] == report["from_published"] == 1
    assert report["removed"] == 2 and not old_published.exists()
    assert a.read_bytes() == b"old parser" and not b.exists() and only.read_bytes() == b"old review"
    assert current.read_bytes() == current_bytes and original.read_bytes() == original_bytes
    assert not stages.sweep(queue.state, apply=True)["removed"]


@pytest.mark.parametrize("kind", ["missing_current", "unbound", "unfinished", "active",
                                  "unbound_target", "review", "corrupt_peer", "target_race"])
def test_new_parse_still_protects_unproven_or_referenced_stages(queue, monkeypatch, kind):
    jid, old, current, _ = published(queue)
    data = current.read_bytes() if kind == "missing_current" else b"prior output"
    a, b = stale(queue, jid, 110, data), stale(queue, jid, 111, data)
    sha = hashlib.sha256(data).hexdigest()
    target = queue.result_path(sha)
    with queue.db:
        if kind == "missing_current":
            current.unlink()
        elif kind == "unbound":
            queue.db.execute("UPDATE source_jobs SET token=NULL WHERE id=?", (jid,))
        elif kind == "unfinished":
            queue.db.execute("UPDATE source_leases SET ended=NULL WHERE status='committed'")
        elif kind == "active":
            queue.db.execute("INSERT INTO source_leases VALUES(?,?,?,10,20,NULL,'leased')",
                             ("a"*32, jid, "another"))
        elif kind == "unbound_target":
            target.write_bytes(data)
        elif kind == "review":
            ref = canonical({"result":{"sha256":sha,"bytes":len(data)}}).decode()
            queue.db.execute("UPDATE source_initial_reviews SET manifest=? WHERE job=?", (ref, jid))
        elif kind == "corrupt_peer":
            b.write_bytes(b"x" * len(data))
            os.utime(b, (100, 100))
        elif kind == "target_race":
            verify = stages._verified

            def interleave(item, *args):
                ok = verify(item, *args)
                if item.path == b:
                    target.write_bytes(data)
                return ok

            monkeypatch.setattr(stages, "_verified", interleave)
    report = stages.sweep(queue.state, apply=True)
    assert report["from_duplicates"] == 0 and a.exists() and b.exists()
    if kind == "missing_current":
        assert old.exists()
    if kind == "target_race":
        assert target.is_file()


@pytest.mark.parametrize("kind", ["held", "fresh", "future", "unended", "current", "busy",
                                  "active_job", "partial", "corrupt", "linked", "stop", "unsafe_name"])
def test_protect_inflight_or_unproven_payloads(queue, kind):
    first, second = pair(queue)
    stop = threading.Event()
    with queue.db:
        if kind == "held":
            queue.db.execute("UPDATE source_leases SET status='handed_off'")
        elif kind == "fresh":
            os.utime(first, None)
        elif kind == "future":
            queue.db.execute("UPDATE source_leases SET until_epoch=?", (time.time()+60,))
        elif kind == "unended":
            queue.db.execute("UPDATE source_leases SET ended=NULL")
        elif kind == "current":
            queue.db.execute("UPDATE source_jobs SET token=?", (first.name[:32],))
        elif kind == "active_job":
            queue.claim("active", 1, ["cdxj"], "further")
        elif kind == "partial":
            for path in (first, second):
                path.write_bytes(path.read_bytes()[:4])
                os.utime(path, (100, 100))
        elif kind == "corrupt":
            second.write_bytes(b"x" * first.stat().st_size)
            os.utime(second, (100, 100))
        elif kind == "linked":
            os.link(first, queue.state / "extra")
        elif kind == "unsafe_name":
            second = second.rename(second.with_name("x" + second.name))
        elif kind == "stop":
            stop.set()
    if kind == "busy":
        with collector_lock(str(first) + ".publish"):
            report = stages.sweep(queue.state, apply=True)
            assert report["busy"] == 1
    else:
        report = stages.sweep(queue.state, apply=True, stop=stop)
    assert not report["removed"] and first.exists() and second.exists()


@pytest.mark.parametrize("change", ["new_lease", "swapped_survivor", "changed_part", "cancel"])
def test_recheck_after_hash_without_holding_writer_or_publication_locks(queue, monkeypatch, change):
    first, second = pair(queue)
    stop = threading.Event()
    verify = stages._verified

    def interleave(item, *args):
        ok = verify(item, *args)
        if item.path == second:
            with collector_lock(str(second) + ".publish"):
                if change == "new_lease":
                    queue.claim("new", 1, ["cdxj"], "other")
                if change == "swapped_survivor":
                    replacement = first.with_suffix(".swap")
                    replacement.write_bytes(first.read_bytes())
                    replacement.replace(first)
                if change == "changed_part":
                    second.write_bytes(b"new prefix")
                if change == "cancel":
                    stop.set()
        return ok

    monkeypatch.setattr(stages, "_verified", interleave)
    assert stages.sweep(queue.state, apply=True, stop=stop)["removed"] == 0
    assert first.exists() and second.exists()


def test_parallel_sweeps_count_each_removal_once(queue):
    paths = pair(queue)
    reports = []
    threads = [threading.Thread(target=lambda: reports.append(stages.sweep(queue.state, apply=True)))
               for _ in range(3)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(5)
    assert len(reports) == 3 and sum(x["removed"] for x in reports) == 1
    assert sum(p.is_file() for p in paths) == 1


def test_interrupt_and_restart_are_safe(queue, monkeypatch):
    first, second = pair(queue)
    stop = threading.Event()
    server = SimpleNamespace(state=queue.state, stage_retention=None)
    verify = stages._verified

    def interrupt(file, *args):
        stop.set()
        return verify(file, *args)
    monkeypatch.setattr(stages, "_verified", interrupt)
    stages.maintain(server, stop, delay=0)
    assert server.stage_retention["cancelled"] and first.exists() and second.exists()
    monkeypatch.setattr(stages, "_verified", verify)
    assert stages.sweep(queue.state, apply=True)["removed"] == 1


def test_service_hook_lifetime_and_heartbeat(tmp_path, monkeypatch):
    started = threading.Event()
    stopped = threading.Event()

    def run(server, stop):
        server.stage_retention = {"running": True}
        started.set()
        stop.wait(5)
        stopped.set()
    monkeypatch.setattr(stages, "maintain", run)
    with serving(tmp_path) as server:
        with lifecycle(server, intake_seconds=.1):
            assert started.wait(3)
            assert server.activity(include_metrics=False)["stage_retention"]["running"]
        assert stopped.is_set()
