"""Scheduling, crash boundaries, capacity and actual zstd byte streams."""
import errno
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

zstd = pytest.importorskip("zstandard")

from d140_support import Fleet, cdx, lose_once, responses
from relevance_fixtures import target_task

from creeperman.d140 import evidence, worker
from creeperman.d140.common import MIB, Limits, database, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.protocol import batch_id
from creeperman.locking import CollectorBusy, collector_lock


def test_explicit_admission_and_immutable_identity(tmp_path):
    fleet = Fleet(tmp_path)
    task = fleet.enqueue()
    assert fleet.enqueue(output=5000, priority=7) == task
    for changes in ({"source_semantics": None}, {"source_role": "finding_aid"},
                    {"origin_family": "Common Crawl"}, {"source_id": "common-crawl-2026"},
                    {"checksums": {"sha256": "0" * 64}}):
        with pytest.raises(ValueError):
            fleet.central.enqueue({**fleet.source(), **changes}, provider="provider", contract="fixture",
                                  transport="retained", output_max_bytes=MIB)
    assert fleet.worker.tick()["state"] == "complete"
    assert fleet.enqueue() == task
    assert fleet.worker.tick()["state"] == "waiting"
    manifest = fleet.pending()[0]["manifest"]
    canonical = json.dumps({k: manifest[k] for k in ("task_id", "attempt_id", "subbatch_index", "payload_sha256")},
                           separators=(",", ":"), sort_keys=True).encode()
    assert hashlib.sha256(canonical).hexdigest() == manifest["batch_id"]


def test_parallel_claim_replay_and_actor_conflict(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(online=True)
    request = fleet.claim()
    with ThreadPoolExecutor(max_workers=5) as pool:
        answers = list(pool.map(lambda _: fleet.central.claim_batch("w", request), range(10)))
    assert all(answer == answers[0] for answer in answers)
    assert len(answers[0]["tasks"]) == 1
    with pytest.raises(ValueError, match="conflicting request"):
        fleet.central.claim_batch("w", {**request, "limit": 0})
    with pytest.raises(ValueError, match="identity"):
        fleet.central.claim_batch("peer", request)
    with pytest.raises(ValueError):
        fleet.central.list_pending("w")
    with pytest.raises(ValueError):
        fleet.central.ack_batch("w", {})
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM conflicts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (2, MIB)


@pytest.mark.parametrize("method", ["claim_batch", "report_batch"])
def test_lost_reply_restarts_from_same_request(tmp_path, method, monkeypatch):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    seen = lose_once(monkeypatch, fleet.central, method)
    with pytest.raises(ConnectionError):
        fleet.worker.tick()
    assert fleet.restart().tick()["state"] == "complete"
    assert len(seen) == 2 and seen[0] == seen[1]
    assert len(fleet.pending()) == 1


def test_late_result_keeps_new_owner_and_cost(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    task = fleet.enqueue(online=True)
    with monkeypatch.context() as patch:
        patch.setattr(fleet.central, "report_batch", lambda *args: pytest.fail("simulated stop"))
        with pytest.raises(pytest.fail.Exception):
            fleet.restart(opener=responses((404, {}, b""), (200, {}, cdx()))).tick()
    fleet.now += 61
    new, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    result = fleet.restart().tick()
    assert result["late"] and fleet.pending()[0]["late"]
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT state,attempt_id,cursor FROM tasks WHERE task_id=?", (task,)).fetchone()
                     ) == ("LEASED", new["attempt_id"], 1)
        assert tuple(db.execute("SELECT requests,bytes,busy_until FROM providers").fetchone()
                     ) == (4, MIB + len(cdx()), new["lease_until"])


def test_partial_prefix_remainder_and_oversized_record(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1, page=2))
    fleet.enqueue(cdx() * 5)
    for start, end, state in [(1, 3, "partial"), (3, 5, "partial"), (5, 6, "complete")]:
        fleet.now += 5
        result = fleet.worker.tick()
        assert result["state"] == state
        assert result["coverage"] == {"start": start, "end": end}
        with database(fleet.central.path) as db:
            attempt = db.execute("SELECT ready_at,started_at FROM attempts WHERE attempt_id=?",
                                 (result["attempt_id"],)).fetchone()
            assert tuple(attempt) == (fleet.now - 5, fleet.now)
            assert db.execute("SELECT ready_at FROM tasks WHERE task_id=?", (result["task_id"],)
                              ).fetchone()[0] == (fleet.now if state == "partial" else None)
    fleet.enqueue(name="dense", output=40)
    assert fleet.worker.tick()["state"] == "blocked"
    assert not list(fleet.box.directory.glob("*.part"))
    fleet.enqueue(raw=b"", name="empty")
    empty = fleet.worker.tick()
    assert empty["state"] == "complete" and not empty["accepted"]
    fleet.enqueue(raw=cdx(), name="missing", end=5)
    assert fleet.worker.tick()["state"] == "blocked"


def test_ready_to_actual_start_metrics_and_export(tmp_path):
    from creeperman.d140 import metrics

    fleet = Fleet(tmp_path)
    fleet.enqueue(not_before=fleet.now + 20)
    assert fleet.worker.tick()["state"] == "waiting"
    fleet.now += 25
    result = fleet.worker.tick()
    assert result["state"] == "complete" and result["cost"]["started_at"] == fleet.now
    status = metrics.status("frontier", fleet.root / "control")
    assert status["ready_to_start"] == {"attempts": 1, "missing": 0, "clock_anomalies": 0,
        "samples": 1, "p50_ms": 5000, "p95_ms": 5000, "p99_ms": 5000}
    assert "p99_ms" in status["handler_before_commit"]["claim_batch"]
    export = tmp_path / "attempts.jsonl"
    metrics.attempts(fleet.central, export)
    row = json.loads(export.read_text())
    assert row["ready_at"] == fleet.now - 5 and row["started_at"] == fleet.now
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE attempts SET started_at=ready_at-1")
    skewed = metrics.status("frontier", fleet.root / "control")["ready_to_start"]
    assert skewed["clock_anomalies"] == 1 and skewed["samples"] == 0
    assert skewed["p50_ms"] is skewed["p95_ms"] is skewed["p99_ms"] is None


def test_ready_timestamp_migration_preserves_unknown_and_refresh_epochs(tmp_path):
    from d140_support import KIND
    from creeperman.d140 import dispatch

    fleet = Fleet(tmp_path)
    task = fleet.enqueue()
    with database(fleet.central.path, write=True) as db:
        db.execute("ALTER TABLE attempts DROP COLUMN started_at")
        db.execute("ALTER TABLE attempts DROP COLUMN ready_at")
        db.execute("ALTER TABLE tasks DROP COLUMN ready_at")
    Frontier(fleet.root / "control", workers=fleet.central.workers, consumer_id="pc", data_kind=KIND,
             providers=fleet.central.providers, clock=fleet.clock, lease_seconds=60)
    with database(fleet.central.path, write=True) as db:
        assert db.execute("SELECT ready_at FROM tasks WHERE task_id=?", (task,)).fetchone()[0] is None
        db.execute("UPDATE tasks SET state='DEFERRED',not_before=? WHERE task_id=?", (fleet.now - 10, task))
        dispatch.refresh(db, fleet.now)
        assert db.execute("SELECT ready_at FROM tasks WHERE task_id=?", (task,)).fetchone()[0] == fleet.now - 10
        db.execute("UPDATE tasks SET state='LEASED',lease_until=?,ready_at=NULL WHERE task_id=?",
                   (fleet.now - 5, task))
        dispatch.refresh(db, fleet.now)
        assert db.execute("SELECT ready_at FROM tasks WHERE task_id=?", (task,)).fetchone()[0] == fleet.now - 5


def test_soft_stop_still_cleans_and_paginates(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1, page=2), soft=1)
    fleet.enqueue(cdx() * 2)
    fleet.enqueue(name="second")
    assert fleet.worker.tick()["state"] == "complete"
    assert fleet.worker.tick()["reason"] == "outbox_pressure"
    entries = fleet.pending()
    assert len(entries) == 2
    ack = fleet.ack()
    bad = {**ack, "receipts": [ack["receipts"][0], {**ack["receipts"][1], "sha256": "0"*64}]}
    with pytest.raises(ValueError):
        fleet.central.ack_batch("pc", bad)
    assert fleet.pending() == entries
    original = fleet.central.ack_batch("pc", ack)
    blocked = entries[0]["manifest"]["batch_id"]
    with fleet.box.reader(blocked):
        assert fleet.worker.tick()["acked"] == 2
        assert fleet.box.file(blocked).is_file()
    fleet.restart().tick()
    assert not fleet.box.file(blocked).exists()
    assert fleet.central.ack_batch("pc", {**ack, "request_id": uid()}) == original
    assert not fleet.central.claim_batch("w", fleet.claim(limit=0))["acked_batches"]
    assert len(fleet.pending()) == 1
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 2


def test_incremental_capacity_matches_files_through_ack_cleanup_and_recovery(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() * 2)
    assert fleet.worker.tick()["state"] == "complete"
    with database(fleet.box.path) as db:
        expected = db.execute("SELECT sum(bytes) FROM files").fetchone()[0]
        assert fleet.box.capacity()["used"] == expected
        assert db.execute("SELECT bytes FROM capacity_totals").fetchone()[0] == expected
    receipt = fleet.ack()
    fleet.central.ack_batch("pc", receipt)
    assert fleet.restart().tick()["state"] == "waiting"
    assert fleet.box.capacity()["used"] == 0
    orphan = fleet.box.directory / ("f" * 64 + ".ndjson.zst")
    orphan.write_bytes(b"orphan")
    fleet.box.recover()
    assert fleet.box.capacity()["used"] == len(b"orphan")
    restarted = Fleet(tmp_path)
    assert restarted.box.capacity()["used"] == len(b"orphan")
    with database(fleet.box.path) as db:
        assert db.execute("SELECT bytes FROM capacity_totals").fetchone()[0] == 0


def test_crash_between_publication_and_report(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() * 3)
    import creeperman.d140.outbox as module
    real = module.publish

    def crash(*args):
        real(*args)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(module, "publish", crash)
        with pytest.raises(KeyboardInterrupt):
            fleet.worker.tick()
    assert not fleet.pending()
    (fleet.box.directory / "invalid.part").write_bytes(b"uncommitted")
    (fleet.box.directory / ("0"*64 + ".ndjson.zst")).write_bytes(b"orphan")
    recovered = fleet.restart().tick()
    assert recovered["coverage"] == {"start": 1, "end": 2}
    assert next(fleet.box.quarantine.glob("*.orphan")).read_bytes() == b"orphan"
    assert not list(fleet.box.directory.glob("*.part"))
    fleet.now += 31
    assert fleet.worker.tick()["coverage"] == {"start": 2, "end": 4}
    assert len(fleet.pending()) == 3


def test_loss_is_not_an_ack_and_requires_an_exact_repair(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx()*3)
    fleet.worker.tick()
    item = fleet.pending()[1]["manifest"]
    bid = item["batch_id"]
    fleet.box.file(bid).unlink()
    assert fleet.restart().tick()["state"] == "waiting"
    assert len(fleet.pending()) == 3
    repair = fleet.central.lost(bid, "disk lost", recover=True)
    assert len(fleet.pending()) == 2
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT not_before,enqueued,ready_at FROM tasks WHERE task_id=?",
                                (repair,)).fetchone()) == (fleet.now, fleet.now, fleet.now)
    recovered = fleet.worker.tick()
    assert recovered["task_id"] == repair and recovered["coverage"] == item["coverage"]
    assert len(fleet.pending()) == 3
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT state,loss_reason FROM batches WHERE batch_id=?", (bid,)).fetchone()
                     ) == ("PENDING", "disk lost")


def test_unlink_interrupted_resume_only_with_permission(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    batch, = fleet.worker.tick()["accepted"]
    fleet.central.ack_batch("pc", fleet.ack())
    import creeperman.d140.outbox as module
    original = module.sync_dir

    def crash(path):
        if path == fleet.box.directory and not fleet.box.file(batch).exists():
            raise KeyboardInterrupt
        original(path)
    with monkeypatch.context() as patch:
        patch.setattr(module, "sync_dir", crash)
        with pytest.raises(KeyboardInterrupt):
            fleet.worker.tick()
    assert fleet.restart().tick()["cleaned"] == 1
    assert not fleet.central.claim_batch("w", fleet.claim(limit=0))["acked_batches"]


def test_reservation_exclusion_enospc_and_recovery(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path, limits=Limits(records=1), soft=MIB, hard=MIB)
    fleet.enqueue(cdx()*3)
    with collector_lock(fleet.box.root / "scheduler"), pytest.raises(CollectorBusy):
        fleet.worker.tick()
    real = worker.encode

    def interrupted(*args):
        room = fleet.box.capacity()
        assert room["used"] + room["reserved"] == MIB
        if room["used"]:
            raise OSError(errno.ENOSPC, "out of space")
        return real(*args)
    with monkeypatch.context() as patch:
        patch.setattr(worker, "encode", interrupted)
        result = fleet.worker.tick()
    assert result["reason"] == "space_pressure" and len(fleet.pending()) == 1
    fleet.now += 31
    assert fleet.worker.tick()["reason"] == "no_eligible_task"
    fleet.central.ack_batch("pc", fleet.ack())
    fleet.worker.tick()
    assert fleet.worker.tick()["state"] == "complete"


@pytest.mark.parametrize("denial,wait", [
    ((429, {"Retry-After": "180"}, b""), 180),
    ((200, {"Cache-Control": "max-age=240"}, b"User-agent: *\nDisallow: /\n"), 240),
    ((200, {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "10200"}, b""), 200),
])
def test_provider_freeze_across_workers(tmp_path, denial, wait):
    fleet = Fleet(tmp_path)
    fleet.enqueue(online=True)
    fleet.enqueue(online=True, name="other")
    result = fleet.restart(opener=responses(denial)).tick()
    assert result["state"] == "retry" and result["cost"]["requests"] == 1
    fleet.now += wait-1
    assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    fleet.now += 2
    assert fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]


def test_unknown_http_cost_stays_charged_after_process_loss(tmp_path):
    fleet = Fleet(tmp_path, requests=2, size=MIB)
    fleet.enqueue(online=True)

    @contextmanager
    def crash(*args):
        raise KeyboardInterrupt
        yield

    with pytest.raises(KeyboardInterrupt):
        fleet.restart(opener=crash).tick()
    assert fleet.restart().tick()["cost"]["unknown"]
    fleet.now += 70
    assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]


def test_zstd_truncation_and_metadata_forgery_even_with_rehashed_bytes(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    fleet.worker.tick()
    entry, = fleet.pending()
    m = entry["manifest"]
    path = fleet.box.file(m["batch_id"])
    raw = path.read_bytes()
    data = zstd.ZstdDecompressor().decompress(raw)
    for bad in (raw[:-1], raw + b"junk", raw + zstd.ZstdCompressor().compress(b""),
                zstd.ZstdCompressor(write_checksum=True).compress(data.replace(b"1999", b"1997", 1))):
        path.write_bytes(bad)
        altered = {**m, "compressed_bytes": len(bad), "payload_sha256": hashlib.sha256(bad).hexdigest()}
        altered["batch_id"] = batch_id(altered)
        with pytest.raises(ValueError):
            evidence.verify(path, entry["task"], altered, fleet.limits)


def test_tight_volume_and_unavailable_provider_do_not_issue_wrong_grants(tmp_path):
    fleet = Fleet(tmp_path)
    fleet.enqueue(online=True, priority=10)
    fleet.enqueue(name="another", online=True, priority=9)
    fleet.enqueue(name="offline")
    only_retained = fleet.central.claim_batch("w", fleet.claim(available_volume_bytes=MIB))["tasks"]
    assert len(only_retained) == 1 and only_retained[0]["transport"] == "retained"
    remote = fleet.central.claim_batch("peer", fleet.claim("peer", limit=8))["tasks"]
    assert len(remote) == 1 and remote[0]["transport"] == "https"
    fleet.enqueue(name="still-runnable")
    assert fleet.central.claim_batch("w", fleet.claim())["tasks"][0]["transport"] == "retained"


def test_ack_pagination_passes_an_unreadable_head(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(records=1, page=1))
    for i in range(4):
        fleet.enqueue(name=f"example{i}")
        assert fleet.worker.tick()["state"] == "complete"
    for _ in range(4):
        fleet.central.ack_batch("pc", fleet.ack())
    with database(fleet.central.path) as db:
        first = db.execute("SELECT min(batch_id) FROM batches").fetchone()[0]
    fleet.box.file(first).write_bytes(b"wrong")
    for _ in range(7):
        fleet.worker.tick(paused=True)
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 3
        assert db.execute("SELECT batch_id FROM batches WHERE state='RECEIVED'").fetchone()[0] == first
    with database(fleet.box.path) as db:
        assert db.execute("SELECT reason FROM anomalies WHERE batch_id=?", (first,)).fetchone()[0] == (
            "authorized_hash_conflict")
    assert fleet.box.file(first).read_bytes() == b"wrong"


def test_restart_does_not_report_disappeared_unpublished_batch(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx()*3)
    with monkeypatch.context() as patch:
        def crash(*args):
            raise KeyboardInterrupt
        patch.setattr(fleet.box, "prepare_report", crash)
        with pytest.raises(KeyboardInterrupt):
            fleet.worker.tick()
    _, lease, _ = fleet.box.journal()
    frames = fleet.box.manifests(lease["attempt_id"])
    fleet.box.file(frames[1]["batch_id"]).unlink()
    result = fleet.restart().tick()
    assert result["reason"] == "loss_before_report"
    assert result["coverage"] == {"start": 1, "end": 2} and len(fleet.pending()) == 1
    with pytest.raises(FileNotFoundError), fleet.box.reader(frames[-1]["batch_id"]):
        pytest.fail("unreported suffix is private")


def test_changed_input_cannot_publish_even_an_initial_prefix(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    original = worker._fingerprint
    calls = []
    def changed(stat):
        calls.append(1)
        return (*original(stat), len(calls))
    monkeypatch.setattr(worker, "_fingerprint", changed)
    result = fleet.worker.tick()
    assert result["state"] == "blocked" and result["reason"] == "original_changed"
    assert not fleet.pending()


def test_small_rpc_cap_keeps_manifest_page_replayable(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(rpc=8192, page=64, records=1))
    fleet.enqueue(cdx()*13)
    first = fleet.worker.tick()
    assert first["state"] == "partial" and len(first["accepted"]) == 6
    assert fleet.worker.tick()["state"] == "partial"
    assert fleet.worker.tick()["state"] == "complete"
    cursor = ""
    ids = []
    while True:
        page = fleet.central.list_pending("pc", after=cursor)
        assert len(json.dumps(page, separators=(",", ":")).encode()) <= 8192
        ids.extend(e["manifest"]["batch_id"] for e in page["batches"])
        if not (cursor := page["next_cursor"]):
            break
    assert len(set(ids)) == len(ids) == 13


def test_operator_resume_preserves_scope_and_never_reopens_finished_work(tmp_path):
    fleet = Fleet(tmp_path)
    task = fleet.enqueue(cdx()*3, output=3)
    assert fleet.worker.tick()["state"] == "blocked"
    resume = fleet.central.resume(task, "increased capacity", output_max_bytes=MIB)
    assert resume["cursor"] == 1 and resume["task_id"] == task
    assert fleet.worker.tick()["state"] == "complete"
    with pytest.raises(ValueError, match="blocked task"):
        fleet.central.resume(task, "duplicate")
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM resumptions").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2


def _exit_with_unreported_frames(root):
    import os

    fleet = Fleet(root, limits=Limits(records=1))
    def stop(*args):
        os._exit(73)
    fleet.box.prepare_report = stop
    fleet.worker.tick()


def test_process_exit_between_frame_publication_and_manifest_report(tmp_path):
    import multiprocessing

    fleet = Fleet(tmp_path, limits=Limits(records=1))
    fleet.enqueue(cdx() + cdx("two.org"))
    child = multiprocessing.get_context("spawn").Process(target=_exit_with_unreported_frames, args=(tmp_path,))
    child.start()
    child.join(60)
    if child.is_alive():
        child.terminate()
        child.join(10)
    assert child.exitcode == 73 and not fleet.pending()
    stored = sorted(p.stem.split(".")[0] for p in fleet.box.directory.glob("*.ndjson.zst"))
    assert len(stored) == 2
    result = fleet.restart().tick()
    assert result["state"] == "retry" and result["coverage"] == {"start": 1, "end": 3}
    assert sorted(result["accepted"]) == stored


def test_gzip_preserves_mixed_line_endings_and_unfiltered_metadata(tmp_path):
    import gzip

    fleet = Fleet(tmp_path)
    raw = (cdx("first.org", status="504", mime="application/octet-stream")[:-1] + b"\r"
           + cdx("second.org", timestamp="20000101000000")[:-1] + b"\r\n"
           + b"malformed line\n" + cdx("www.first.org")[:-1])
    data = gzip.compress(raw)
    fleet.enqueue(data)
    assert fleet.worker.tick()["state"] == "complete"
    entry, = fleet.pending()
    m = entry["manifest"]
    rows = list(evidence.records(fleet.box.file(m["batch_id"]), entry["task"], m, fleet.limits))
    assert b"".join(row["raw"].encode() for row in rows) == raw
    assert rows[0]["capture_status"] == "504" and rows[0]["capture_mimetype"] == "application/octet-stream"
    assert rows[1]["observed_year"] is None and rows[2]["type"] == "rejection"
    assert rows[3]["hostname"] == "www.first.org" and rows[3]["locator"] == "line:4"
    fleet.enqueue(data[:-4], name="cut")
    assert fleet.worker.tick()["state"] == "blocked"


def test_no_new_request_if_local_persistence_exhausts_grant(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    fleet.enqueue(online=True)
    persist = fleet.box.update_cost
    def delayed(cost):
        persist(cost)
        if cost["unknown"]:
            fleet.now += 61
    monkeypatch.setattr(fleet.box, "update_cost", delayed)
    result = fleet.restart(opener=responses()).tick()
    assert result["reason"] == "grant_expired" and result["late"]
    assert result["cost"]["requests"] == 0


def test_unknown_outcome_keeps_exclusive_grant_until_deadline_even_with_quota(tmp_path):
    fleet = Fleet(tmp_path, requests=10, size=5*MIB)
    fleet.enqueue(online=True)
    fleet.enqueue(online=True, name="other")

    @contextmanager
    def timed_out(*args):
        raise TimeoutError
        yield

    result = fleet.restart(opener=timed_out).tick()
    assert result["cost"]["unknown"] and result["state"] == "retry"
    fleet.now += 31
    assert not fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    fleet.now += 30
    assert len(fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]) == 1
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (4, 2*MIB)


@pytest.mark.parametrize("condition", ["ready", "budget", "capacity", "node", "paused", "not_due", "no_queue"])
def test_recent_owner_rechecks_known_provider_opening_without_polling_idle_nodes(tmp_path, condition):
    from creeperman.d140 import cli

    fleet = Fleet(tmp_path, requests=2 if condition == "budget" else 6)
    fleet.enqueue(name="first", online=True)
    headers = {"X-Rate-Limit-Interval": "6s", "X-Rate-Limit-Limit": "2"}
    process = fleet.restart(opener=responses((404, {}, b""), (200, headers, cdx())))
    assert process.tick()["state"] == "complete"
    if condition != "no_queue":
        fleet.enqueue(cdx("next.com"), name="second", online=True,
                      output=2*MIB if condition == "capacity" else MIB,
                      node_id="peer" if condition == "node" else None,
                      not_before=fleet.now + 100 if condition == "not_due" else 0)
    waiting = process.tick(paused=condition == "paused")
    assert waiting["state"] == "waiting"
    peer = fleet.central.claim_batch("peer", fleet.claim("peer"))
    assert not peer["tasks"] and peer["retry_after_s"] == fleet.central.idle_seconds
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert tuple(db.execute("SELECT requests,bytes,next_epoch FROM providers").fetchone()) == (
            2, len(cdx()), fleet.now + 3)
    if condition != "ready":
        assert cli._delay("work", waiting) >= 30
        return
    assert waiting["reason"] == "provider_cooldown" and waiting["retry_after_s"] == 3
    assert 3 <= cli._delay("work", waiting) <= 4
    fleet.now += 2.75
    early = fleet.central.claim_batch("w", fleet.claim())
    assert not early["tasks"] and early["retry_after_s"] == .25
    # This is only a timing hint. A competing worker may still win the next lease.
    fleet.now += .25
    lease, = fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"]
    assert lease["grant"]["interval_s"] == 3 and lease["source_id"] == "fixture:second"
    assert not fleet.central.claim_batch("w", fleet.claim())["tasks"]


def test_provider_cooldown_does_not_block_ready_work_from_another_provider(tmp_path):
    fleet = Fleet(tmp_path)
    kind = fleet.central.kind
    policy = dict(interval_s=0, window_seconds=3600, requests=64, bytes=64*MIB)
    fleet.central = Frontier(tmp_path / "two-providers", workers=fleet.central.workers,
                             consumer_id="pc", data_kind=kind, limits=fleet.limits, clock=fleet.clock,
                             lease_seconds=60, providers={
                                 "provider": dict(policy, hosts=["archive.example.org"]),
                                 "other": dict(policy, hosts=["other.example.org"])})

    def enqueue(name, provider, host):
        source = dict(fleet.source(name=name), source_url=f"https://{host}/indexes/{name}.cdxj")
        source.pop("source_semantics")
        source = target_task(source)
        return fleet.central.enqueue(source, provider=provider, contract="fixture", transport="https",
                                     requests_max=2, bytes_max=MIB, output_max_bytes=MIB)["task_id"]

    cooled_tasks = {enqueue(f"cool-{index}", "provider", "archive.example.org") for index in range(8)}
    process = fleet.restart(opener=responses((429, {"Retry-After": "60"}, b""),
                                             (404, {}, b""), (200, {}, cdx())))
    cooled = process.tick()
    assert cooled["state"] == "retry" and cooled["task_id"] in cooled_tasks
    ready = enqueue("ready", "other", "other.example.org")
    completed = process.tick()
    assert completed["state"] == "complete" and completed["task_id"] == ready
    with database(fleet.central.path) as db:
        states = dict(db.execute("SELECT provider,next_epoch FROM providers"))
        assert states["provider"] == fleet.now + 60
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2
        assert not db.execute("SELECT 1 FROM tasks WHERE provider='provider' AND state='LEASED'").fetchone()
