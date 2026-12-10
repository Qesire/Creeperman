import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
import time

import pytest

from creeperman import replica_stream as stream
from test_replica_inbox import TOKEN, serve
from test_replica_transfer import cdx, rows, site


def run_worker(folder, disk, addr, **kwargs):
    return stream.worker(folder, *disk[:3], "edition", "fixture", f"http://{addr[0]}:{addr[1]}", TOKEN,
                         index_dir=disk[3], poll=0.02, **kwargs)


def test_long_local_operation_keeps_liveness_without_fabricating_progress(tmp_path):
    path = tmp_path / "heartbeat.json"
    with stream.Heartbeat(path, "replica-worker", tmp_path / "journal") as beat:
        beat.update({"packed": 0, "confirmed": 0}, "packing", force=True)
        initial = json.loads(path.read_bytes())
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            current = json.loads(path.read_bytes())
            if current["updated_utc"] != initial["updated_utc"]:
                break
            time.sleep(0.02)
        assert current["updated_utc"] != initial["updated_utc"]
        assert current["state"] == "packing" and current["work_active"]
        assert current["last_progress_utc"] is None
        beat.update({"packed": 1, "confirmed": 0}, "waiting_for_source", force=True)
        completed = json.loads(path.read_bytes())
        assert completed["last_progress_utc"] is not None and not completed["work_active"]


@pytest.mark.parametrize("stable_directory_timestamp", [False, True])
def test_first_review_while_next_shard_is_still_packing_and_resume(tmp_path, site, monkeypatch,
                                                                stable_directory_timestamp):
    disk, config, update = site
    folder = tmp_path / "cdxj"
    folder.mkdir()
    (folder / "ignored.cdxj.partial").write_bytes(b"in progress")
    for i in range(3):
        (folder / f"{i}.cdxj").write_bytes(cdx(1999, f"early{i}.example"))
    update([(1999, "early1.example")])
    first_review = Event()
    reviewer_ready = Event()
    stop = Event()
    counted = []
    reports = []
    original = stream.transfer._encode_shard
    def defer_second(path, *args):
        counted.append(path.name)
        if len(counted) == 2:
            assert first_review.wait(12), (
                "first review waited for the rest of the directory", reports[-1:],
                [packet.name for packet in inbox.glob("*.cdxr.gz")])
        return original(path, *args)
    monkeypatch.setattr(stream.transfer, "_encode_shard", defer_second)
    heartbeat = tmp_path / "review-heartbeat.json"
    with serve(tmp_path) as (addr, inbox), ThreadPoolExecutor(1) as pool:
        if stable_directory_timestamp:
            # Directory metadata is only a hint: Windows and mounted volumes
            # can publish a new entry without a new timestamp being observed.
            before = inbox.stat()
            original_stat = Path.stat

            def directory_timestamp(path, *args, **kwargs):
                return before if path == inbox else original_stat(path, *args, **kwargs)

            monkeypatch.setattr(Path, "stat", directory_timestamp)

        def progress(report):
            reports.append(report)
            if report["state"] == "queue_empty":
                reviewer_ready.set()
            if report["accepted"] + report["reused"]:
                first_review.set()

        watch = pool.submit(stream.hub, inbox, config, stop=stop, poll=0.02, heartbeat=heartbeat,
                            progress=progress)
        try:
            assert reviewer_ready.wait(12), "reviewer did not finish its initial empty scan"
            first = run_worker(folder, disk, addr, once=True)
            assert first["confirmed"] == first["packed"] == 3 and first["pending"] == first["pack_deferred"] == 0
            assert first_review.is_set()
            assert first["body_bytes"] > 0
            assert not list((folder.parent / "replica-stream").rglob("*.cdxr.gz"))
        finally:
            stop.set()
            watch.result(timeout=12)
        recorded = json.loads(heartbeat.read_bytes())
        assert recorded["state"] == "stopped" and recorded["last_progress_utc"] is not None
        assert not recorded["work_active"]
        # Complete any last packet admitted by HTTP just before the reviewer stopped.
        stream.hub(inbox, config, once=True)
        restart = run_worker(folder, disk, addr, once=True)
        assert restart["packed"] == restart["confirmed"] == restart["body_bytes"] == 0
        assert len(counted) == 3
        assert stream.hub(inbox, config, once=True)["accepted"] == 0
        # Re-evaluate a retained packet on a ledger retraction with the Worker offline.
        for path in inbox.glob("*.cdxr.gz"):
            path.unlink()
        update([])
        revised = stream.hub(inbox, config, once=True)
        assert revised["accepted"] == revised["pending_rows"] == 3
        current = json.loads(Path(config["reviewed_pointer"]).read_bytes())["sha256"]
        records = [r for file in (Path(config["state"]) / "replica-review").glob(f"*/{current}/pending.jsonl")
                   for r in rows(file)]
        assert {r["hostname"] for r in records} == {f"early{i}.example" for i in range(3)}


def test_offline_window_bounds_outbox_and_recovery_serves_remaining_inputs(tmp_path, site, monkeypatch):
    disk, config, _ = site
    folder = tmp_path / "cdxj"
    folder.mkdir()
    for i in range(6):
        (folder / f"{i}.cdxj").write_bytes(cdx(2001, f"member{i}.example"))
    send = stream.replica_inbox._deliver_one
    def offline(*args):
        raise RuntimeError("worker offline")
    monkeypatch.setattr(stream.replica_inbox, "_deliver_one", offline)
    # Keep a clear separation between consecutive attempts.
    monkeypatch.setattr(stream, "_retry", lambda _: time.time() + 20)
    with serve(tmp_path) as (addr, inbox):
        first = run_worker(folder, disk, addr, once=True, window=2)
        assert first["packed"] == first["pending"] == first["send_errors"] == 2
        assert not first["scan_complete"]
        waiting = list((folder.parent / "replica-stream").rglob("*.cdxr.gz"))
        assert len(waiting) == 2
        waiting[0].unlink()  # the original is still on this disk
        monkeypatch.setattr(stream.replica_inbox, "_deliver_one", send)
        # Move just this journal's next-attempt timestamps into the past.
        state, = (folder.parent / "replica-stream").glob("*/stream.sqlite")
        with stream.sqlite3.connect(state) as db:
            db.execute("UPDATE packets SET retry=0")
        result = run_worker(folder, disk, addr, once=True, window=2)
        assert result["packed"] == 4 and result["confirmed"] == 6 and result["pending"] == 0
        admitted = stream.hub(inbox, config, once=True)
        assert admitted["accepted"] == admitted["pending_rows"] == 6


def test_long_running_empty_directory_accepts_later_publication(tmp_path, site):
    disk, _, _ = site
    folder = tmp_path / "incoming"
    folder.mkdir()
    stop = Event()
    heartbeat = tmp_path / "worker-heartbeat.json"
    with serve(tmp_path) as (addr, inbox), ThreadPoolExecutor(1) as pool:
        worker = pool.submit(run_worker, folder, disk, addr, stop=stop, heartbeat=heartbeat)
        staging = folder / "later.partial"
        try:
            until = time.monotonic() + 10
            while time.monotonic() < until:
                if heartbeat.is_file() and json.loads(heartbeat.read_bytes())["state"] == "waiting_for_source":
                    break
                time.sleep(.02)
            empty = json.loads(heartbeat.read_bytes())
            assert empty["state"] == "waiting_for_source" and not empty["work_active"]
            assert empty["last_progress_utc"] is None
            staging.write_bytes(cdx(2000, "later.example"))
            staging.replace(folder / "later.cdxj")
            until = time.monotonic() + 10
            while not next(inbox.glob("*.cdxr.gz"), None) and time.monotonic() < until:
                time.sleep(.02)
            assert len(list(inbox.glob("*.cdxr.gz"))) == 1
        finally:
            stop.set()
            result = worker.result(timeout=12)
        assert result["confirmed"] == 1
        completed = json.loads(heartbeat.read_bytes())
        assert completed["state"] == "stopped" and completed["last_progress_utc"] is not None
        assert completed["confirmed"] == 1 and not completed["work_active"]


def test_notification_backlog_and_external_directory_reconciliation(tmp_path):
    wake = stream.InboxWake()
    for i in range(260):
        wake.published(f"{i:064x}")
    digest, overflow = wake.pop()
    assert digest == "0"*64 and overflow
    assert sum(wake.pop()[0] is not None for _ in range(260)) == 255
    assert not wake.is_set()
    feed = stream.DirectoryFeed(tmp_path, False, notifications=True)
    try:
        assert feed.next() is None
        target = tmp_path / ("a"*64 + ".cdxr.gz")
        target.write_bytes(b"external transfer")
        assert feed.next() is None
        feed.reconcile_at = 0
        assert feed.next().name == target.name
    finally:
        feed.close()


def test_polling_feed_finds_published_entry_with_unchanged_directory_metadata(tmp_path, monkeypatch):
    now = [100.0]
    monkeypatch.setattr(stream.time, "monotonic", lambda: now[0])
    feed = stream.DirectoryFeed(tmp_path, False)
    try:
        assert feed.next() is None
        before = tmp_path.stat()
        target = tmp_path / "published.cdxj"
        target.write_bytes(b"complete source")
        os.utime(tmp_path, ns=(before.st_atime_ns, before.st_mtime_ns))
        assert tmp_path.stat().st_mtime_ns == before.st_mtime_ns
        # Idle polls do not spin through the same directory, but unchanged
        # metadata cannot suppress discovery beyond the polling reconciliation.
        assert feed.next() is None
        now[0] += 1.01
        assert feed.next().name == target.name
        assert feed.next() is None
        assert feed.completed
        assert feed.next() is None
    finally:
        feed.close()


def test_current_review_metrics_deduplicate_packets_restart_and_ledger_updates(tmp_path, site):
    disk, config, update = site
    inputs = tmp_path / "sources"
    inbox = tmp_path / "inbox"
    inputs.mkdir()
    host = "world-trade-center-news-pentagon.com"
    (inputs / "many.cdxj").write_bytes(b"".join(cdx(2001, host, f"/{i}") for i in range(66)))
    (inputs / "another.cdxj").write_bytes(cdx(2001, host, "/separate-source"))
    stream.transfer.pack_directory(inputs, *disk, "fixture-edition", "synthetic_fixture", inbox)
    first = stream.hub(inbox, config, once=True)
    assert first["pending_rows"] == 67 and first["pending_host_years"] == 1
    assert first["duplicate_pending_rows"] == 66
    assert first["qualified_new_host_years"] is None and first["qualified_new_eed"] is None
    assert first["metrics_complete"] and first["state"] == "queue_empty"
    resumed = stream.hub(inbox, config, once=True)
    assert resumed["accepted"] == resumed["reused"] == 0
    assert resumed["pending_rows"] == 67 and resumed["pending_host_years"] == 1
    update([(2001, host)])
    settled = stream.hub(inbox, config, once=True)
    assert settled["pending_rows"] == settled["pending_host_years"] == 0
    update([])
    reopened = stream.hub(inbox, config, once=True)
    assert reopened["pending_rows"] == 67 and reopened["pending_host_years"] == 1
    assert reopened["metrics_complete"]
