import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
import time

from creeperman import replica_stream as stream
from test_replica_inbox import TOKEN, serve
from test_replica_transfer import cdx, rows, site


def run_worker(folder, disk, addr, **kwargs):
    return stream.worker(folder, *disk[:3], "edition", "fixture", f"http://{addr[0]}:{addr[1]}", TOKEN,
                         index_dir=disk[3], poll=0.02, **kwargs)


def test_first_review_while_next_shard_is_still_packing_and_resume(tmp_path, site, monkeypatch):
    disk, config, update = site
    folder = tmp_path / "cdxj"
    folder.mkdir()
    (folder / "ignored.cdxj.partial").write_bytes(b"in progress")
    for i in range(3):
        (folder / f"{i}.cdxj").write_bytes(cdx(1999, f"early{i}.example"))
    update([(1999, "early1.example")])
    first_review = Event()
    stop = Event()
    counted = []
    original = stream.transfer._encode_shard
    def defer_second(path, *args):
        counted.append(path.name)
        if len(counted) == 2:
            assert first_review.wait(12), "first review waited for the rest of the directory"
        return original(path, *args)
    monkeypatch.setattr(stream.transfer, "_encode_shard", defer_second)
    with serve(tmp_path) as (addr, inbox), ThreadPoolExecutor(1) as pool:
        watch = pool.submit(stream.hub, inbox, config, stop=stop, poll=0.02, progress=lambda _: first_review.set())
        try:
            first = run_worker(folder, disk, addr, once=True)
            assert first["confirmed"] == first["packed"] == 3 and first["pending"] == first["pack_deferred"] == 0
            assert first_review.is_set()
            assert first["body_bytes"] > 0
            assert not list((folder.parent / "replica-stream").rglob("*.cdxr.gz"))
        finally:
            stop.set()
            watch.result(timeout=12)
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
    with serve(tmp_path) as (addr, inbox), ThreadPoolExecutor(1) as pool:
        worker = pool.submit(run_worker, folder, disk, addr, stop=stop)
        staging = folder / "later.partial"
        try:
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
