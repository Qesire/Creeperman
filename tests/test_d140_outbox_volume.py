"""One physical volume, individual Outbox limits and node-wide file telemetry."""
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from d140_support import Fleet, cdx, responses
from test_d140_channels import fixture
from test_d140_direct import server
from test_d140_publication import enabled
from creeperman.d140 import channels, outbox
from creeperman.d140.common import MIB, database


@pytest.mark.parametrize("online,replay", [(True, False), (True, True), (False, True)])
def test_start_rechecks_volume_after_rpc_and_before_reading_input(tmp_path, monkeypatch, online, replay):
    f = Fleet(tmp_path)
    raw = cdx()
    f.enqueue(raw, online=online)
    f.box.reserve = MIB
    worker = f.restart(opener=responses((404, {}, b""), (200, {}, raw)))
    claim = f.central.claim_batch
    needed = f.box.reserve + MIB + (len(raw) if online else 0)
    disk = SimpleNamespace(free=needed)
    monkeypatch.setattr(outbox.shutil, "disk_usage", lambda _: disk)

    def shrink(*args):
        response = claim(*args)
        disk.free -= 1
        if replay:
            raise ConnectionError("claim response lost")
        return response

    with monkeypatch.context() as patch:
        patch.setattr(f.central, "claim_batch", shrink)
        if replay:
            with pytest.raises(ConnectionError):
                worker.tick()
        else:
            report = worker.tick()
    if replay:
        report = worker.tick()
    assert (report["state"], report["reason"]) == ("retry", "space_pressure")
    assert report["cost"]["requests"] == report["cost"]["bytes"] == 0
    assert not report["cost"].get("input_verified_bytes")
    assert not f.pending()
    disk.free = needed
    f.now += 31
    assert worker.tick()["state"] == "complete"


def test_sibling_claim_reports_deposits_until_unlink_even_after_downsize(tmp_path, monkeypatch):
    f, intake, _, node = fixture(tmp_path)
    f.enqueue()
    f.enqueue(name="next")
    unlink = Path.unlink
    locked = set()

    def hold(path, *args, **kwargs):
        if path.parent in locked and path.suffix == ".zst":
            raise PermissionError("file in use")
        return unlink(path, *args, **kwargs)

    def observe(worker):
        assert worker.tick(paused=True)["state"] == "waiting"
        with database(f.central.path) as db:
            return tuple(db.execute("SELECT used,outbox FROM worker_status WHERE node='w'").fetchone())

    monkeypatch.setattr(Path, "unlink", hold)
    with server(f, intake) as client:
        node.client = lambda cfg: client
        with ExitStack() as stack:
            jobs = channels.open_jobs(node, stack, 2)
            # An additional slot may be created well after the primary.
            jobs[2] = channels._open_slot(node, stack, jobs[0], 2)
            for i in (1, 2):
                locked.add(jobs[i].box.directory)
                assert jobs[i].tick()["state"] == "complete"
            intake.account("w")
            used = [jobs[i].box.capacity()["used"] for i in (1, 2)]
            assert min(used) > 0
            hard = jobs[0].box.hard
            assert observe(jobs[0]) == (sum(used), hard)
            assert observe(jobs[1]) == (sum(used), hard-used[0])
        with ExitStack() as stack:
            jobs = channels.open_jobs(node, stack, 1)
            assert observe(jobs[0]) == (sum(used), hard)
            for i in (1, 2):
                locked.remove(jobs[i].box.directory)
                jobs[i].tick(paused=True)
                assert observe(jobs[0]) == (sum(used[i:]), hard)


def test_failed_file_transition_does_not_release_telemetry(tmp_path):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    usage = outbox.SlotUsage()
    f.box.attach_slot(0, usage)
    f.enqueue()
    f.worker.tick()
    stored = f.box.capacity()["used"]
    assert usage.total == stored > 0
    with pytest.raises(RuntimeError):
        with f.box._inventory() as db:
            db.execute("UPDATE files SET state='CLEANED'")
            raise RuntimeError("interrupted")
    assert usage.total == f.box.capacity()["used"] == stored
    (f.box.directory / ("f" * 64 + ".ndjson.zst")).write_bytes(b"orphan")
    f.box.recover()
    assert usage.total == stored + len(b"orphan")


def test_reopening_an_initialized_slot_skips_its_file_history():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(outbox.DDL)

        def reopen():
            steps = []
            db.set_progress_handler(lambda: steps.append(1), 1)
            try:
                db.executescript(outbox.DDL)
            finally:
                db.set_progress_handler(None, 0)
            return len(steps)

        small = reopen()
        db.executemany("INSERT INTO files(batch_id,bytes,state) VALUES(?,1,'REPORTED')",
                       ((str(i),) for i in range(2048)))
        assert reopen() < 2 * small
        assert db.execute("SELECT bytes FROM capacity_totals").fetchone()[0] == 2048
        # A journal from before the incremental counter must still bootstrap.
        db.execute("DELETE FROM capacity_totals")
        db.executescript(outbox.DDL)
        assert db.execute("SELECT bytes FROM capacity_totals").fetchone()[0] == 2048


def test_slot_roots_ignore_aliased_and_linked_journals(tmp_path):
    root = tmp_path / "concurrent"
    for name in ("0", "01", "1", "3", "٤"):
        (root / name).mkdir(parents=True)
        (root / name / "outbox.sqlite").touch()
    expected = {0: tmp_path, 1: root / "1", 3: root / "3"}
    assert outbox.slot_roots(tmp_path) == expected
    (root / "5").mkdir()
    try:
        (root / "5" / "outbox.sqlite").symlink_to(root / "1" / "outbox.sqlite")
        (root / "6").symlink_to(root / "3", target_is_directory=True)
    except OSError:
        pytest.skip("symbolic links unavailable")
    assert outbox.slot_roots(tmp_path) == expected


def test_two_grants_cannot_both_start_after_shared_volume_shrinks(tmp_path, monkeypatch):
    f, _, _, node = fixture(tmp_path)
    f.enqueue(name="a")
    f.enqueue(name="b")
    node.client = lambda cfg: f.central
    disk = SimpleNamespace(free=3*MIB)
    monkeypatch.setattr(outbox.shutil, "disk_usage", lambda _: disk)
    claimed = threading.Barrier(2, action=lambda: setattr(disk, "free", 3*MIB//2))
    decided = threading.Event()
    starts = []
    claim, report = f.central.claim_batch, f.central.report_batch

    def delayed(*args):
        reply = claim(*args)
        assert len(reply["tasks"]) == 1
        claimed.wait(timeout=10)
        return reply

    def started(headroom):
        starts.append(headroom)
        # Hold the first worker before it writes anything until the other
        # slot has either started too (the bug) or declined its grant.
        if len(starts) == 2:
            decided.set()
        assert decided.wait(10)

    def completed(node, body):
        if body["reason"] == "space_pressure":
            decided.set()
        return report(node, body)

    monkeypatch.setattr(f.central, "claim_batch", delayed)
    monkeypatch.setattr(f.central, "report_batch", completed)
    with ExitStack() as stack, ThreadPoolExecutor(2) as threads:
        jobs = channels.open_jobs(node, stack, 2)
        for worker in jobs.values():
            worker.on_claim = started
            worker.push = False
        results = list(threads.map(lambda job: job.tick(), jobs.values()))
        assert sorted(r["reason"] for r in results) == ["space_pressure", "verified_eof"]
        assert len(starts) == 1
        usage = jobs[0].box.slot_usage
        assert not usage.running and usage.pending == 0


def test_local_hold_credits_only_written_scratch_and_compressed_output(tmp_path, monkeypatch):
    f, _, _, node = fixture(tmp_path)
    raw = cdx()
    f.enqueue(raw, online=True)
    node.client = lambda cfg: f.central
    disk = SimpleNamespace(free=2*MIB + len(raw))
    monkeypatch.setattr(outbox.shutil, "disk_usage", lambda _: disk)
    with ExitStack() as stack:
        jobs = channels.open_jobs(node, stack, 2)
        worker, other = jobs[0], jobs[1].box
        worker.push = False
        worker.opener = responses((404, {}, b""), (200, {}, raw))
        stage = worker.box.stage

        def committed(path, manifest):
            stage(path, manifest)
            disk.free -= len(raw) + manifest["compressed_bytes"]
            sibling = dict(attempt_id="next", output_max_bytes=MIB)
            disk.free -= 1
            assert not other.start_run(sibling, 0)
            disk.free += 1
            assert other.start_run(sibling, 0)
            other.finish_run()

        monkeypatch.setattr(worker.box, "stage", committed)
        assert worker.tick()["state"] == "complete"
        assert other.slot_usage.pending == 0


def test_crash_releases_local_hold_before_journal_recovery(tmp_path):
    f = enabled(Fleet(tmp_path), claimants=["w"])
    usage = outbox.SlotUsage()
    f.box.attach_slot(0, usage)
    f.enqueue()

    def stop(_):
        assert usage.pending == MIB
        raise KeyboardInterrupt

    f.worker.on_claim = stop
    with pytest.raises(KeyboardInterrupt):
        f.worker.tick()
    assert not usage.running and usage.pending == 0
    assert f.box.journal()[0] == "RUN"
    assert f.worker.tick()["reason"] == "interrupted"
    assert usage.pending == 0
