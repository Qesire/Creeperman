"""Direct deposits stay publishable while the prior report waits for SQLite."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
import errno
import io
import threading
import time

import pytest

from creeperman.d140 import channels, direct
from creeperman.d140.common import database
from d140_support import cdx
from test_d140_channels import fixture


def cohort(root, n=3, *, missing=False):
    f, intake, inbox, node = fixture(root)
    node.client = lambda cfg: f.central
    for i in range(n):
        f.enqueue(cdx(f"unit{i}.org"), str(i))
    pending = []
    with ExitStack() as stack:
        jobs = channels.open_jobs(node, stack, n)
        for worker in jobs.values():
            if missing:
                worker.inputs = root / "absent"
            worker._send = lambda body: body
            body = worker.tick()
            header, length = direct.envelope(body, f.limits)
            data = b"".join(direct.stream(worker.box, body, header))
            assert len(data) == length
            pending.append((body, data))
    return f, intake, inbox, pending


def deposit(intake, item):
    body, data = item
    return intake.receive(body["node_id"], io.BytesIO(data), len(data))


def test_publication_can_overlap_registration_but_new_claim_observes_both(tmp_path, monkeypatch):
    f, intake, inbox, items = cohort(tmp_path, 2)
    prior = deposit(intake, items[0])
    started = [threading.Event(), threading.Event()]
    resume = [threading.Event(), threading.Event()]
    register = f.central.report_batch
    seen = []
    def delayed(actor, body, **options):
        i = int(body["attempt_id"] == items[1][0]["attempt_id"])
        seen.append(i)
        started[i].set()
        assert resume[i].wait(10)
        return register(actor, body, **options)
    monkeypatch.setattr(f.central, "report_batch", delayed)
    with ThreadPoolExecutor(5) as pool:
        first = pool.submit(intake.before_claim, "w")
        try:
            assert started[0].wait(5)
            assert pool.submit(deposit, intake, items[0]).result(4) == prior
            assert pool.submit(deposit, intake, items[1]).result(4)["accepted"]
            more = [pool.submit(intake.before_claim, "w") for _ in range(3)]
            assert not any(f.done() for f in more)
            resume[0].set()
            assert first.result(5) == 1 and started[1].wait(5)
            assert not any(f.done() for f in more)
            resume[1].set()
            assert sorted(f.result(5) for f in more) == [0, 0, 1]
        finally:
            for release in resume:
                release.set()
    assert seen == [0, 1]
    assert intake.before_claim("w") == 0
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 2


def test_paid_empty_report_is_recovered_before_a_claim(tmp_path):
    f, intake, _, items = cohort(tmp_path, 1, missing=True)
    assert deposit(intake, items[0])["accepted"] == []
    restarted = direct.Intake(f.central, intake.root, nodes=["w"], reserve=0)
    assert restarted.before_claim("w") == 1
    assert not restarted.before_claim("w")
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM direct_reports").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts WHERE reported IS NULL").fetchone()[0] == 0


def test_failed_report_stays_pending_and_blocks_the_claim_until_replay(tmp_path, monkeypatch):
    f, intake, inbox, items = cohort(tmp_path)
    for item in items:
        deposit(intake, item)
    register = f.central.report_batch
    broken = items[1][0]["attempt_id"]
    def fail(actor, body, **options):
        if body["attempt_id"] == broken:
            raise OSError("retry registration")
        return register(actor, body, **options)
    with monkeypatch.context() as ctx:
        ctx.setattr(f.central, "report_batch", fail)
        for _ in range(2):
            with pytest.raises(OSError, match="retry registration"):
                intake.before_claim("w")
        assert len(list(intake.queue.iterdir())) == 2
        assert len(list(intake.ready.rglob("report.json"))) == 1
    assert intake.before_claim("w") == 1
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 3


@pytest.mark.parametrize("width", [1, 4])
def test_bad_first_registration_page_does_not_strand_later_reports(tmp_path, monkeypatch, width):
    f, intake, inbox, items = cohort(tmp_path, width + 2)
    f.central.limits = replace(f.central.limits, connections=width)
    for item in items:
        deposit(intake, item)
    folders = sorted(intake._pending["w"].iterdir())
    damaged = {}
    for folder in folders[:-1]:
        header = folder / "report.json"
        damaged[header] = header.read_bytes()
        # Distinguish the first failure from a later page's decode error.
        header.write_bytes(b"{}" if folder == folders[0] else b"bad")
    flushed, sync = [], direct.sync_dir
    def record(path):
        flushed.append(path)
        sync(path)
    with monkeypatch.context() as patch:
        patch.setattr(direct, "sync_dir", record)
        with pytest.raises(KeyError, match="node_id"):
            intake.account("w")
    assert flushed == [intake.queue, intake._pending["w"]]
    assert [p.name for p in intake.queue.iterdir()] == [folders[-1].name]
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 1
    # The successful tail is usable, but even after restart no new claim
    # can bypass the unresolved cost and provider state of this node.
    for receiver in (intake, direct.Intake(f.central, intake.root, nodes=["w"], reserve=0)):
        with pytest.raises(KeyError, match="node_id"):
            receiver.before_claim("w")
    for header, body in damaged.items():
        header.write_bytes(body)
    assert receiver.before_claim("w") == len(damaged)
    assert receiver.before_claim("w") == 0
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == len(damaged)
    assert len(inbox.ready(10)) == len(items)
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM direct_reports").fetchone()[0] == len(items)


def test_failed_move_only_replays_the_committed_report_left_in_ready(tmp_path, monkeypatch):
    f, intake, inbox, items = cohort(tmp_path, 3)
    for item in items:
        deposit(intake, item)
    first = min(intake._pending["w"].iterdir())
    rename = type(first).rename
    def blocked(path, destination):
        if path == first:
            raise PermissionError("still open")
        return rename(path, destination)
    with monkeypatch.context() as patch:
        patch.setattr(type(first), "rename", blocked)
        with pytest.raises(PermissionError, match="still open"):
            intake.before_claim("w")
    assert list(intake._pending["w"].iterdir()) == [first]
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 2
    restarted = direct.Intake(f.central, intake.root, nodes=["w"], reserve=0)
    assert restarted.before_claim("w") == 1
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 1
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM operations WHERE method='report_batch'").fetchone()[0] == 3


def test_failed_directory_sync_does_not_advance_the_claim_barrier(tmp_path, monkeypatch):
    f, intake, inbox, items = cohort(tmp_path, 1)
    deposit(intake, items[0])
    flush = direct.sync_dir
    seen = []
    def fail(path):
        if path == intake.queue:
            seen.append(path)
            if len(seen) == 1:
                raise OSError("pending rename")
        return flush(path)
    monkeypatch.setattr(direct, "sync_dir", fail)
    with pytest.raises(OSError, match="pending rename"):
        intake.before_claim("w")
    assert not intake.before_claim("w")
    assert len(seen) == 2
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 1


def test_burst_uses_the_existing_single_writer_and_one_commit(tmp_path):
    f, intake, inbox, items = cohort(tmp_path, 4)
    for item in items:
        deposit(intake, item)
    q = f.central._writers
    release = threading.Event()
    with q.serving():
        q.service[0].submit(release.wait, 12)
        with intake.running():
            try:
                deadline = time.monotonic() + 6
                while q.report()["pending"] < 4 and time.monotonic() < deadline:
                    time.sleep(.002)
                assert q.report()["pending"] == 4
                assert not list(intake.queue.iterdir())
            finally:
                release.set()
            intake.before_claim("w")
            assert q.report()["all"]["largest"] >= 4
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 4
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM direct_reports").fetchone()[0] == 4


def test_registration_survives_no_space_for_the_error_status(tmp_path, monkeypatch, caplog):
    f, intake, inbox, items = cohort(tmp_path, 1)
    deposit(intake, items[0])
    folder, = intake._pending["w"].iterdir()
    recovered, failed = threading.Event(), threading.Event()
    rename, save, sync = type(folder).rename, direct.save, direct.sync_dir

    def no_move(path, dest):
        if path == folder and not failed.is_set():
            raise OSError(errno.ENOSPC, "private file")
        return rename(path, dest)

    def no_status(path, *args, **kwargs):
        if path.name.startswith("error-"):
            failed.set()
            intake._wake.set()
            raise OSError(errno.ENOSPC, "private diagnostic")
        return save(path, *args, **kwargs)

    def observe(path):
        sync(path)
        if path == intake.queue:
            recovered.set()

    monkeypatch.setattr(type(folder), "rename", no_move)
    monkeypatch.setattr(direct, "save", no_status)
    monkeypatch.setattr(direct, "sync_dir", observe)
    with intake.running():
        assert recovered.wait(5)
    assert failed.is_set() and "cannot save status" in caplog.text and "private" not in caplog.text
    assert direct.absorb(f.central, intake.root, inbox)["acked"] == 1
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM operations WHERE method='report_batch'").fetchone()[0] == 1
