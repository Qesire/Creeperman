"""Queue migration, direct custody and interrupted group publication."""
from contextlib import closing, contextmanager
import io
import os
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import direct, local, edition_awards, custodian_awards, inbox as intake_module
from creeperman.d140.common import MIB, database, decode, wire
from creeperman.d140.inbox import Inbox
from d140_support import KIND, cdx
from test_d140_direct import prepare, staged
from test_d140_local import start, receive


def _box(root):
    return Inbox(root, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)


def _entry(n, fmt="periodical", count=1):
    key = f"{n:064x}"
    return dict(task=dict(format=fmt, source_url=f"https://fixture.invalid/{n}"),
                manifest=dict(batch_id=key, record_count=count,
                              binding=dict(input=dict(sha256=key))))


def _put(db, n, fmt, count=1):
    item = _entry(n, fmt, count)
    db.execute("""INSERT INTO incoming(batch_id,state,entry,received,retry_at)
                  VALUES(?,'ACKED',?,?,?)""", (item["manifest"]["batch_id"], wire(item), n, n % 3))


def _ids(entries):
    return [int(e["manifest"]["batch_id"], 16) for e in entries]


def _finish(box, entries, version):
    box.finish_round([dict(batch_id=e["manifest"]["batch_id"], review_version=version) for e in entries])


def _group_fixture(monkeypatch):
    if os.name == "nt":
        # The Windows sandbox cannot create hard links. Exercise the more
        # conservative independent-copy recovery path here. POSIX runs use
        # real links and the production directory barriers.
        def copy(src, dst):
            with open(src, "rb") as stream, open(dst, "xb") as target:
                target.write(stream.read())
        monkeypatch.setattr(os, "link", copy)


def _same(left, right):
    return left.read_bytes() == right.read_bytes() if os.name == "nt" else left.samefile(right)


def test_existing_queue_migrates_and_a_one_packet_writer_never_starves_fifo(tmp_path):
    box = _box(tmp_path)
    assert not box.has_ready()
    with database(box.path, write=True) as db:
        # Older installations have the payload/attempt indexes but no
        # direct-candidate indexes or durable fair turn.
        for name in ("inbox_received", "inbox_acked", "inbox_capture", "inbox_edition"):
            db.execute("DROP INDEX " + name)
        db.execute("DROP TABLE review_turn")
        for n in range(1, 16):
            _put(db, n, "periodical" if n < 8 else "cdxj", 0 if n == 8 else 1)
    migrated = _box(tmp_path)
    assert migrated.has_ready() and _ids(migrated.ready(3)) == [1, 2, 3]
    assert _ids(migrated.selection(3)) == [1, 2, 3]
    assert _ids(migrated.selection(4, rules=[])) == [9, 1, 10, 2]
    first = migrated.selection(1, rules=[dict(input_sha256=f"{7:064x}")])
    assert _ids(first) == [7]
    version = "f"*64
    migrated.begin_round(first, version)
    # A changed policy hint, a new limit and a restart cannot reorder
    # the original round or flip the fairness turn before publication.
    resumed = _box(tmp_path)
    assert resumed.selection(4, rules=[]) == first
    _finish(resumed, first, version)
    second = resumed.selection(1, rules=[])
    assert _ids(second) == [1]
    resumed.begin_round(second, version)
    _finish(resumed, second, version)
    assert _ids(resumed.selection(2, rules=[dict(edition_binding={"source_url": "https://fixture.invalid/6"})])) == [6, 2]
    with database(resumed.path) as db:
        for state in ("ACKED", "RECEIVED"):
            plan = list(db.execute(f"""EXPLAIN QUERY PLAN SELECT entry FROM incoming INDEXED BY inbox_{state.lower()}
                WHERE state='{state}' ORDER BY received,batch_id LIMIT 1"""))
            assert not any("TEMP B-TREE" in row[3] for row in plan)


def test_interrupted_receipt_directory_sync_preserves_registered_names_and_ids(tmp_path, monkeypatch):
    f, intake, box = prepare(tmp_path)
    body, raw = staged(f)
    intake.receive("w", io.BytesIO(raw), len(raw))
    intake.account("w")
    _group_fixture(monkeypatch)
    monkeypatch.setattr(direct, "_GROUP_LINKS", True)
    sync_dir = direct.sync_dir
    seen = []
    def sync(path):
        seen.append(path)
        if path == box.received:
            raise OSError("receipt directory not durable")
        sync_dir(path)
    monkeypatch.setattr(direct, "sync_dir", sync)
    result = direct.absorb(f.central, intake.root, box)
    assert result["errors"] and not result["acked"] and not box.has_ready()
    assert seen[:2] == [box.incoming, box.received]
    ids = [m["batch_id"] for m in body["batches"]]
    registered = next(intake.queue.iterdir())
    assert all(_same(registered / box.file(k).name, box.file(k)) for k in ids)
    receipts = [decode(box.receipt_path(k).read_bytes())["receipt"]["receipt_id"] for k in ids]
    with database(box.path) as db:
        assert {row[0] for row in db.execute("SELECT state FROM incoming")} == {"FETCHING"}
    monkeypatch.setattr(direct, "sync_dir", sync_dir)
    result = direct.absorb(f.central, intake.root, box)
    assert result == dict(deposits=1, frames=2, acked=2, errors=[])
    assert [decode(box.receipt_path(k).read_bytes())["receipt"]["receipt_id"] for k in ids] == receipts
    assert not list(intake.queue.iterdir())
    assert direct.absorb(f.central, intake.root, box)["acked"] == 0


def test_grouped_archive_crash_reuses_prepared_reviews_and_preserves_receipts(tmp_path, monkeypatch):
    fleet, cfg, box = start(tmp_path, cold=False, records=1)
    receive(fleet, box, cdx("first.org")+cdx("second.org"))
    batch = box.ready(8)
    assert len(batch) == 2
    _group_fixture(monkeypatch)
    monkeypatch.setattr(local, "_GROUP_LINKS", True)
    sync_dir, review = local.sync_dir, local.review_to_file
    reviews = []
    def stop(path):
        if path == box.root / "evidence":
            raise OSError("interrupted directory flush")
        sync_dir(path)
    def counted(*args, **kw):
        reviews.append(args[0])
        return review(*args, **kw)
    monkeypatch.setattr(local, "review_to_file", counted)
    monkeypatch.setattr(local, "sync_dir", stop)
    with pytest.raises(OSError, match="directory flush"):
        local.consume(box, cfg, processes=1)
    assert len(reviews) == 2 and box.selection(1) == batch
    for e in batch:
        path = box.file(e["manifest"]["batch_id"])
        assert _same(path, box.root/"evidence"/path.name)
    monkeypatch.setattr(local, "sync_dir", sync_dir)
    rows = local.consume(box, cfg, processes=1, limit=1)["batches"]
    assert sum(r["new_count"] for r in rows) == 2 and len(reviews) == 2
    assert not box.has_ready() and not list(box.incoming.iterdir())


def test_single_lane_keeps_validated_context_and_closes_on_error(monkeypatch):
    closed = []
    monkeypatch.setattr(local, "close_contexts", lambda: closed.append(True))
    monkeypatch.setattr(local, "_prepare", lambda x: 1/x)
    with closing(local.ReviewPool()) as pool:
        assert pool.prepare([(1,)], 1) == [1]
        assert pool.prepare([(2,)], 1) == [.5]
        assert not closed and pool.width == 1
        with pytest.raises(ZeroDivisionError):
            pool.prepare([(0,)], 1)
        assert closed == [True] and pool.width == 0
        pool.prepare([(1,)], 1)
    assert closed == [True, True]


def test_only_missing_files_trigger_backlog_scan_and_include_earlier_reservations(tmp_path, monkeypatch):
    box = _box(tmp_path)
    box.backlog = 10
    entries = []
    for n in range(3):
        e = _entry(n)
        e["manifest"].update(node_id="w", compressed_bytes=6)
        entries.append(e)
        if n < 2:
            box.file(e["manifest"]["batch_id"]).write_bytes(b"abcdef")
    sql = []
    @contextmanager
    def traced(*args, **kw):
        with database(*args, **kw) as db:
            db.set_trace_callback(sql.append)
            yield db
    monkeypatch.setattr(intake_module, "database", traced)
    monkeypatch.setattr(box, "_validate", lambda entry: None)
    assert box._select(entries[:1])["w"] == entries[:1]
    assert not any("sum(bytes)" in s for s in sql)
    assert box._select(entries[1:])["w"] == entries[1:2]
    assert sum("sum(bytes)" in s for s in sql) == 1
    with database(box.path) as db:
        assert db.execute("SELECT sum(bytes) FROM incoming").fetchone()[0] == 12


def test_grouped_directory_credits_keep_individual_ids_and_roll_back_a_conflict(tmp_path):
    with closing(sqlite3.connect(":memory:")) as db:
        c = SimpleNamespace(f=SimpleNamespace(db=db))
        pending = [({"trial": "T1", "source_id": str(n)}, [],
                    dict(settlement=str(n), approved=2, qualified=1, baseline=0),
                    tmp_path/f"{n:064x}") for n in range(24)]
        sql = []
        db.set_trace_callback(sql.append)
        stamps = edition_awards._credits(c, pending)
        assert len(stamps) == 24 and sql.count("COMMIT") == 1
        assert edition_awards._credits(c, pending) == stamps
        first, proof, stats, parent = pending[0]
        conflict = [(first, proof, {**stats, "settlement": "new"}, tmp_path/"other"),
                    (first, proof, {**stats, "qualified": 0}, parent)]
        with pytest.raises(ValueError, match="conflicting directory publication"):
            edition_awards._credits(c, conflict)
        assert db.execute("SELECT count(*) FROM d140_edition_credit").fetchone()[0] == 24


def test_custodian_ignores_settled_markers_without_resolving_each_directory_again(tmp_path, monkeypatch):
    for name in ("pending", "held", "settled"):
        (tmp_path/name).mkdir()
    for i in range(24):
        for name in ("pending", "held" if i % 2 else "settled"):
            (tmp_path/name/f"{i:064x}.json").write_text("{}")
    visits = []
    def private(box, folder):
        visits.append(folder)
        return tmp_path / folder
    monkeypatch.setattr(custodian_awards, "_private", private)
    monkeypatch.setattr(custodian_awards, "_active", lambda box: {"T1"})
    assert custodian_awards.next_request(None) is None
    assert visits == ["pending", "held", "settled"]
