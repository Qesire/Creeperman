"""Use the same live capacity for discovery, placement and carrier replenishment."""

import io
import zipfile

import pytest

pytest.importorskip("zstandard")
from d140_support import KIND
from test_d140_carriers import Copy
from test_d140_elastic import PIN, offer, record, site

from creeperman.d140 import carriers, gate, native, registry, supply
from creeperman.d140.common import MIB, database, uid, wire
from creeperman.d140.frontier import Frontier


def test_registered_only_supply_watches_join_pressure_and_drain(tmp_path):
    f = site(tmp_path)
    c = Frontier(
        tmp_path / "fresh",
        workers={},
        consumer_id="pc",
        data_kind=KIND,
        clock=f.clock,
        elastic={"releases": [PIN]},
    )
    feeds = tmp_path / "feeds"
    feeds.mkdir()
    feeder = supply.Supply(c, feeds, low=1, high=3)
    assert not feeder.tick()["filling"]
    registry.change(c, "spot1", 0, record=record())
    c.claim_batch("spot1", offer(f))
    assert feeder.tick()["deficit"] == 3
    c.claim_batch("spot1", offer(f, ram=MIB))
    assert not feeder.tick()["filling"]
    c.claim_batch("spot1", offer(f))
    assert feeder.tick()["assigned"] == {"spot1": 0}
    f.now += 601
    assert not feeder.tick()["assigned"]
    registry.change(c, "spot1", 1, state="draining")
    c.claim_batch("spot1", offer(f))
    assert not feeder.tick()["assigned"]


def authority(tmp_path, *, cap=None):
    workers = {f"w{i}": ["html", "text"] for i in range(4)}
    cfg = {"node": "s", "low": 1, "high": 2, "providers": {"ia": {"requests_max": 4, "bytes_max": MIB}}}
    if cap:
        cfg["max_pending"] = cap
    return Frontier(
        tmp_path,
        workers={**workers, "s": ["discovery"]},
        consumer_id="pc",
        data_kind=KIND,
        clock=lambda: 10000,
        elastic={"releases": [PIN], "memory_bytes": {"member-range-v1": 120 * MIB}},
        providers={
            "ia": {
                "hosts": ["archive.org"],
                "bytes": 100 * MIB,
                "requests": 500,
                "window_seconds": 3600,
                "interval_s": 0,
            }
        },
        discovery=cfg,
    )


def test_more_than_three_workers_and_finite_user_queue(tmp_path):
    for cap in [None, 9]:
        c = authority(tmp_path / str(cap), cap=cap)
        with database(c.path, write=True, schema=carriers.DDL) as db:
            for n in range(4):
                gate.observe(
                    db,
                    "w" + str(n),
                    10000,
                    ["text"],
                    versions=[native.version("text")],
                    capacity=30 * MIB,
                    scratch=1024 * MIB,
                    volume=1024 * MIB,
                    memory=120 * MIB,
                )
            count, slots = carriers.demand(c, db, 10000)
            assert count == 4 and all(value[0] == {"text"} for value in slots.values())
            assert gate.pending_limit(c, 6) == (9 if cap else 96)
            db.execute("UPDATE worker_room SET volume=1 WHERE node='w0'")
            db.execute("UPDATE worker_room SET caps=json_set(caps,'$.memory',1) WHERE node='w1'")
            assert carriers.demand(c, db, 10000)[0] == 2
            db.execute("UPDATE worker_room SET seen=100 WHERE node='w2'")
            assert carriers.demand(c, db, 10000)[0] == 1
            db.execute("UPDATE worker_room SET scratch=1 WHERE node='w3'")
            assert carriers.demand(c, db, 10000)[0] == 0


def test_carrier_tail_reuses_witness_and_never_advances_on_failed_registration(tmp_path, monkeypatch):
    c = authority(tmp_path)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("large.bin", b"x" * MIB)
        for i in range(6):
            z.writestr("readme" + str(i) + ".txt", b"small")
        z.writestr("doc.pdf", b"%PDF-")
    tx = Copy(buf.getvalue())
    task = dict(
        candidate_id="a" * 64,
        origin_family="archive",
        format="archive-zip",
        expected_bytes=len(tx.body),
        source_url="https://archive.org/download/disc/test",
    )
    rows, proof = carriers.scan(task, None, tx, room=2, formats={"text"})
    assert len(rows) == 2 and proof["seen"] == 7
    initial = len(tx.ranges)
    with database(c.path, write=True, schema=carriers.DDL) as db:
        db.execute("INSERT INTO carrier_scan(job,kind,state) VALUES('job','archive-zip','mapped')")
        carriers.keep_pages(db, "job", proof, 10000)
    assert proof["deferred"] == {"text": 4, "pdf": 1}
    slots = {str(i): ({"text"}, MIB) for i in range(3)}

    def saved(formats):
        with database(c.path) as db:
            return carriers.next_page(db, {"n": (formats, MIB)})

    page = saved({"text"})
    monkeypatch.setattr(carriers, "current", lambda *_: (task, '"different"'))
    with pytest.raises(ValueError, match="changed carrier"):
        carriers.resume_page(c, None, None, page, 2, slots, 10000)
    monkeypatch.setattr(carriers, "current", lambda *_: (task, '"tag"'))
    monkeypatch.setattr(supply, "prepare", lambda _, values, *args: values)

    def fail(*_):
        raise RuntimeError("intentional")

    monkeypatch.setattr(c, "register", fail)
    with pytest.raises(RuntimeError):
        carriers.resume_page(c, None, None, page, 2, slots, 10000)
    assert saved({"text"})["cursor"] == 0
    items = list(rows)
    monkeypatch.setattr(c, "register", lambda db, entry: items.append(entry))
    assert carriers.resume_page(c, None, None, page, 3, slots, 10000) == 3
    with pytest.raises(ValueError, match="race"):
        carriers.resume_page(c, None, None, page, 3, slots, 10000)
    assert carriers.resume_page(c, None, None, saved({"text"}), 3, slots, 10001) == 1
    assert not saved({"text"}) and saved({"pdf"})["cursor"] == 0
    assert len(items) == len({v["source"]["source_id"] for v in items}) == 6
    assert all(v["source"]["etag"] == '"tag"' for v in items) and len(tx.ranges) == initial


def test_text_backlog_does_not_fill_html_only_worker_and_tiny_space_skips_large(tmp_path, monkeypatch):
    c = authority(tmp_path)
    with database(c.path, write=True, schema=carriers.DDL) as db:
        for i, fmt in enumerate(["text", "html"]):
            gate.observe(
                db,
                f"w{i}",
                10000,
                [fmt],
                versions=[native.version(fmt)],
                capacity=16 * MIB,
                scratch=c.limits.uncompressed + 20,
                volume=1024 * MIB,
                memory=120 * MIB,
            )
        for i in range(2):
            desc = wire({"contract": "member-range-v1", "format": "text", "input": {"bytes": 10}})
            db.execute(
                """INSERT INTO tasks(task_id,description,provider,state,enqueued,parser_version)
                       VALUES(?,?,'ia','READY',10000,?)""",
                (uid(), desc, native.version("text")),
            )
        count, slots = carriers.demand(c, db, 10000)
        assert count == 1 and slots == {"w1": ({"html"}, 20)}
        proof = {"etag": '"tag"', "pending": {"html": [("big.htm", 500), ("small.htm", 10)]}}
        db.execute("INSERT INTO carrier_scan(job,kind,state) VALUES('job','archive-zip','mapped')")
        carriers.keep_pages(db, "job", proof, 10000)
        page = carriers.next_page(db, slots)
    task = dict(
        candidate_id="a" * 64,
        origin_family="archive",
        format="archive-zip",
        expected_bytes=4 * MIB,
        source_url="https://archive.org/download/disc/test",
    )
    monkeypatch.setattr(carriers, "current", lambda *_: (task, '"tag"'))
    monkeypatch.setattr(supply, "prepare", lambda _, values, *args: values)
    items = []
    monkeypatch.setattr(c, "register", lambda db, entry: items.append(entry))
    assert carriers.resume_page(c, None, None, page, count, slots, 10001) == 1
    assert items[0]["source"]["expected_bytes"] == 10
    with database(c.path) as db:
        assert carriers.next_page(db, slots) is None
        big = {"w1": ({"html"}, 500)}
        page = carriers.next_page(db, big)
    assert carriers.resume_page(c, None, None, page, count, big, 10002) == 1
    assert items[1]["source"]["expected_bytes"] == 500
