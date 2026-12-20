"""Resumable, fair D140 source admission including real D139 queue snapshots."""
from contextlib import closing

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx

from creeperman.core import canonical, jsonl, sha
from creeperman.d140 import dispatch, history, metrics
from creeperman.d140.cli import Node, main
from creeperman.d140.common import MIB, Limits, database, decode, save
from creeperman.d140.supply import Supply, seal, summary
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.source_queue import SourceQueue


def entry(fleet, name, **kwargs):
    return {"source": fleet.source(cdx(name + ".com"), name=name), "contract": "fixture",
            "provider": "provider", "transport": "retained", "output_max_bytes": MIB, **kwargs}


def put(directory, name, rows):
    directory.mkdir(exist_ok=True)
    path = directory / (name + ".jsonl")
    path.write_bytes(b"".join(r if isinstance(r, bytes) else canonical(r) for r in rows))
    seal(path, KIND)
    return path


def test_refill_round_robin_across_files_and_restart_with_low_and_high_watermarks(tmp_path):
    fleet = Fleet(tmp_path)
    feeds = tmp_path / "feeds"
    for name in ("a", "b"):
        put(feeds, name, [entry(fleet, name + str(i)) for i in range(10)])
    feeder = Supply(fleet.central, feeds, low=1, high=2, page=1)
    for _ in range(3):
        result = feeder.tick()
        assert result["state"] == "replenishing" and result["created"] == 1
    restarted = Supply(fleet.central, feeds, low=1, high=2, page=8)
    full = restarted.tick()
    assert full["state"] == "buffered" and full["shared"] == 4 and not full["filling"]
    assert not restarted.tick().get("created")
    with database(fleet.central.path) as db:
        assert [r[0] for r in db.execute("SELECT line FROM supply_files")] == [2, 2]
        assert summary(db)["rows"] == {"ADMITTED": 4}
    fleet.central.claim_batch("peer", fleet.claim("peer", limit=2))
    assert restarted.tick()["shared"] == 2
    fleet.central.claim_batch("w", fleet.claim())
    result = restarted.tick()
    assert result["shared"] == 4 and result["created"] == 3
    with collector_lock(fleet.central.path.parent / "supply"), pytest.raises(CollectorBusy):
        restarted.tick()


def test_crash_between_reservation_and_feed_commit_rolls_back_both(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    feeds = tmp_path / "feeds"
    put(feeds, "x", [entry(fleet, "one"), entry(fleet, "one")])
    register = fleet.central.register

    def crash(db, prepared):
        register(db, prepared)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(fleet.central, "register", crash)
        with pytest.raises(KeyboardInterrupt):
            Supply(fleet.central, feeds, low=2, high=3).tick()
    with database(fleet.central.path) as db:
        assert db.execute("SELECT position FROM supply_files").fetchone()[0] == 0
        assert not db.execute("SELECT 1 FROM tasks").fetchone()
    feeder = Supply(fleet.central, feeds, low=2, high=3)
    result = feeder.tick()
    assert result["rows"] == {"ADMITTED": 1, "EXISTING": 1} and result["created"] == 1
    assert feeder.tick()["state"] == "sources_exhausted"
    assert fleet.worker.tick()["state"] == "complete"
    put(feeds, "resend", [entry(fleet, "one")])
    assert feeder.tick()["rows"] == {"EXISTING": 1}


def test_bad_records_quarantine_and_partial_upload_never_stop_other_feeds(tmp_path):
    fleet = Fleet(tmp_path, limits=Limits(rpc=8192))
    feeds = tmp_path / "feeds"
    item = entry(fleet, "one")
    path = put(feeds, "a", [item, entry(fleet, "two")])
    feeder = Supply(fleet.central, feeds, low=3, high=3, page=1)
    assert feeder.tick()["created"] == 1
    path.write_bytes(path.read_bytes().replace(b"two", b"xxx"))
    (feeds / "unsealed.jsonl").write_bytes(canonical(entry(fleet, "partial")))
    (feeds / "a.part").write_bytes(b"interrupted")
    invalid = {**item, "source": {**item["source"], "source_role": "finding_aid"}}
    put(feeds, "b", [b"xxx\n", b"a" * 45000 + b"\n", invalid, {**item, "source_db": "malicious"},
                     {**item, "source": {**item["source"], "operation_id": "reserved"}},
                     {**item, "durability": "offsite-durable"},
                     {**item, "transport": "https", "requests_max": 2, "bytes_max": MIB}, entry(fleet, "good")])
    (feeds / "wrong.jsonl").write_bytes(canonical(entry(fleet, "wrong")))
    seal(feeds / "wrong.jsonl", "recorded")
    state = Supply(fleet.central, feeds, low=3, high=3).tick()
    assert state["state"] == "sources_exhausted" and state["created"] == 1
    assert state["rows"] == {"QUARANTINED": 1, "REJECTED": 7, "ADMITTED": 1}
    with database(fleet.central.path) as db:
        info = summary(db)
        assert info["files"] == {"DONE": 1, "QUARANTINED": 2}
        assert info["rejections"] == {"invalid_json": 1, "oversize": 1, "not_admitted": 4,
                                      "reservation_conflict": 1}
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2


def test_provider_waits_and_pinned_jobs_cannot_mask_starved_peer(tmp_path):
    fleet = Fleet(tmp_path)
    for i in range(4):
        fleet.enqueue(name=str(i), node_id="w")
    fleet.enqueue(name="busy", online=True)
    fleet.enqueue(name="tomorrow", not_before=fleet.now + 3600)
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (fleet.now + 300,))
        reasons = dispatch.inspect(db, fleet.now, fleet.central.workers)
        assert reasons["peer"] == {"other_node": 4, "provider_wait": 1, "not_due": 1}
    feeds = tmp_path / "feeds"
    put(feeds, "extra", [entry(fleet, "peer", node_id="peer"), entry(fleet, "free")])
    feeder = Supply(fleet.central, feeds, low=1, high=2, max_pending=7)
    result = feeder.tick()
    assert result["state"] == "backpressure" and result["created"] == 1
    assert result["assigned"] == {"w": 4, "peer": 1} and not result["shared"]
    assert fleet.central.claim_batch("peer", fleet.claim("peer"))["tasks"][0]["source_id"] == "fixture:peer"
    assert feeder.tick()["created"] == 1
    assert metrics.status("frontier", fleet.central.path.parent)["supply"]["rows"]["ADMITTED"] == 2


def test_export_frozen_queue_and_cli_supply_retain_priority_and_never_write_old_queue(tmp_path, capsys):
    fleet = Fleet(tmp_path)
    cfg = tmp_path / "frontier.json"
    save(cfg, {"data_kind": KIND, "state": "next", "role": "frontier",
               "frontier": {"workers": {"w": ["cdxj"]}, "consumer_id": "pc"},
               "supply": {"directory": "feeds", "low": 1, "high": 3, "history": "history"}})

    def run(*args):
        assert main(["--config", str(cfg), *map(str, args)]) == 0
        return decode(capsys.readouterr().out)

    frozen = tmp_path / "history"
    with closing(SourceQueue(tmp_path / "old", clock=fleet.clock)) as queue:
        queue.enqueue({**fleet.source(name="leased"), "priority": 8})
        queue.claim("old", 1, ["cdxj"], "only-active-lease")
        queue.enqueue({**fleet.source(name="good"), "priority": 5})
        queue.enqueue({**fleet.source(name="reserved"), "operation_id": "v2"})
        missing = fleet.source(cdx("missing.net"), name="missing")
        queue.enqueue(missing)
        (fleet.inputs / missing["input"]["sha256"]).unlink()
        unknown = fleet.source(name="unknown")
        del unknown["input"]
        queue.enqueue(unknown)
        history.inventory(frozen, {"queue": queue.path}, data_kind=KIND)
    before = sha(frozen / "queue.sqlite")
    dest = tmp_path / "feeds/old.jsonl"
    receipt = run("export-sources", dest, "--node", "w", "--provider", "archives",
                  "--output-max-bytes", MIB, "--inputs", fleet.inputs, "--history", frozen)
    assert receipt["counts"] == {"exported": 1, "not_fresh": 1, "other_execution": 1, "unpinned": 1,
                                 "missing_original": 1}
    assert receipt["sha256"] == sha(dest) and receipt["queue_sha256"] == before
    (_, item), = list(jsonl(dest))
    assert item["source"]["source_id"] == "fixture:good" and item["priority"] == 5
    assert item["not_before"] == fleet.now and item["node_id"] == "w"
    assert run("supply")["created"] == 1
    assert run("supply")["state"] == "sources_exhausted"
    assert run("status")["queue_by_worker"] == {"w": {"ready": 1}}
    assert sha(frozen / "queue.sqlite") == before
    extra = tmp_path / "feeds/new.jsonl"
    extra.write_bytes(canonical(entry(fleet, "fresh")))
    run("seal-sources", extra)
    assert run("supply")["created"] == 1
    center = Node(cfg).frontier()
    claimed, = center.claim_batch("w", fleet.claim())["tasks"]
    assert claimed["source_id"] == "fixture:good"
    pause = tmp_path / "pause"
    pause.touch()
    assert run("supply", "--pause-file", pause)["state"] == "paused"


def test_cached_followup_precedes_equally_ranked_fresh_work_but_respects_priority(tmp_path):
    from d140_support import responses
    fleet = Fleet(tmp_path)
    raw = cdx() * 3
    first = fleet.enqueue(raw, online=True, start=1, end=2, priority=9)
    fleet.enqueue(name="earlier")
    second = fleet.enqueue(raw, online=True, start=2, end=3)
    fleet.enqueue(raw, online=True, start=3)
    result = fleet.restart(opener=responses((404, {}, b""), (200, {}, raw))).tick()
    assert result["task_id"] == first
    followup = fleet.restart().tick()
    assert followup["task_id"] == second and followup["cost"]["requests"] == 0
    urgent = fleet.enqueue(name="urgent", priority=10)
    assert fleet.restart().tick()["task_id"] == urgent
    assert not list(fleet.box.scratch.iterdir())


def test_batch_writes_preserve_round_robin_and_rollback_every_cursor(tmp_path, monkeypatch):
    fleet = Fleet(tmp_path)
    directory = tmp_path / "feeds"
    for name in ("a", "b", "c"):
        put(directory, name, [entry(fleet, name + str(i)) for i in range(4)])
    feeder = Supply(fleet.central, directory, low=1, high=6, page=12)
    commit, prepare = feeder._commit, feeder._prepare
    order = []

    def inspect(db, row, *args):
        assert not db.in_transaction
        return prepare(db, row, *args)

    def interrupt(db, item):
        assert db.in_transaction
        result = commit(db, item)
        order.append(item.row["name"])
        if len(order) == 9:
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(feeder, "_prepare", inspect)
    with monkeypatch.context() as patch:
        patch.setattr(feeder, "_commit", interrupt)
        with pytest.raises(KeyboardInterrupt):
            feeder.tick()
    assert order == ["a.jsonl", "b.jsonl", "c.jsonl"] * 3
    with database(fleet.central.path) as db:
        assert not db.execute("SELECT 1 FROM supply_files WHERE position OR line OR turn").fetchone()
        for table in ("tasks", "supply_receipts", "source_spans"):
            assert not db.execute(f"SELECT 1 FROM {table}").fetchone()
    assert feeder.tick()["created"] == 12
    assert feeder.tick()["state"] == "buffered"
    with database(fleet.central.path) as db:
        assert summary(db)["rows"] == {"ADMITTED": 12}
        assert db.execute("SELECT count(*) FROM supply_files WHERE state='DONE' AND line=4").fetchone()[0] == 3


def test_idle_supply_wakes_on_sealed_local_feed_and_preserves_provider_cooldown(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from creeperman.d140 import cli

    fleet = Fleet(tmp_path)
    feeder = Supply(fleet.central, tmp_path / "feeds", low=1, high=3)
    args = SimpleNamespace(command="supply", stop_file=tmp_path / "stop", pause_file=None, continuous=True)
    waits, log = [], []

    def wait(seconds):
        waits.append(seconds)
        assert len(waits) == 1
        put(feeder.directory, "incoming", [entry(fleet, "fresh")])

    def record(event):
        log.append(event)
        if event.get("created"):
            args.stop_file.touch()

    monkeypatch.setattr(cli.time, "sleep", wait)
    monkeypatch.setattr(cli, "_log", record)
    cli._run(feeder.tick, args, changed=feeder.changed)
    assert len(log) == 2 and log[-1]["created"] == 1
    assert cli._delay("discover", {"state": "published"}) <= 2
    assert cli._delay("discover", {"state": "metadata"}) >= 30
    assert cli._delay("discover", {"state": "cooldown", "retry_after_s": 314}) >= 314
    assert cli._delay("work", {"state": "waiting"}) >= 30


def test_buffered_supply_rechecks_low_water_after_claims_without_a_remote_poll(tmp_path):
    fleet = Fleet(tmp_path)
    feeder = Supply(fleet.central, tmp_path / "feeds", low=1, high=2)
    put(feeder.directory, "pending", [entry(fleet, f"file{i}") for i in range(7)])
    with database(fleet.central.path) as observer:
        observer.execute("PRAGMA query_only=ON")
        assert feeder.tick()["state"] == "buffered"
        assert not feeder.changed(observer)
        fleet.central.claim_batch("peer", fleet.claim("peer", limit=2))
        assert not feeder.changed(observer)  # exactly low, stay buffered
        fleet.central.claim_batch("peer", fleet.claim("peer", limit=0))
        assert not feeder.changed(observer)
        fleet.central.claim_batch("w", fleet.claim())
        assert feeder.changed(observer)
        assert not observer.in_transaction
        assert observer.execute("SELECT filling FROM supply_state").fetchone()[0] == 0
        assert observer.execute("SELECT count(*) FROM operations").fetchone()[0] == 3
        result = feeder.tick()
        assert result["created"] == 3 and result["shared"] == 4 and result["state"] == "buffered"
        assert not feeder.changed(observer)
        fleet.central.claim_batch("w", fleet.claim(limit=2))
        fleet.central.claim_batch("peer", fleet.claim("peer", limit=2))
        assert not feeder.changed(observer)  # no remaining sealed entries


def test_continuous_supply_wakes_after_the_ready_queue_drains(tmp_path, monkeypatch):
    from creeperman.d140 import cli

    fleet = Fleet(tmp_path)
    settings = tmp_path / "frontier.json"
    save(settings, {"data_kind": KIND, "state": "supply-control", "role": "frontier",
                    "frontier": {"workers": {"w": ["cdxj"]}, "consumer_id": "pc"},
                    "supply": {"directory": "feeds", "low": 1, "high": 2}})
    control = Node(settings).frontier()
    put(tmp_path / "feeds", "import", [entry(fleet, f"file{i}") for i in range(5)])
    stop = tmp_path / "stop"
    waits, counts = [], []

    def wait(delay):
        waits.append(delay)
        assert len(waits) == 1
        assert len(control.claim_batch("w", fleet.claim(limit=2))["tasks"]) == 2

    def log(result):
        counts.append(result.get("created"))
        if len(counts) == 2:
            stop.touch()

    monkeypatch.setattr(cli.time, "sleep", wait)
    monkeypatch.setattr(cli, "_log", log)
    assert main(["--config", str(settings), "supply", "--continuous", "--stop-file", str(stop)]) == 0
    assert counts == [2, 2] and len(waits) == 1
