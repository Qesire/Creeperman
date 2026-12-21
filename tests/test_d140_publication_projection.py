"""Admitted D112 metadata can move outside BEGIN IMMEDIATE, authority cannot."""
from __future__ import annotations

import copy
import gc
import weakref

import pytest

from d140_periodical_support import witness
from creeperman.d140 import potential, publication_projection as projection, source_tree, supply
from creeperman.d140.common import MIB, database, wire
from creeperman.d140.frontier import Frontier


def setup(root):
    f = Frontier(root / "frontier", workers={"testing": ["periodical"]}, consumer_id="pc",
                 data_kind="synthetic_fixture", clock=lambda: 10000., publisher=dict(reserve_bytes=0),
                 providers={"ia": dict(hosts=["archive.org"], interval_s=0, window_seconds=3600,
                                       requests=32, bytes=64*MIB)})
    item = witness(root)
    p = f.prepare(item, provider="ia", contract="fixture", transport="https",
                  periodical_pages=root/"pages", requests_max=6, bytes_max=12*MIB,
                  output_max_bytes=8*MIB, memory_bytes=32*MIB)
    return f, p


def state(db):
    tables = ("tasks", "source_spans", "source_witnesses", "working_sets", "published",
              "published_counts", "ready_shape", "shape_counts", "source_arms", "source_slots",
              "edition_live", "network_inputs", "providers", "attempts", "discovery_attempts")
    return {name: list(map(tuple, db.execute("SELECT * FROM " + name + " ORDER BY 1"))) for name in tables}


@pytest.mark.parametrize("mode", ["off", "learn", "rank"])
def test_equal_rows_grants_and_duplicates_even_if_mode_changes(tmp_path, monkeypatch, mode):
    f, prepared = setup(tmp_path)
    with database(f.path) as db:
        ticket = projection.project(prepared)
        assert ticket is not None
        with db:
            potential.activate(db, mode, f.clock())
        db.execute("BEGIN IMMEDIATE")
        ref = f.register(db, prepared)
        duplicate = f.register(db, prepared)
        expected = state(db)
        db.rollback()
        def forbidden(*args, **kw):
            pytest.fail("unnecessary classification inside BEGIN IMMEDIATE")
        monkeypatch.setattr(source_tree, "classify", forbidden)
        monkeypatch.setattr(potential, "rating", forbidden)
        with db:
            db.execute("BEGIN IMMEDIATE")
            assert f.register(db, prepared, projection=ticket) == ref
            assert f.register(db, prepared, projection=ticket) == duplicate
            assert state(db) == expected
        assert len(expected["source_witnesses"]) == len(expected["source_spans"]) == 1
        assert len(expected["source_slots"]) == int(mode != "off")
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_mutated_top_and_nested_values_cannot_use_cached_facts(tmp_path):
    f, prepared = setup(tmp_path)
    with database(f.path, write=True) as db:
        before = state(db)
        for name, value in (("priority", 12), ("query_url", "other"), ("year", 1998),
                            ("doc_index", False), ("doc_index", 0.0)):
            current = copy.deepcopy(prepared)
            token = projection.project(current)
            target = current[0] if name == "priority" else current[0]["edition"]
            target[name] = value
            with pytest.raises(ValueError, match="stale publication"):
                f.register(db, current, projection=token)
        assert state(db) == before


def test_foreign_or_forged_projection_is_rejected_before_sql(tmp_path):
    f, prepared = setup(tmp_path)
    token = projection.project(prepared)
    another = copy.deepcopy(prepared)
    class Forged:
        def __bool__(self):
            pytest.fail("custom projection evaluated")
        def __hash__(self):
            pytest.fail("custom projection consulted")
        def install(self, *args):
            pytest.fail("custom projection called")
    with database(f.path, write=True) as db:
        seen = []
        db.set_trace_callback(seen.append)
        for foreign in (token, type(token)(), {"task_id": prepared[0]["task_id"]}, Forged(), False):
            with pytest.raises(ValueError, match="publication projection"):
                f.register(db, another, projection=foreign)
        assert not seen
        db.set_trace_callback(None)
        assert f.register(db, prepared, projection=token)["state"] == "READY"
    ref = weakref.ref(token)
    del token
    gc.collect()
    assert ref() is None


def test_query_grant_and_published_signature_still_checked_in_writer(tmp_path):
    f, prepared = setup(tmp_path)
    missing = copy.deepcopy(prepared)
    missing[0]["edition"]["query_attempt"] = "unreported"
    with pytest.raises(ValueError, match="foreign discovery grant"):
        with database(f.path, write=True) as db:
            f.register(db, missing, projection=projection.project(missing))
    token = projection.project(prepared)
    with pytest.raises(ValueError, match="different publication signature"):
        with database(f.path, write=True) as db:
            potential.activate(db, "rank", f.clock())
            db.execute("CREATE TRIGGER break_lane AFTER INSERT ON published BEGIN "
                       "UPDATE published SET version='old' WHERE task=NEW.task; END;")
            f.register(db, prepared, projection=token)
    with database(f.path) as db:
        assert not state(db)["tasks"]


def test_no_precomputation_for_historical_or_non_network_routes(tmp_path):
    f, prepared = setup(tmp_path)
    assert projection.project(None) is None
    assert projection.project((prepared[0], {"prior": 1}, *prepared[2:])) is None
    for fmt in ("text", "cdx", "html", "pdf"):
        assert projection.project((dict(prepared[0], format=fmt), *prepared[1:])) is None
    assert projection.project((dict(prepared[0], transport="retained"), *prepared[1:])) is None
    with pytest.raises(TypeError):
        f.enqueue(witness(tmp_path), output_max_bytes=MIB, projection={"payload": "injected"})


def test_late_priority_update_wins_over_prepared_initial_rating(tmp_path):
    f, prepared = setup(tmp_path)
    another = f.prepare(witness(tmp_path, "issue-next"), provider="ia", contract="fixture",
                        transport="https", periodical_pages=tmp_path/"pages", requests_max=6,
                        bytes_max=12*MIB, output_max_bytes=8*MIB, memory_bytes=32*MIB)
    token = projection.project(another)
    with database(f.path, write=True) as db:
        potential.activate(db, "rank", f.clock())
        f.register(db, prepared)
        db.execute("UPDATE source_arms SET strength=99,reason='measured',updated=12000")
        f.register(db, another, projection=token)
        row, = db.execute("SELECT strength,reason,updated,waiting FROM source_arms")
        assert tuple(row) == (99, "measured", 12000, 2)


def test_window_contracts_under_writer_pressure_and_recovers_by_completed_rows():
    policy = supply._WriteWindow()
    assert policy.width == 16
    policy.observe(.001, .160, 16)
    assert policy.width == 16
    policy.observe(.045, .160, 16)
    for _ in range(8):
        policy.observe(1., .080, 8)
        assert policy.width == 8
    policy.observe(.001, .080, 8)
    assert policy.width == 8
    policy.observe(.015, .080, 8)
    assert policy.quiet == 0
    policy.observe(.001, .080, 8)
    policy.observe(.001, .070, 7)
    assert policy.width == 8
    policy.observe(.001, .010, 1)
    assert policy.width == 16


def test_sealed_supply_prepares_outside_wal_and_keeps_cursor_with_shorter_turns(tmp_path, monkeypatch):
    f, _ = setup(tmp_path)
    path = tmp_path / "sealed"
    path.mkdir()
    rows = [dict(source=witness(tmp_path, f"issue-{chr(i+97)}"), provider="ia", contract="fixture",
                 transport="https", requests_max=6, bytes_max=12*MIB, output_max_bytes=8*MIB)
            for i in range(24)]
    rows.insert(3, dict(rows[0], projection={"secret": "cannot inject"}))
    file = path / "issues.jsonl"
    file.write_bytes(b"".join(wire(item)+b"\n" for item in rows))
    supply.seal(file, "synthetic_fixture")
    feeder = supply.Supply(f, path, page=25, low=1, high=24, isolation="offline_fixture",
                           periodical_pages=tmp_path/"pages")
    with database(f.path, write=True) as db:
        potential.activate(db, "rank", f.clock())
    stages = []
    prepare = feeder._prepare
    register = f.register
    def check_prepare(db, *args):
        assert not db.in_transaction
        return prepare(db, *args)
    def check_commit(db, prepared, *, projection=None):
        assert db.in_transaction and projection is not None
        return register(db, prepared, projection=projection)
    def feedback(waited, held, n):
        stages.append(n)
        feeder._writes.width = 8
    monkeypatch.setattr(feeder, "_prepare", check_prepare)
    monkeypatch.setattr(f, "register", check_commit)
    monkeypatch.setattr(feeder._writes, "observe", feedback)
    report = feeder.tick()
    assert stages == [16, 8, 1]
    assert report["created"] == 24 and report["rows"] == {"ADMITTED": 24, "REJECTED": 1}
    assert report["publication"]["shortened"] == 2 and report["publication"]["commits"] == 3
    with database(f.path) as db:
        assert db.execute("SELECT count(*) FROM source_slots").fetchone()[0] == 24
        assert tuple(db.execute("SELECT state,line,position FROM supply_files").fetchone()) == (
            "DONE", 25, file.stat().st_size)
        assert tuple(db.execute("SELECT rows,created,commits FROM publication_runs").fetchone()) == (25, 24, 3)
