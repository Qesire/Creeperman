"""Offline producer regressions for discovery, identity sampling and stock."""
from contextlib import closing
from hashlib import sha256
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import discovery_growth_owner as owner, gate, periodical
from creeperman.d140.common import Limits, database, decode, wire
from d140_periodical_support import document, page
from test_d140_discovery_growth_owner import make, policy, retain, runtime, state
from test_d140_periodical import emitted, setup


def test_sample_excludes_legacy_before_applying_unchanged_quota(tmp_path):
    producer, _, _ = setup(tmp_path)
    p = producer.program
    series = "greekgovernmentgazette"
    raw = page(*(document("edition" + str(i), collection=[series], title="Travel " + str(i))
                 for i in range(10)))
    link = p.url(p.CONSTRAINT + "collection:" + series, 1)
    p.choose69 = lambda *_: ("ordinary", link)
    with database(producer.path, write=True) as db:
        before, _, _ = periodical._ordered(p, db, raw, link, "ordinary", {}, {})
        known = {row[0] for row in before}
        assert len(known) == 2
        db.executemany("INSERT INTO legacy_items(id) VALUES(?)", [(item.upper(),) for item in known])
        old, _, _ = periodical._ordered(p, db, raw, link, "ordinary", {}, {}, fresh_sample=False)
        assert old == before
    result = producer.tick(lambda _: raw, demand=1)
    stats = result["diagnostics"]
    assert stats["duplicates"] == stats["accepted"] == 2
    assert stats["deferred106"] == 6 and stats["received"] == 10
    tail = producer.tick(lambda _: pytest.fail("second request"), demand=1)
    assigned = {item["id"] for item in emitted(producer, result) + emitted(producer, tail)}
    assert len(assigned) == 2 and assigned.isdisjoint(known)


def test_malformed_collection_is_local_and_original_page_remains_binding(tmp_path):
    producer, _, _ = setup(tmp_path)
    raw = page(document("first", date="1999"), document("bad-number", collection=55),
               document("bad-object", collection=[{}]), document("middle", date="1999-06"),
               document("bad-format", format=None), document("no-access", collection=["inlibrary"]),
               document("last", date="1999-06-08"), document("bad-date", date="1999-02-29"))
    result = producer.tick(lambda _: raw, demand=20)
    assert result["diagnostics"]["malformed_collections"] == 2
    assert result["diagnostics"]["other_exclusions"] == 5
    rows = emitted(producer, result)
    assert sorted((r["doc_index"], r["date"]) for r in rows) == [
        (0, "1999"), (3, "1999-06"), (6, "1999-06-08")]
    digest = sha256(raw).hexdigest()
    assert {r["query_sha256"] for r in rows} == {digest}
    witness = producer.pages / (digest + ".json")
    assert witness.read_bytes() == raw
    witness.write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="changed catalogue page"):
        emitted(producer, result)


@pytest.mark.parametrize("materialized", [False, True])
def test_full_series_counts_and_bounded_wire_for_small_rpc(materialized):
    with closing(sqlite3.connect(":memory:")) as db:
        names = ["series-" + str(i).zfill(4) for i in range(1500)]
        if materialized:
            db.executescript("""CREATE TABLE edition_live(series);
                CREATE TABLE identity(name);
                INSERT INTO identity VALUES('edition-counts-v1');""")
            db.executemany("INSERT INTO edition_live VALUES (?)", [(name,) for name in names])
        else:
            db.execute("CREATE TABLE tasks(state,description)")
            db.executemany("INSERT INTO tasks VALUES ('LEASED', ?)",
                           [(wire(dict(format="periodical", edition=dict(series=name))),) for name in names])
        full = gate.stock(db, Limits())
        assert full == dict.fromkeys(names, 1)
        reply = gate._stock_reply(db, Limits())
        assert reply["stock"] == full and not reply["stock_truncated"]
        reply = gate._stock_reply(db, Limits(rpc=8192))
        assert len(wire(reply)) < 8192 and reply["stock_truncated"]
        assert reply["stock_total"] == reply["stock_series"] == 1500
        partial = periodical._PartialStock(decode(wire(reply))["stock"])
        assert sum(partial.values()) == 1500
        assert names[-1] not in partial and partial.get(names[-1], 0) == 1


@pytest.mark.parametrize("data_change", [False, True])
def test_same_config_retries_projection_with_bounded_backoff(tmp_path, monkeypatch, data_change):
    producer = make(tmp_path)
    retain(producer)
    policy(producer)
    clock = SimpleNamespace(now=10.)
    monkeypatch.setattr(owner, "time", SimpleNamespace(monotonic=lambda: clock.now, time=lambda: 10000.))
    marker = [0]
    monkeypatch.setattr(runtime, "_generation", lambda *_: marker[0])
    with monkeypatch.context() as faults:
        faults.setattr(runtime, "snapshot", lambda _: {})
        first = producer.tick(lane="project")["growth"]
        assert first["reason"] == "projection_KeyError" and first["next_scan_s"] == 1
        assert "growth" not in producer.tick(lane="project")
        clock.now += 1
        second = producer.tick(lane="project")["growth"]
        assert second["stalled_s"] == 1 and second["next_scan_s"] == 2
        assert state(producer) == (0, 0, 0, 0, 2)
    clock.now += 1
    if data_change:
        marker[0] += 1
    else:
        assert "growth" not in producer.tick(lane="project")
        clock.now += 1
    report = producer.tick(lane="project")["growth"]
    assert report["state"] == "enabled" and report["recovered_after_s"] == clock.now - 10
    assert state(producer) == (2, 1, 2, 1, 4)
    with producer.snapshot() as db:
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert not db.execute("SELECT 1 FROM page_requests").fetchone()
