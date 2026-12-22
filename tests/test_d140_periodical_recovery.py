"""D112 recovery uses local search history. No network or deployment."""
from __future__ import annotations

import pytest

from creeperman.d140 import periodical, periodical_recovery as recovery, periodical_windows
from creeperman.d140.common import database, decode, fingerprint, wire
from d140_periodical_support import document, page
from test_d140_periodical import setup, emitted
from test_d140_periodical_capacity import boundary, record


DEEP = "date:[2001-01-01 TO 2001-01-01] AND collection:fixture"


def pick(p, db, ordinary=None, *, interval=3, hints=None, **kwargs):
    return recovery.choose(p, db, ordinary, interval=interval, live={}, annual={}, stock={},
                           hints=hints or [], **kwargs)


def test_only_witnessed_outcome_starts_a_window(tmp_path):
    owner, _, clock = setup(tmp_path)
    p = owner.program
    deep = "end", p.url(p.CONSTRAINT + DEEP, 5)
    with database(owner.path) as db:
        boundary(db, p, unknown=True, expr=DEEP)
        assert pick(p, db, deep) == (deep, None)
        assert pick(p, db) == (None, None)
        start = boundary(db, p, expr=DEEP)
        assert periodical_windows.choose(p, db, deep, clock.now) is None
        route, trace = pick(p, db, deep)
        assert trace["reason"] == "outside_window" and trace["boundary_search"] == start
        assert route[0] == "renew-d112-titles-1"
        assert "マイコン BASIC" in p.parse(route[1])[0] and periodical._query_page(route[1]) == 1
        assert trace["series"] == ["macuser", "smartcomputing", "micombasic", "acornuser", "microtimes"]
        assert 2000 in trace["sparse_years"]["microtimes"]
        assert not set(trace) & {"net_units", "net_annual", "accepted"}
        assert pick(p, db, deep, interval=0) == (None, None)


def test_blocked_deepest_link_cannot_hide_any_fresh_reachable_page(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, "collection:duplicate", found=5100, added=0)
        record(db, p, "collection:full", found=3000, added=2000)
        record(db, p, "collection:full", n=2, state="OSError", added=0,
               cost=dict(last_status=507, unknown=False, requests=2))
        record(db, p, "collection:next", found=7510, added=900)
        good = record(db, p, "collection:next", n=2, found=7510, added=300)
        record(db, p, "collection:short", found=2510, added=1)
        deep = "end", p.url(p.CONSTRAINT + DEEP, 5)
        choice, trace = pick(p, db, deep, interval=0)
        assert trace["parent"] == good and trace["candidates"] == 3
        assert p.parse(choice[1]) == (p.CONSTRAINT+"collection:next", 3)
        record(db, p, "collection:next", n=3, found=7510, state="OSError", added=0)
        direct = "bad", p.url(p.CONSTRAINT+"collection:full", 2)
        choice, trace = pick(p, db, direct, interval=0)
        assert trace["reason"] == "observed_507"
        assert p.parse(choice[1]) == (p.CONSTRAINT+"collection:short", 2)
        record(db, p, "collection:short", n=2, found=2510, added=0)
        assert p.parse(pick(p, db, interval=0)[0][1]) == (p.CONSTRAINT+"collection:duplicate", 2)


def test_success_and_legacy_507_apply_to_both_page_one_spellings(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    link = p.url(p.CONSTRAINT+"collection:actual", 1)
    with database(owner.path) as db:
        row = record(db, p, "collection:actual", found=20, added=2)
        db.execute("UPDATE searches SET url=? WHERE id=?", (link.removesuffix("&page=1"), row))
        assert pick(p, db, ("new", link), interval=0)[0] is None
        db.execute("UPDATE searches SET state='HTTP 507',cost=NULL WHERE id=?", (row,))
        assert pick(p, db, ("new", link), interval=0)[0] is None
        assert pick(p, db, ("new", link), interval=0, seed=owner.seed)[1]["metric"] == "native_alternative"


def test_delayed_refill_can_resume_without_fabricating_a_native_turn(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    hints = [["fixture", list(recovery.YEARS), 0]]
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, 'year:1996 AND collection:"fixture"', topic="refill69-fixture", found=12)
        before = db.total_changes
        choice, trace = pick(p, db, hints=hints, interval=0)
        assert trace["metric"] == "delayed_refill" and db.total_changes == before
        assert p.parse(choice[1]) == (p.CONSTRAINT+'year:1997 AND collection:"fixture"', 1)
        record(db, p, 'collection:(fixture OR neighbor)', found=22)
        assert pick(p, db, hints=hints, interval=0) == (None, None)
        assert not list(recovery._direct('title:"not a series" AND NOT collection:fixture'))


def test_priority_probe_leaves_regular_turns_even_under_pressure(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        normal = "native", p.url(p.CONSTRAINT+"title:ordinary", 1)
        assert pick(p, db, normal) == (normal, None)
        for term in ("a", "b"):
            record(db, p, "title:"+term, found=5)
        first, trace = pick(p, db, normal)
        assert trace["reason"] == "priority_turn"
        query, _ = p.parse(first[1])
        record(db, p, query[len(p.CONSTRAINT):], topic=first[0], added=0, found=0)
        assert pick(p, db, normal) == (normal, None)
        record(db, p, "title:c", found=5)
        assert pick(p, db, normal) == (normal, None)
        record(db, p, "title:d", found=5)
        second, trace = pick(p, db, normal)
        assert second[0] == "renew-d112-titles-2"
        assert "Boardwatch" in p.parse(second[1])[0] and "CHIP Magazin" in p.parse(second[1])[0]
        assert pick(p, db, normal, interval=0) == (normal, None)


def test_verified_trial_response_and_partial_seal_survive_restart(tmp_path):
    old = periodical.generator()
    owner, args, clock = setup(tmp_path, blocked=[old.tag("reserved")])
    p = owner.program
    deep = "end", p.url(p.CONSTRAINT + DEEP, 5)
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        db.execute("INSERT INTO legacy_items(id,disposition) VALUES('paid','done')")
    p.choose69 = lambda *_: deep
    before = []
    assert owner.tick(lambda u: before.append(u), demand=1)["state"] == "provider_wait"
    with database(owner.path) as db:
        assert db.execute("SELECT count(*) FROM searches").fetchone()[0] == 2

    calls = []
    def granted(link):
        assert periodical._query_page(link) <= 4
        calls.append(link)
        return page(document("a"), document("b"), document("paid"), document("reserved"))
    granted.receipt = dict(attempt_id="fixture", requests=2, unknown=False, last_status=200)
    event = owner.tick(granted, demand=1)
    stats = event["diagnostics"]
    assert calls == before and event["remaining"] == 1
    assert stats["accepted"] == 2 and stats["duplicates"] == stats["reserved"] == 1
    assert stats["recovery"]["metric"] == "training_titles"
    assert stats["recovery"]["query"] == fingerprint(p.parse(calls[0])[0])
    again = periodical.Producer(**args)
    again.program.choose69 = lambda *_: deep
    second = again.tick(granted, demand=5)
    assert len(calls) == 1 and second["remaining"] == 0
    assert {e["id"] for e in emitted(owner, event)+emitted(again, second)} == {"a", "b"}
    with database(again.path) as db:
        cost, features = db.execute("""SELECT s.cost,d.features FROM searches s
                 JOIN decisions d ON d.digest=s.decision ORDER BY s.id DESC LIMIT 1""").fetchone()
        assert decode(cost) == granted.receipt and decode(features)["recovery"] == stats["recovery"]
    clock.now += 300
    other = again.tick(granted, demand=5)
    assert len(calls) == 2 and calls[0] != calls[1] and other["created"] == 0


def test_coverage_uses_max_not_sum_and_all_alias_trials_fit_the_native_wire(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        db.executemany("""INSERT INTO catalogue(id,series,year,origin) VALUES(?,'microtimes',1996,?)""",
                       (("one","d140"), ("two","win64"), ("three","shelf64")))
        assert recovery._coverage(p, db, ["microtimes"])["microtimes"][0] == 2
        assert recovery.gaps([7,7,7,0,7,7]) == [1999]
        assert not recovery.gaps([0]*6)
        options = list(recovery._series_queries(p, db, set(), {("macuser", 1998)}, {}))
        assert len(options) == len(set(r[0] for r in options)) == len(set(r[1] for r in options))
        assert {r[2] for r in options} == {"training_titles", "adjacent_titles", "related_series"}
        for _, expr, _, details in options:
            link = p.url(p.CONSTRAINT+expr, 1)
            assert periodical._query_page(link) == 1
            assert p.parse(link) == (p.CONSTRAINT+expr, 1)
            for name, years in details.get("sparse_years", {}).items():
                assert p.valid_series(name) and set(years) <= set(recovery.YEARS)
                assert not (name == "macuser" and 1998 in years)
        assert not list(recovery._series_queries(p, db, {row[0] for row in options}, {("macuser",1998)}, {}))


@pytest.mark.parametrize("interval", [-1, True, 1001, "3"])
def test_bad_priority_interval_rejected(tmp_path, interval):
    with pytest.raises(ValueError):
        setup(tmp_path, recovery_interval=interval)
