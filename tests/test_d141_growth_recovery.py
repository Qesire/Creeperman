"""Retained evidence and reversible policy tests without external requests."""
from contextlib import closing
import json
import sqlite3

from creeperman.d140 import discovery_growth as growth, discovery_growth_runtime as runtime, portfolio
from creeperman.d140 import source_price, source_tree
from creeperman.d140.common import fingerprint
from test_d140_discovery_growth import MEDIA, LIST, OPTS, RECORD, survey
from test_d140_portfolio import example


def test_pricing_uses_raw_series_identity_with_legacy_tag_layout():
    def classify(name):
        return source_tree.classify(dict(format="periodical", provider="ia",
                                         edition=dict(series=name, topic="regular", year=1999)))
    for left, right in (("book.a", "book-a"), ("x"*64 + "-a", "x"*64 + "-b")):
        a, b = classify(left), classify(right)
        assert a.series == b.series
        assert a.matches_series(left) and not a.matches_series(right)
        assert all(x != y for x, y in zip(source_price._keys(a), source_price._keys(b)))
        original = {k: v for k, v in a.public().items() if k not in ("lane", "trial")}
        assert source_tree.Leaf(**original) == a
        legacy = dict(original, subset=a.subset.split(".")[1])
        old = source_tree.Leaf(**legacy)
        assert old.series_id is None and old.key == fingerprint([source_tree.VERSION, legacy])


def test_projection_preserves_multiple_locators_and_their_own_dates():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE tasks(provider,action,spec);
            CREATE TABLE page_robots_decisions(url,decision);
            CREATE TABLE page_tasks(url,depth,state,document_id);
            CREATE TABLE observations(parent,resource_id,locator,body);
            CREATE TABLE source_candidates(id,url,kind,state);
            CREATE TABLE source_candidate_witnesses(candidate_id,parent,resource_id,locator);
        """)
        db.execute("INSERT INTO page_tasks VALUES(?,0,'parsed','doc')", (MEDIA,))
        db.execute("INSERT INTO source_candidates VALUES('c',?,'catalog_record','pending')", (MEDIA,))
        for i, title in enumerate(["Undated album", "Album 1999"]):
            db.execute("INSERT INTO observations VALUES('p','r',?,?)",
                       (i, json.dumps(dict(url=MEDIA, title=title))))
            db.execute("INSERT INTO source_candidate_witnesses VALUES('c','p','r',?)", (i,))
            db.execute("INSERT INTO observations VALUES('doc','r',?,?)",
                       (i, json.dumps(dict(url=LIST, title=title))))
        raw = runtime.snapshot(db)
    assert [r[4] for r in raw["candidates"]] == [[], [1999]]
    assert len({r[-1] for r in raw["links"]}) == 2
    assert len(growth.plan(raw, **OPTS)["pages"]) == 1
    raw["candidates"].reverse()
    assert len(growth.plan(raw, **OPTS)["pages"]) == 1
    raw["candidates"][0][0] = MEDIA + "-unrelated"
    assert not growth.plan(raw, **OPTS)["pages"]
    raw["candidates"][0][0] = MEDIA
    raw["robots"].append([LIST, False])
    assert not growth.plan(raw, **OPTS)["pages"]


def test_title_and_year_cannot_be_stitched_across_witnesses():
    raw = survey()
    first = [RECORD, "catalog_record", "pending", "Test Web Archive", [], "1"*64]
    other = [RECORD, "catalog_record", "pending", "Different 1999", [1999], "2"*64]
    raw["candidates"] = [first, other]
    tasks = growth.plan(raw, **OPTS)["catalog"]
    assert tasks and {r["proof"] for r in tasks} == {"1"*64}
    assert all("1996 OR" in task["task"]["key"] for task in tasks)
    other[3] = "Test Web Archive 1999"
    for candidates in ([first, other], [other, first]):
        raw["candidates"] = candidates
        revised = growth.plan(raw, **OPTS)["catalog"]
        assert len(revised) == len(tasks)
        assert {r["proof"] for r in revised} == {"2"*64}
        assert all("1996 OR" not in task["task"]["key"] for task in revised)


def test_new_activation_preserves_old_withdrawal_and_never_reopens_attempts():
    db, job = example()
    trial = portfolio.ticket("A2", job, "inventory", fingerprint("locator"))
    plan = [dict(job=job, previous=16, priority=32, ticket=trial)]
    with closing(db), db:
        for generation in range(3):
            assert portfolio.assign(db, plan, now=3*generation) == [job]
            assert portfolio.assign(db, plan, now=3*generation+1) == []
            assert portfolio.withdraw(db, [job], 3*generation+2) == [job]
        old = db.execute("""SELECT generation,at,restored FROM portfolio_dispatch_history
                            ORDER BY generation""").fetchall()
        assert old == [(1, 0, 2), (2, 3, 5)]
        assert db.execute("SELECT count(*) FROM discovery_portfolio WHERE state='withdrawn'").fetchone()[0] == 3
        db.execute("UPDATE carrier_scan SET attempt_id='attempt'")
        assert not portfolio.assign(db, plan, now=10)
        assert not db.execute("SELECT 1 FROM portfolio_receipt").fetchone()
