"""Offline regressions for query-level D112 continuation ranking."""

import pytest

from creeperman.d140 import issue_growth, periodical_capacity as capacity, periodical_resume
from creeperman.d140.common import database, decode, fingerprint, save, wire
from d140_periodical_support import document, page
from test_d140_periodical import setup, emitted


def record(db, p, expr, *, n=1, found=6000, added=1600, topic="regular",
           state="ok", cost=None, total=True):
    url = p.url(p.CONSTRAINT + expr, n)
    sha = fingerprint(url)
    proof = dict(query_url=url, query_sha256=sha)
    count = min(max(0, found - (n-1)*2500), 2500)
    return db.execute("""INSERT INTO searches(at,topic,url,sha,found,received,added,state,
                      elapsed,receipt,cost,total,sent) VALUES(1,?,?,?,?,?,?,?,1,?,?,?,?)""",
                      (topic, url, sha, found, count, added, state, wire(proof),
                       wire(cost or dict(attempt_id=sha, unknown=False, last_status=200, requests=2)),
                       added if total else None, added if total else 0)).lastrowid


def boundary(db, p, *, unknown=False, expr="collection:reference", added=1):
    record(db, p, expr, n=4, found=19000, added=added)
    return record(db, p, expr, n=5, state="OSError", added=0,
                  cost=dict(unknown=unknown, last_status=507, requests=2))


def test_paid_follow_is_independent_of_another_queries_boundary(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        record(db, p, "collection:random", added=2500)
        record(db, p, "collection:magazine")
        initial = capacity.plan(p, db)
        assert initial.trace["boundary_search"] is None
        boundary(db, p, unknown=True)
        assert capacity.plan(p, db) == initial
        boundary(db, p)
        plan = capacity.plan(p, db)
        assert plan == initial
        assert p.parse(plan.choice[1]) == (p.CONSTRAINT + "collection:magazine", 2)
        assert plan.trace["observed"]["completed"] is plan.trace["observed"]["net_units"] is None
        assert plan.trace["metric"] == "catalogue_topic"
        assert capacity.plan(p, db, live={"random":{"urls":4}}).trace["metric"] == "series_urls"
        plan = capacity.plan(p, db, annual={"random":{"host_years":1}})
        assert plan.trace["metric"] == "series_annual"
        assert plan.trace["observed"]["net_positive_tasks"] is None


def test_intersecting_years_discount_actual_additions_not_hits(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    expr = 'collection:"statistical-reference-index"'
    with database(owner.path) as db:
        boundary(db, p)
        record(db, p, expr, found=8906, added=2198)
        record(db, p, 'collection:"computermagazines"', found=7500, added=1100)
        assert p.parse(capacity.plan(p, db).choice[1]) == (p.CONSTRAINT + expr, 2)
        for year, count in enumerate((1222, 1621, 1455, 1526), 1998):
            record(db, p, f"year:{year} AND " + expr, found=2010, added=count)
        assert "computermagazines" in capacity.plan(p, db).choice[1]
        record(db, p, 'collection:"computermagazines"', n=2, state="OSError", added=0)
        trace = capacity.plan(p, db).trace
        assert trace["parent_remaining"] == 6406
        assert trace["later_year_additions"] == 5824
        record(db, p, "year:1996 AND " + expr, found=1100, added=582)
        assert capacity.plan(p, db) is None


def test_never_promote_failed_or_successful_page_under_another_topic(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p)
        record(db, p, "collection:magazine")
        record(db, p, "collection:magazine", n=2, topic="other", state="OSError", added=0)
        assert capacity.plan(p, db) is None
        record(db, p, "collection:magazine", n=2, topic="another", added=500)
        assert p.parse(capacity.plan(p, db).choice[1])[1] == 3
        record(db, p, "collection:magazine", n=3, topic="trial", found=6000, added=500)
        assert capacity.plan(p, db) is None


def test_calendar_split_can_progress_across_initial_duplicate_pages(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    expr = "year:2000 AND collection:magazine"
    with database(owner.path) as db:
        boundary(db, p, expr=expr, added=1200)
        first = capacity.plan(p, db)
        query, n = p.parse(first.choice[1])
        assert n == 1 and first.trace["mode"] == "split"
        assert query.startswith(p.CONSTRAINT+"date:[2000-") and query.endswith(" AND "+expr)
        record(db, p, query[len(p.CONSTRAINT):], n=1, added=0)
        assert p.parse(capacity.plan(p, db).choice[1]) == (query, 2)
        record(db, p, query[len(p.CONSTRAINT):], n=2, added=0, state="OSError")
        other, n = p.parse(capacity.plan(p, db).choice[1])
        assert other != query and n == 1


def test_two_boosts_leave_an_ordinary_turn_even_with_other_lanes(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p)
        record(db, p, "collection:magazine")
        for label in (capacity.PREFIX+"a", periodical_resume.PREFIX+"s",
                      capacity.PREFIX+"b", issue_growth.PREFIX+"t"):
            record(db, p, "collection:other", topic=label, added=0)
        assert capacity.plan(p, db) is None
        for cols in ("topic,url,state,at,added", "topic,url,found,state,at"):
            sql = f"select {cols} from searches order by id"
            assert len(db.execute(sql).fetchall()) == 7
            ordinary = capacity.Ordinary(db).execute(sql).fetchall()
            assert len(ordinary) == 5 and ordinary[-1][0] == capacity.PREFIX+"b"
        assert capacity.Ordinary(db).execute("SELECT count(*) FROM searches").fetchone()[0] == 7
        record(db, p, "collection:ordinary")
        assert capacity.plan(p, db) is not None


def test_foreign_and_unknown_query_performance_never_becomes_net_earnings(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p)
        record(db, p, "collection:magazine")
        number = record(db, p, "collection:local", added=4)
        row = db.execute("SELECT * FROM searches WHERE id=?", (number,)).fetchone()
        sha = row["sha"]
        values = dict(query_attempt=sha, query_receipt=fingerprint(decode(row["receipt"])),
                      attempted=4, completed=3, novel_vs_b_tasks=2, task_ms=321)
        plan = capacity.plan(p, db, outcomes={sha:values})
        assert plan.trace["metric"] == "novel_vs_b_tasks"
        assert plan.trace["observed"]["net_units"] is None
        values.update(corroborated_tasks=1)
        assert capacity.plan(p, db, outcomes={sha:values}).trace["metric"] == "corroborated_tasks"
        values.update(net_units=1200, net_positive_tasks=1)
        assert capacity.plan(p, db, outcomes={sha:values}).trace["metric"] == "net_units"
        for patch in ({"query_attempt":"other"}, {"query_receipt":"0"*64},
                      {"attempted":5}, {"completed":1}, {"net_positive_tasks":0}):
            with pytest.raises(ValueError):
                capacity.plan(p, db, outcomes={sha:{**values, **patch}})
        cohorts = {sha:[[4,3,1,1200,321], [2,2,1,1200,160], [2,1,0,0,161]]}
        assert capacity.plan(p, db, cohorts=cohorts).trace["metric"] == "net_units"


def test_real_producer_grant_failure_replay_and_prior_paid_response(tmp_path):
    owner, args, clock = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p)
        record(db, p, 'collection:"computermagazines"', added=1250)
    save(owner.root/"growth.json", dict(schema=issue_growth.SCHEMA, enabled=True))
    calls = []
    assert owner.tick(lambda link: None, demand=50)["state"] == "provider_wait"
    def granted(link):
        calls.append(link)
        assert p.parse(link) == (p.CONSTRAINT+'collection:"computermagazines"', 2)
        return page(document("first"), document("next"), start=2500, found=5000)
    granted.receipt = dict(attempt_id="authorized", requests=2, unknown=False, last_status=200)
    one = owner.tick(granted, demand=1)
    assert one["diagnostics"]["capacity"]["observed"]["added"] == 1250
    assert one["remaining"] == 1
    again = type(owner)(**args)
    two = again.tick(granted, demand=10)
    assert len(calls) == 1 and two["remaining"] == 0
    assert sorted(r["id"] for r in emitted(owner, one)+emitted(again, two)) == ["first", "next"]
    with database(owner.path) as db:
        row = db.execute("SELECT * FROM searches ORDER BY id DESC LIMIT 1").fetchone()
        assert row["added"] == row["sent"] == 2
        assert decode(row["cost"]) == granted.receipt
        evidence = db.execute("SELECT features FROM decisions WHERE digest=?", (row["decision"],)).fetchone()
        assert decode(evidence[0])["capacity"] == one["diagnostics"]["capacity"]
