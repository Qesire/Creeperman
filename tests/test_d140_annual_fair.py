"""Exercise receipt-scoped scheduling without opening a provider."""
import hashlib
import os
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.core import YEARS, canonical
from creeperman.d140 import annual_fair, annual_frame, annual_queue
from creeperman.d140.common import database, wire


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(annual_queue.DDL)
    conn.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
    conn.execute("CREATE INDEX ranked_targets ON targets(state,explicit DESC,priority DESC,due,id)")
    try:
        yield conn
    finally:
        conn.close()


def add(db, name, explicit, priority, *, state="pending", due=0, attempts=0):
    db.execute("""INSERT INTO targets(hostname,year,explicit,priority,state,created,first_seen,due,attempts)
                  VALUES(?,1997,?,?,?,0,0,?,?)""", (name, explicit, priority, state, due, attempts))


def test_mixed_sources_keep_only_their_own_year_and_literal_status(db):
    from test_d140_annual_reuse import example

    a, b, c = ("a"*64, "b"*64, "c"*64)
    versions = {k: "d"*64 for k in (a, b, c)}
    db.execute("CREATE TABLE incoming(batch_id PRIMARY KEY,entry)")
    for batch, year in ((a, 1999), (b, 1997), (c, None)):
        task = dict(format="periodical", edition=dict(year=year)) if year else dict(format="html")
        db.execute("INSERT INTO incoming VALUES(?,?)", (batch, wire(dict(task=task))))
    events = [example(job=batch, year=y) for batch in (a, b) for y in YEARS]
    events.extend(example(job=c, year=y, observed_url=None, query_assumption="http_scheme_for_literal_www_lookup")
                  for y in (1998, 1999))
    _, _, refs, _ = annual_frame.reconcile(events, versions, {"one.com": 0}, {})
    original = canonical(refs)
    rows, dated = annual_fair.narrow(db, versions, refs)
    assert canonical(refs) == original
    assert [(r["year"], [loc["batch"] for loc in r["origins"]]) for r in rows] == [
        (1997, [b]), (1998, [c]), (1999, [a, c])]
    assert rows[1]["source_locator"] == f"d140:{c}:{versions[c]}:line-1"
    assert dated == {("one.com", 1997), ("one.com", 1999)}
    assert annual_queue.store(db, rows, 100, 1, issue_years=dated) == 3
    assert [tuple(r) for r in db.execute("SELECT year,explicit,priority FROM targets ORDER BY year")] == [
        (1997, 1, 3), (1998, 0, 0), (1999, 1, 3)]
    assert db.execute("SELECT count(*) FROM origins").fetchone()[0] == 4


@pytest.mark.parametrize("task", [
    dict(format="html", edition=dict(year=1999)), dict(format="periodical"),
    dict(format="periodical", edition=dict(year="1999")), dict(format="periodical", edition=dict(year=2010)),
])
def test_unbound_year_does_not_prune_refs(db, task):
    db.execute("CREATE TABLE incoming(batch_id PRIMARY KEY,entry)")
    db.execute("INSERT INTO incoming VALUES('a',?)", (wire(dict(task=task)),))
    refs = [dict(hostname="one.com", year=y, origins=[dict(batch="a")]) for y in YEARS]
    assert annual_fair.narrow(db, ["a"], refs) == (refs, set())


def test_archived_other_year_origin_remains_replayable(tmp_path):
    from creeperman.d140 import review_store
    from test_d140_year_queue import planned

    _, inbox, queue, path = planned(tmp_path)
    assert {t["year"] for t in queue.ready(50)} == {1999}
    with database(inbox.path) as box:
        receipt = annual_queue._receipt(box.execute("SELECT receipt FROM incoming").fetchone()[0])
    versions, events = annual_queue.projection(inbox.root, [receipt], queue.authority)
    event = next(e for e in events if e["year"] == 1998 and annual_frame.exact_reference(e))
    old = dict(batch=event["job"], version=versions[event["job"]], literal=1,
               line=event["parser_record_line"], sha256=hashlib.sha256(canonical(event)).hexdigest())
    target = dict(hostname=event["hostname"], year=1998)
    assert review_store.ingest(inbox.root, floor=0)["inserted"] == 1
    os.utime(path.parent, (1, 1))
    assert review_store.cool(inbox.root) == 1 and not path.exists()
    queue.prove_before_spend(target, old)
    assert annual_queue.verified_origin(inbox.root, queue.authority, target, old) == event
    for invalid in (dict(target, year=2000), dict(target, hostname="other.net")):
        with pytest.raises(ValueError):
            annual_queue.verified_origin(inbox.root, queue.authority, invalid, old)


def test_continuous_new_urls_allow_first_corroborated_check(db):
    queue = SimpleNamespace(clock=lambda: 100)
    add(db, "trusted.net", 0, 128)
    selected = []
    for n in range(300):
        add(db, f"new{n}.net", 1, 3)
        row, = annual_fair.ready(queue, db, 1)
        selected.append(row["hostname"])
        db.execute("UPDATE targets SET state='empty' WHERE id=?", (row["id"],))
    assert selected.index("trusted.net") == 3
    assert selected.count("trusted.net") == 1


def test_old_first_check_survives_continuous_higher_ranked_arrivals(db):
    queue = SimpleNamespace(clock=lambda: 100)
    add(db, "old.net", 0, 64)
    issued = []
    for n in range(8):
        add(db, f"url{n}.net", 1, 3)
        add(db, f"strong{n}.net", 0, 144)
        row, = annual_fair.ready(queue, db, 1)
        issued.append(row["hostname"])
        db.execute("UPDATE targets SET state='empty' WHERE id=?", (row["id"],))
    assert issued[3] == "strong0.net" and issued[7] == "old.net"


def test_coverage_replays_old_negatives_only_after_exact_publication(tmp_path):
    from creeperman.d140.common import save
    root = tmp_path / "authority"
    root.mkdir()
    ledger = root / "ledger.sqlite"
    path = tmp_path / "followup.sqlite"
    with database(ledger) as db:
        db.executescript("""CREATE TABLE discovery_seen(hostname,year,first_batch);
        CREATE TABLE discovery_batch_keys(batch_id,hostname,year);
        CREATE TABLE source_reviewed_publications(revision,sha256);
        CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
        INSERT INTO discovery_seen VALUES ('a.org',1997,'p'),('b.org',1998,'q');
        INSERT INTO discovery_batch_keys VALUES ('p','a.org',1997),('q','b.org',1998);
        INSERT INTO source_reviewed_publications VALUES (4,'p'),(5,'q');
        INSERT INTO source_reviewed_publication_batches VALUES ('p',4),('q',5);""")
    with database(path, schema=annual_queue.DDL) as db:
        db.executescript("""CREATE TABLE coverage_cursor(id INTEGER PRIMARY KEY, revision INTEGER);
            INSERT INTO coverage_cursor VALUES(1,4);
            INSERT INTO targets(hostname,year,state,explicit,created,first_seen,attempts,result)
            VALUES ('a.org',1997,'empty',0,1,1,4,'old'),('b.org',1998,'query_review',1,0,0,2,'failed'),
                   ('a.org',1998,'directory_wait',0,0,0,0,NULL);""")
    pointer = root / "current-reviewed.json"
    assert annual_fair.reconcile_ledger(tmp_path, path, authority="a") == 0
    save(pointer, dict(revision=4, authority="a", sha256="p"))
    assert annual_fair.reconcile_ledger(tmp_path, path, authority="a") == 1
    assert annual_fair.reconcile_ledger(tmp_path, path, authority="a") == 0
    with database(path) as db:
        assert [tuple(r) for r in db.execute("SELECT state,attempts,result FROM targets ORDER BY id")] == [
            ("covered",4,"old"), ("query_review",2,"failed"), ("directory_wait",0,None)]
    save(pointer, dict(revision=5, authority="a", sha256="q"), replace=True)
    with pytest.raises(ValueError, match="publication"):
        annual_fair.reconcile_ledger(tmp_path, path, authority="another")
    assert annual_fair.reconcile_ledger(tmp_path, path, authority="a") == 1
    with database(path) as db:
        db.execute("UPDATE coverage_cursor SET revision=4 WHERE id=2")  # interrupted before cursor write
    assert annual_fair.reconcile_ledger(tmp_path, path, authority="a") == 0


def test_same_revision_hold_release_and_replacement_restore_exact_queue_state(tmp_path):
    from creeperman import discovery_policy, source_settlement
    from creeperman.d140.common import save

    root = tmp_path / "authority"
    root.mkdir()
    ledger = root / "ledger.sqlite"
    path = tmp_path / "followup.sqlite"
    pointer = root / "current-reviewed.json"
    save(pointer, dict(revision=4, authority="a", sha256="p"))
    names = ["pending","empty","query_review","directory_wait","manual","settled","witness"]
    with database(path, schema=annual_queue.DDL) as db:
        db.executemany("""INSERT INTO targets(hostname,year,state,explicit,created,first_seen,due,attempts,result)
            VALUES(?,1999,?,1,0,0,700,3,?)""", [(s+".org",s,wire(dict(original=s))) for s in names])
    with database(ledger, schema=discovery_policy.DDL + source_settlement.PUBLICATION_DDL) as db:
        db.executescript("""INSERT INTO discovery_policy_meta VALUES('source_settlement:published_revision','4');
            INSERT INTO discovery_policy_meta VALUES('evidence_generation','0');
            INSERT INTO source_reviewed_publications VALUES(4,'p','p',7,1,100);
            INSERT INTO source_reviewed_publication_batches VALUES('first',4);""")
        db.executemany("INSERT INTO discovery_seen VALUES(?,1999,'first',0,'1')", [(s+".org",) for s in names])
    def update():
        return annual_fair.reconcile_ledger(tmp_path,path,authority="a")
    assert update() == 5 and update() == 0
    with database(ledger) as db:
        db.executescript("""UPDATE discovery_policy_meta SET value='1' WHERE key='evidence_generation';
            INSERT INTO discovery_evidence_holds SELECT hostname,year,'sha',4,first_batch,'bad','["held"]','rep'
                FROM discovery_seen;
            INSERT INTO discovery_evidence_changes SELECT 1,hostname,year,'sha',4,reasons,'rep'
                FROM discovery_evidence_holds;""")
        assert set(annual_fair.covered_masks(db,["pending.org","empty.org"]).values()) == {0}
    assert update() == 5 and update() == 0
    with database(path) as db:
        assert [tuple(r) for r in db.execute("SELECT state,due,attempts,result FROM targets ORDER BY id")] == [
            (s,700,3,wire(dict(original=s))) for s in names]
    with database(ledger) as db:
        db.executescript("""DELETE FROM discovery_evidence_holds WHERE hostname='pending.org';
            INSERT INTO discovery_evidence_changes VALUES(2,'pending.org',1999,'sha',4,'[]','rep');
            UPDATE discovery_policy_meta SET value='2' WHERE key='evidence_generation';
            INSERT INTO discovery_evidence_events VALUES('empty.org',1999,5,'new','good','first','bad','reason','p');
            INSERT INTO source_reviewed_publications VALUES(5,'q','q',7,1,110);""")
    assert update() == 1 and update() == 0
    with database(path) as db:
        assert [r[0] for r in db.execute("SELECT state FROM targets ORDER BY id LIMIT 2")] == ["covered","empty"]
    save(pointer,dict(revision=5,authority="a",sha256="q"),replace=True)
    assert update() == 0  # writer has not yet acknowledged the new published revision
    with database(ledger) as db:
        db.execute("UPDATE discovery_policy_meta SET value='5' WHERE key='source_settlement:published_revision'")
    assert update() == 1 and update() == 0
    with database(path) as db:
        assert [r[0] for r in db.execute("SELECT state FROM targets ORDER BY id LIMIT 2")] == ["covered","covered"]


def test_legacy_covered_query_history_is_never_retried_as_new(db):
    outcomes = [("empty", wire(dict(query_scope_complete=True))),
                ("query_review", wire(dict(reason="invalid_response"))),
                ("manual", wire(dict(first_witness=dict(statuscode="200")))),
                ("manual", "unknown"),
                ("pending", wire(dict(reason="http_error_503")))]
    for i, (expected, outcome) in enumerate(outcomes):
        name = f"item{i}.org"
        add(db, name, 1, 0, state="covered", attempts=3, due=500)
        db.execute("UPDATE targets SET result=? WHERE hostname=?", (outcome, name))
        assert annual_fair.restore_uncovered(db, (name, 1997)) == 1
        assert annual_fair.restore_uncovered(db, (name, 1997)) == 0
        assert tuple(db.execute("SELECT state,attempts,due,result FROM targets WHERE hostname=?",
                                (name,)).fetchone()) == (expected, 3, 500, outcome)


def test_due_and_state_are_preserved_across_full_batches(db):
    queue = SimpleNamespace(clock=lambda: 100)
    for i in range(25):
        add(db, f"url{i}.net", 1, 3)
    for i, (state, due, attempts) in enumerate([
        ("directory_wait", 0, 0), ("covered", 0, 0), ("empty", 0, 0),
        ("pending", 101, 0), ("pending", 101, 1), ("manual", 0, 0),
    ]):
        add(db, f"excluded{i}.net", 0, 144, state=state, due=due, attempts=attempts)
    add(db, "weak.net", 0, 5)
    add(db, "first.net", 0, 128)
    add(db, "second.net", 0, 64)
    rows = annual_fair.ready(queue, db, 12)
    assert len({r["id"] for r in rows}) == 12
    assert [(i, r["hostname"]) for i, r in enumerate(rows) if not r["explicit"]] == [
        (3, "first.net"), (7, "second.net")]
    assert db.execute("SELECT sum(attempts) FROM targets").fetchone()[0] == 1


def test_overdue_retry_has_a_bounded_turn_even_with_continuous_first_checks(db):
    queue = SimpleNamespace(clock=lambda: 100)
    for n in range(40):
        add(db, f"url{n}.net", 1, 3)
        add(db, f"first{n}.net", 0, 128)
    add(db, "retry.net", 0, 64, attempts=1, due=99)
    add(db, "later.net", 0, 192, attempts=1, due=101)
    add(db, "busy.net", 0, 64, attempts=1, due=75)
    busy = db.execute("SELECT id FROM targets WHERE hostname='busy.net'").fetchone()[0]
    issued = []
    for room in (3, 1, 6, 2, 1):
        rows = annual_fair.ready(queue, db, room, active={busy})
        issued.extend(row["hostname"] for row in rows)
        db.executemany("UPDATE targets SET state='empty' WHERE id=?", [(row["id"],) for row in rows])
    assert issued[3].startswith("first") and issued[7].startswith("first")
    assert issued[11] == "retry.net"
    assert all(name.startswith("url") for i, name in enumerate(issued) if i % 4 != 3)
    assert db.execute("SELECT count(*) FROM targets WHERE state='pending' AND attempts>0").fetchone()[0] == 2


def test_earliest_due_retry_can_use_an_unused_trusted_turn(db):
    queue = SimpleNamespace(clock=lambda: 100, _trusted_turn=3)
    add(db, "explicit.net", 1, 3)
    add(db, "later.net", 0, 128, attempts=1, due=95)
    add(db, "older.net", 0, 64, attempts=2, due=70)
    add(db, "untrusted.net", 0, 3, attempts=3, due=0)
    assert annual_fair.ready(queue, db, 1)[0]["hostname"] == "older.net"


def test_boost_withdrawal_and_due_do_not_open_extra_lookups(db):
    queue = SimpleNamespace(clock=lambda: 100)
    add(db, "url.net", 1, 3)
    add(db, "trusted.net", 0, 128, due=101)
    for _ in range(4):
        row, = annual_fair.ready(queue, db, 1)
        assert row["explicit"]
    db.execute("UPDATE targets SET priority=priority%8 WHERE explicit=0")
    queue.clock = lambda: 102
    for _ in range(4):
        row, = annual_fair.ready(queue, db, 1)
        assert row["explicit"]
    # With no explicit queue left, the normal lane remains work-conserving.
    db.execute("UPDATE targets SET state='empty' WHERE explicit=1")
    row, = annual_fair.ready(queue, db, 1)
    assert row["hostname"] == "trusted.net"


def test_reserved_lane_uses_existing_ranked_index(db):
    queries = []
    db.set_trace_callback(queries.append)
    annual_fair.ready(SimpleNamespace(clock=lambda: 100, _trusted_turn=3), db, 1)
    stmt = next(q for q in queries if "AND explicit=0" in q)
    plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN "+stmt)]
    assert any("ranked_targets" in line for line in plan)
    assert all("TEMP B-TREE" not in line for line in plan)


def test_oldest_and_due_lanes_use_partial_indexes_without_table_sort(tmp_path):
    path = tmp_path / "prior.sqlite"
    with database(path, schema=annual_queue.DDL) as db:
        db.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
        db.execute("CREATE INDEX ranked_targets ON targets(state,explicit DESC,priority DESC,due,id)")
    annual_fair.prepare_retries(path)
    annual_fair.prepare_retries(path)
    with database(path) as db:
        for slot, index in ((1, "trusted_first"), (2, "trusted_retry")):
            queries = []
            db.set_trace_callback(queries.append)
            annual_fair.ready(SimpleNamespace(clock=lambda:100, _trusted_turn=3, _trusted_round=slot), db, 1)
            stmt = next(q for q in queries if "AND explicit=0" in q)
            plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN "+stmt)]
            assert any(index in line for line in plan)
            assert all("TEMP B-TREE" not in line for line in plan)
