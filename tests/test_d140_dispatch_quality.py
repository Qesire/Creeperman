"""Real leases on isolated Frontier databases. No provider or ledger access."""
from d140_support import Fleet, cdx
from test_d140_publication import enabled
from test_d140_potential import activate
from test_d140_source_price import attempt, baseline, refresh, read

from creeperman.d140 import potential, source_tree
from creeperman.d140.common import database


def regular(f, count=20):
    return [f.enqueue(cdx(f"regular-{i}.org"), name=f"geocities-{i}", output=16384) for i in range(count)]


def test_existing_backlog_wins_same_refresh_and_survives_policy_rollback(tmp_path):
    f = enabled(Fleet(tmp_path))
    old = f.enqueue(cdx("fresh.org"), name="pandora", priority=1)
    with database(f.central.path, write=True) as db:
        attempt(db, old, "before_activation")
        baseline(db, "before_activation")
    activate(f)
    new = f.enqueue(cdx("tired.org"), name="geocities", priority=90)
    with database(f.central.path, write=True) as db:
        attempt(db, new, "failed", state="terminal", requests=8)
    stats = refresh(f)
    assert stats["slots"] == {"scanned": 2, "installed": 1}
    assert read(f.central.path, old)[0] == "dated"
    activate(f, "learn")
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["task_id"] == new
    f.now += 61
    activate(f)
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["task_id"] == old
    assert not refresh(f)["slots"]["installed"]


def test_missing_slot_migration_is_bounded_and_survives_late_activation(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    regular(f, 70)
    activate(f)
    first = refresh(f)
    assert first["slots"] == {"scanned": 64, "installed": 64}
    assert refresh(f)["slots"] == {"scanned": 6, "installed": 6}
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM source_slots").fetchone()[0] == 70
    activate(f, "off")
    late = f.enqueue(cdx("catchup.org"), name="late")
    activate(f, "rank")
    price = potential.rating

    def disable(*args):
        # Scoring and classification do not hold a Frontier writer.
        activate(f, "off")
        return price(*args)

    monkeypatch.setattr(potential, "rating", disable)
    assert refresh(f)["slots"]["deferred"] == 1
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM source_slots WHERE task=?", (late,)).fetchone()
    monkeypatch.setattr(potential, "rating", price)
    activate(f, "rank")
    assert refresh(f)["slots"]["installed"] == 1


def test_rotation_uses_committed_grants_only_and_honors_eligibility_priority(tmp_path):
    f = enabled(Fleet(tmp_path))
    activate(f)
    fast = regular(f)
    # Same contract, different groups. The oldest two cannot run on this node.
    f.enqueue(cdx("offline.org"), name="offline", node_id="peer", output=16384)
    f.enqueue(cdx("later.org"), name="later", not_before=f.now+30, output=16384)
    f.enqueue(cdx("known.org"), name="deferred", online=True, output=16384)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (f.now+20,))
    f.enqueue(cdx("low.org"), name="pandora-1", priority=1, output=16384)
    chosen = f.enqueue(cdx("high.org"), name="pandora-2", priority=99, output=16384)
    other = f.enqueue(cdx("other.org"), name="dmoz-3", output=16384)
    body = f.claim(limit=7)
    first = f.central.claim_batch("w", body)
    assert [task["task_id"] for task in first["tasks"]] == fast[:7]
    assert f.central.claim_batch("w", body) == first
    assert not f.central.claim_batch("w", f.claim(limit=0))["tasks"]
    assert not f.central.claim_batch("w", dict(f.claim(), available_outbox_bytes=1))["tasks"]
    # A different worker does not spend w's probe and a restart keeps it.
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"][0]["task_id"] == fast[7]
    enabled(f)
    assert f.central.claim_batch("w", f.claim())["tasks"][0]["task_id"] == chosen
    second = f.central.claim_batch("w", f.claim(limit=8))
    assert [task["task_id"] for task in second["tasks"]] == fast[8:15] + [other]
    with database(f.central.path) as db:
        assert dict(db.execute("SELECT node,grants FROM source_turns")) == {"w": 16,"peer": 1}
        assert not db.execute("""SELECT 1 FROM source_arms a LEFT JOIN source_rotation r ON r.arm=a.id
                                 WHERE (a.waiting>0)<>(r.arm IS NOT NULL)""").fetchone()


def test_repeated_dense_baseline_hits_do_not_decay_into_losing_to_a_weaker_arm():
    leaf = source_tree.classify(dict(provider="ia", format="cdxj", source_url="https://example.org/a"))
    def score(n, hits):
        return potential.rating(leaf, dict(attempts=n, complete=n, seconds=n, screened=n,
                                           dated_novel=n*hits))[0]
    assert score(300, 32) > score(12, 4)
    assert score(300, 32) > score(300, 4) > score(300, 0)


def test_print_reclassification_only_moves_stale_ready_projection(tmp_path):
    from dataclasses import replace
    from creeperman.d140.common import decode
    from creeperman.d140.frontier import Frontier
    from d140_support import KIND

    f = Fleet(tmp_path)
    f.central = Frontier(tmp_path / "print", workers=f.central.workers, consumer_id="pc",
                         data_kind=KIND, providers={"print": f.central.providers["provider"]},
                         clock=f.clock, publisher=dict(reserve_bytes=0))
    source = f.source(cdx("fresh.org"))
    source.update(source_id="pastinter-page-archive", source_url="https://dir.pastinter.net/search?"
                  "search_text=163&si_title=on&si_url=on&si_desc=on&lot_lot_1234=on&page=3")
    from relevance_fixtures import target_task
    del source["source_semantics"]
    source = target_task(source)
    task = f.central.enqueue(source, provider="print", contract="fixture", transport="retained",
                             output_max_bytes=16384)["task_id"]
    activate(f)
    with database(f.central.path, write=True) as db:
        row, leaf = next(potential.unindexed(db, 1))
        assert potential.install(db, [(row, replace(leaf, subset="stale"))]) == 1
        old = db.execute("SELECT description FROM tasks WHERE task_id=?", (task,)).fetchone()[0]
    assert refresh(f)["slots"]["installed"] == 1
    assert not refresh(f)["slots"]["installed"]
    with database(f.central.path) as db:
        assert db.execute("SELECT description FROM tasks WHERE task_id=?", (task,)).fetchone()[0] == old
        assert db.execute("SELECT leaf FROM source_arms").fetchone()[0] == source_tree.classify(decode(old)).key
        assert db.execute("SELECT count(*) FROM source_rotation").fetchone()[0] == 1


def test_recent_screened_reports_follow_grant_order_not_backfill_or_delayed_arrival(tmp_path):
    from test_d140_source_price import fixture
    f, task, _ = fixture(tmp_path)
    with database(f.central.path, write=True) as db:
        attempt(db, task, "pending", state=None)
        for i in range(12):
            name = f"scheduled-{i}"
            attempt(db, task, name)
            baseline(db, name)
            db.execute("UPDATE baseline_reports SET novel_vs_b_count=? WHERE attempt_id=?", (i, name))
        attempt(db, task, "ineligible")
        baseline(db, "ineligible", eligible=0)
    for _ in range(5):
        refresh(f, limit=3)
    facts = read(f.central.path, task)[1]["facts"]
    assert facts["recent_screened"] == 8 and facts["recent_dated_novel"] == sum(range(4, 12))
    assert facts["screened"] == 12 and facts["dated_novel"] == sum(range(12))
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE attempts SET reported=10002,outcome='complete' WHERE attempt_id='pending'")
        baseline(db, "pending")
    f.now += 3
    refresh(f)
    facts = read(f.central.path, task)[1]["facts"]
    assert facts["screened"] == 13 and facts["recent_dated_novel"] == sum(range(4, 12))
    assert refresh(f)["updated"] == 0
    with database(f.root/"price.sqlite") as db:
        assert db.execute("SELECT count(*) FROM recent_screened").fetchone()[0] == 8
    f.now += 86400
    refresh(f)
    assert not read(f.central.path, task)[1]["facts"]
    with database(f.root/"price.sqlite") as db:
        assert db.execute("SELECT count(*) FROM recent_screened").fetchone()[0] == 0


def test_reversal_changes_priority_without_replacing_all_day_evidence():
    leaf = source_tree.classify(dict(provider="ia", format="cdxj", source_url="https://example.org/b"))
    all_day = dict(attempts=64, complete=64, seconds=64, screened=64, dated_novel=64*20)
    def score(n):
        return potential.rating(leaf, dict(all_day, recent_screened=8, recent_dated_novel=n*8))[0]
    assert score(20) == potential.rating(leaf, all_day)[0]
    assert score(32) > score(20) > score(4) > score(0)
