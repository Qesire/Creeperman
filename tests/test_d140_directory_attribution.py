"""Separate independent search conversions from inventory and unlinked same-site work."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import sqlite3

import pytest

from creeperman.d140.common import database, fingerprint, wire
from creeperman.d140.directory_attribution import attribute, summarize


def query(tag="serial", start=1, **kwargs):
    return dict(strategy=tag, start=start, at=start+1, elapsed_s=1, **kwargs)


def route(url, name="journal", **kwargs):
    return dict(url=url, provider=name, **kwargs)


def approval(at, *rows):
    return dict(at=at, approved=list(rows))


def test_real_frontier_admission_requires_the_paid_parent_and_completed_receipt(tmp_path):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed as feed
    from d140_support import responses
    from test_d140_directory_feed import EDUCATION, RULES, setup

    hub, worker, _ = setup(tmp_path)
    at = hub.clock()
    page = feed.INDEXES["education"]
    owner = feed.Feed(hub, tmp_path/"feed", acquire=True, max_pending=1, providers={"education": "education"},
                      opener=responses(RULES, (200, {}, EDUCATION)))
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"] == {"education": 1}
    with database(hub.path) as db:
        task, enqueued = db.execute("SELECT task_id,enqueued FROM tasks").fetchone()
        edge = dict(provider="education", task_id=task, index_url=page, index_sha256=sha256(EDUCATION).hexdigest())

        def count(children, registered=at):
            result = attribute(db, [query(start=at-2)], [approval(registered, route(page, "education", search=0))],
                               initial=[], children=children, now=hub.clock(), maturity_s=0)
            return result["strategy"]["serial"]["objects"]

        assert count([edge]) == 0
        worker.opener = responses(RULES, (200, {}, b"<html>Historical websites</html>"))
        try:
            assert worker.tick()["state"] == "complete"
        finally:
            worker.close()
        assert count([]) == count([dict(edge, index_sha256="a"*64)]) == 0
        assert count([dict(edge, index_url=page+"2")]) == count([dict(edge, provider="lsm")]) == 0
        assert count([edge], enqueued) == 0  # the parent was already paid
        assert count([edge, edge]) == 1


@pytest.fixture
def journal():
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE tasks(task_id,attempt_id,provider,description,enqueued,state,recovery_of);
        CREATE TABLE attempts(task_id,attempt_id,issued,reported,expires,outcome,unknown,late,requests);
        CREATE TABLE document_receipts(task_id,attempt_id,binding,bytes);
        CREATE TABLE discovery_attempts(attempt_id,lane,provider,url_sha256,issued,reported,expires,reason,cost);
        CREATE TABLE discovery_responses(attempt_id,sha256,bytes);
    """)
    yield db
    db.close()


def deliver(db, url, name="journal", *, start=10, task="task", attempt="attempt"):
    description = wire(dict(source_url=url, contract="directory-datedarchive-v1"))
    db.execute("INSERT INTO tasks VALUES(?,NULL,?,?,?,'PRODUCED',NULL)", (task, name, description, start))
    db.execute("INSERT INTO attempts VALUES(?,?,?,?,100,'complete',0,0,1)", (task, attempt, start+1, start+2))
    db.execute("INSERT INTO document_receipts VALUES(?,?,?,120)", (task, attempt, wire(dict(url=url))))


def page(db, name, url, t):
    db.execute("INSERT INTO discovery_attempts VALUES(?,'pages','journal',?,?,?,50,'directory_index_received',?)",
               (name, fingerprint(url), t, t+1, wire(dict(unknown=False, requests=1))))
    db.execute("INSERT INTO discovery_responses VALUES(?,?,55)", (name, name*64))


def test_only_fresh_search_groups_and_their_own_routes_receive_credit(journal):
    searches = [query("review", delivery_s=3), query("serial", start=2)]
    actions = [approval(4, route("known", "old", search=0), route("manual", "other"),
                        route("unpaid", search=0), route("confirmed", search=0)),
               dict(at=5, host_only=[dict(provider="host")]),
               approval(6, route("also-manual"), route("sibling", search=1),
                        route("new", "other", search=1), route("promoted", "host", search=1))]
    for i, row in enumerate((*actions[0]["approved"], *actions[2]["approved"])):
        deliver(journal, row["url"], row["provider"], task=str(i), attempt=str(i),
                start=2 if row["url"] == "unpaid" else 10)
    deliver(journal, "confirmed", task="repeated", attempt="again", start=12)
    deliver(journal, "another")
    first = attribute(journal, searches, actions[::-1], initial=["old"], now=50)
    assert first["strategy"]["review"]["objects"] == first["strategy"]["review"]["supplied"] == 1
    assert first["strategy"]["serial"]["tested"] == 0
    assert first["searches"][0]["delivery_s"] == 3
    assert first["searches"][0]["attribution"]["delivery_s"] == first["maturity_s"] == 11
    assert "attribution" not in searches[0]
    assert first == attribute(journal, first["searches"], actions, initial=["old"], now=50)


def test_restricted_search_receipts_never_count_an_unrelated_task(journal):
    deliver(journal,"2020",task="other",attempt="ignored")
    deliver(journal,"1998",task="verified",attempt="target")
    actions = [approval(3,route("2020",search=0),route("1998",search=0))]
    def observed(tasks):
        return attribute(journal,[query()],actions,initial=[],now=40,direct_tasks=tasks
                         )["searches"][0]["attribution"]["providers"]["journal"]["objects"]
    assert observed([])==0 and observed(["verified","verified"])==1
    assert observed(["verified","other"])==2
    journal.execute("UPDATE attempts SET late=1 WHERE attempt_id='target'")
    assert observed(["verified"])==0


def test_paid_calendar_children_require_causal_chain_and_exact_receipt(journal):
    page(journal, "a", "root", 4)
    page(journal, "b", "month", 7)
    actions = [approval(3, route("root", search=0)),
               approval(9, route("issue", index_url="month", index_sha256="b"*64)),
               approval(10, route("manual"))]
    deliver(journal, "issue")
    deliver(journal, "second", task="s", attempt="s")
    deliver(journal, "manual", task="m", attempt="m")
    child = dict(provider="journal", index_url="month", index_sha256="b"*64)
    parent = route("month", index_url="root", index_sha256="a"*64)
    edges = [dict(child, task_id="s"), dict(child, task_id="m"), parent]

    def check(rows):
        result = attribute(journal, [query()], actions, initial=[], now=40, children=rows)
        return result["strategy"]["serial"]["objects"]

    assert check(edges) == check([*edges, *edges]) == 2
    assert check(edges[:2]) == 0
    journal.execute("UPDATE discovery_attempts SET issued=3,reported=4 WHERE attempt_id='b'")
    assert check(edges) == 0


@pytest.mark.parametrize("change", [
    "UPDATE attempts SET outcome='blocked'", "UPDATE attempts SET late=1",
    "UPDATE attempts SET unknown=1", "UPDATE attempts SET requests=0",
    "UPDATE attempts SET reported=expires", "UPDATE attempts SET issued=9",
    "UPDATE tasks SET recovery_of='prior'", "UPDATE tasks SET state='LEASED'",
    "DELETE FROM document_receipts", "UPDATE document_receipts SET task_id='peer'",
    "UPDATE document_receipts SET attempt_id='earlier'",
    """UPDATE document_receipts SET binding='{"url":"different"}'""",
])
def test_invalid_or_missing_receipt_never_counts(journal, change):
    deliver(journal, "issue")
    journal.execute(change)
    result = attribute(journal, [query()], [approval(4, route("issue", search=0))], initial=[], now=50)
    assert result["strategy"]["serial"]["objects"] == 0


def test_delayed_feedback_treats_success_and_miss_identically_until_mature(journal):
    searches = [query("review", delivery_s=30), query(start=5), query(start=6)]
    deliver(journal, "issue")
    actions = [approval(8, route("issue", search=1))]
    result = attribute(journal, searches, actions, initial=[], now=33)
    assert result["strategy"]["serial"] == dict(mature=0, pending=2, objects=0, supplied=0, tested=0, score=.5)
    result = attribute(journal, searches, actions, initial=[], now=36)
    assert result["strategy"]["serial"] == dict(mature=2, pending=0, objects=1, supplied=1, tested=1, score=.5)
    assert result["strategy"]["review"]["score"] < .5


def test_one_service_gets_diminishing_returns_and_cannot_count_twice():
    one = dict(objects=1, delivery_s=20)
    values = [dict(strategy="directory", attribution=dict(mature=True, providers={"a": one, "b": one})),
              dict(strategy="review", attribution=dict(mature=True, providers={"c": dict(one, objects=2)}))]
    totals = summarize(values)
    assert totals["directory"]["score"] > totals["review"]["score"]
    assert summarize([query()]) == {}
    with pytest.raises(ValueError, match="duplicate"):
        summarize([*values, values[0]])


def test_later_manual_approval_does_not_change_a_verified_earlier_admission(journal):
    page(journal, "a", "root", 4)
    deliver(journal, "issue")
    actions = [approval(3, route("root", search=0)), approval(15, route("issue"))]
    edge = dict(provider="journal", task_id="task", index_url="root", index_sha256="a"*64)
    for now in (14, 20):
        current = attribute(journal, [query()], actions, initial=[], now=now, children=[edge])
        assert current["strategy"]["serial"]["objects"] == 1


def test_bad_approval_cannot_change_search_ownership(journal):
    for bad in (-1, 1, False):
        with pytest.raises(ValueError):
            attribute(journal, [query()], [approval(4, route("root", search=bad))], initial=[], now=10)
    with pytest.raises(ValueError):
        attribute(journal, [query()], [approval(1, route("root", search=0))], initial=[], now=10)
    with pytest.raises(ValueError):
        attribute(journal, [query()], [], initial=[], now=1)


def test_independent_supply_overrides_old_volume_and_replays_recent_allocation():
    from creeperman.d140.directory_search import choose
    forecast = dict(independent_needed=1, strategy={"serial": {"score": .99}, "directory": {"score": .1}})
    history = []
    for i in range(10):
        for tag in ("serial", "review", "directory"):
            providers = {} if tag != "directory" else {"new"+str(i): dict(objects=3, delivery_s=54)}
            history.append(dict(query=str(len(history)), strategy=tag, elapsed_s=.1,
                                attribution=dict(mature=True, providers=providers)))
    plan = choose(forecast, history)
    assert plan["strategy"] == "directory"
    assert plan["attribution"]["directory"]["objects"] == 30
    assert plan["replacement_p90_s"] == 54
    assert plan["recent"] == {"serial": 2, "directory": 2, "review": 2}
    assert choose(dict(forecast_rate_s=1, fallback_capacity=53), history)["reason"] == "search_latency"
    assert choose(dict(forecast_rate_s=1, fallback_capacity=54), history) is None
    # An influx of newer requests can't take early credit for the new service.
    for row in history:
        row["attribution"]["mature"] = False
    assert choose(forecast, history)["strategy"] == "serial"


def test_planner_invalid_attribution_does_not_issue_a_search(tmp_path):
    from creeperman.d140.directory_search import Planner
    from creeperman.d140.common import save
    planner = Planner(tmp_path)
    save(planner.history, {"searches": [dict(query="q", strategy="review", elapsed_s=1,
                                               attribution={"mature": True, "providers": []})]})
    assert planner.publish(dict(independent_needed=1)) == {"state": "invalid_history"}


def test_record_is_atomic_idempotent_and_retains_paid_ancestry(journal):
    from types import SimpleNamespace
    from creeperman.d140.directory_attribution import record, admissions
    root, monthly, url = "root", "calendar", "issue"
    index = SimpleNamespace(url=monthly)
    witnesses = {"learned-"+fingerprint(monthly): dict(url=monthly, parent=root, index_sha256="a"*64)}
    pair = dict(index=monthly, index_sha256="b"*64), dict(created=["task"])
    journal.execute("BEGIN")
    record(journal, "journal", index, witnesses, [pair])
    assert len(list(admissions(journal))) == 2
    journal.rollback()
    assert not list(admissions(journal))
    page(journal, "a", root, 4)
    page(journal, "b", monthly, 7)
    deliver(journal, url)
    for _ in range(2):
        record(journal, "journal", index, witnesses, [pair])
    assert len(list(admissions(journal))) == 2
    result = attribute(journal, [query()], [approval(3, route(root, search=0))],
                       initial=[], now=55, children=admissions(journal))
    assert result["strategy"]["serial"]["objects"] == 1


def test_refresh_checks_original_cards_and_rejects_changed_approval(journal, tmp_path):
    from creeperman.d140.directory_feedback import refresh
    from creeperman.d140.common import save, decode
    db, cards, actions, history = tmp_path/"db", tmp_path, tmp_path/"actions", tmp_path/"history"
    deliver(journal, "url")
    journal.commit()
    with sqlite3.connect(db) as dest:
        journal.backup(dest)
    card = cards/"0000.json"
    plan = dict(query="term", strategy="serial", completed=0, started_at=1)
    save(card, dict(plan=plan, results=[dict(url="url")]))
    row = query(query="term", count=1, sha256=sha256(card.read_bytes()).hexdigest())
    save(history, dict(searches=[row]))
    actions.write_bytes(wire(approval(3, route("url", search=0, card=0))))
    assert refresh(db, history, actions, cards, initial=[], now=30)["strategy"]["serial"]["objects"] == 1
    before = history.read_bytes()
    result = decode(before)["searches"][0]["attribution"]
    assert result["providers"]["journal"]["objects"] == 1
    assert result["mature_at"] == 12
    assert refresh(db, history, actions, cards, initial=[], now=31)["searches"] == decode(before)["searches"]
    assert history.read_bytes() == before
    actions.write_bytes(wire(approval(3, route("other", search=0, card=0))))
    with pytest.raises(ValueError, match="URL mismatch"):
        refresh(db, history, actions, cards, initial=[], now=31)
    card.write_bytes(b"{}")
    with pytest.raises(ValueError, match="digest mismatch"):
        refresh(db, history, actions, cards, initial=[], now=32)
    assert history.read_bytes() == before


def test_late_replacement_cannot_demote_or_postpone_an_earlier_cohort(journal):
    rows = [query("serial"), query("review", 4), query("directory", 2500), query("directory", 4000)]
    actions = [approval(10, route("early", search=0), route("slow", "weekly", search=1))]
    deliver(journal, "early", start=2037)
    deliver(journal, "slow", "weekly", task="slow", attempt="slow", start=5514)
    journal.execute("UPDATE attempts SET expires=9000")
    first = attribute(journal, rows, actions, initial=[], now=5000)
    assert first["maturity_s"] == 2038
    assert first["strategy"]["directory"]["mature"] == 1
    assert first["strategy"]["review"]["objects"] == 0

    # The second provider's first receipt arrives 5512 s after the search.
    # It updates credit and future deadlines, not existing deadlines.
    inherited = first["searches"] + [query("directory", 5517)]
    second = attribute(journal, inherited, actions, initial=[], now=5518)
    assert second["maturity_s"] == 5512
    assert second["strategy"]["review"]["objects"] == 1
    assert second["strategy"]["directory"]["mature"] == 1
    observed = [r["attribution"] for r in second["searches"]]
    assert [r["mature_at"] for r in observed] == [2039, 2042, 4538, 6038, 11029]
    assert [r["mature"] for r in observed] == [True, True, True, False, False]
    assert second == attribute(journal, second["searches"], actions, initial=[], now=5518)
    third = attribute(journal, second["searches"], actions, initial=[], now=6038)
    assert third["strategy"]["directory"]["mature"] == 2
    assert first["searches"][1]["attribution"]["delivery_s"] is None


def test_fast_api_only_defers_the_decision_until_an_actual_delivery(journal):
    rows = [query(), query("review", 8)]
    actions = [approval(3, route("issue", search=0))]
    deliver(journal, "issue")
    cold = attribute(journal, rows, actions, initial=[], now=11)
    assert all(not r["attribution"]["mature"] and "mature_at" not in r["attribution"]
               for r in cold["searches"])
    warm = attribute(journal, cold["searches"], actions, initial=[], now=12)
    assert warm["maturity_s"] == 11
    assert warm["strategy"]["serial"]["objects"] == 1
    assert warm["strategy"]["review"]["pending"] == 1
    assert warm["searches"][1]["attribution"]["mature_at"] == 19
    # Do not lock credit to the deadline. Current receipts remain mandatory.
    journal.execute("DELETE FROM document_receipts")
    missing = attribute(journal, warm["searches"], actions, initial=[], now=19)
    assert missing["strategy"]["serial"]["mature"] == 1
    assert missing["strategy"]["serial"]["objects"] == 0
    assert missing["strategy"]["review"]["mature"] == 1


def test_maturity_clock_stays_with_the_exact_search_and_result_card(journal):
    row = query(query="issue", count=2, sha256="b"*64)
    first = attribute(journal, [row], [], initial=[], now=20, maturity_s=6)
    saved, = first["searches"]
    assert saved["attribution"]["mature_at"] == 7
    unchanged = attribute(journal, [dict(saved, delivery_s=18, provider="weekly")], [], initial=[], now=21)
    assert unchanged["searches"][0]["attribution"]["mature_at"] == 7
    for change in (dict(query="other"), dict(strategy="review"), dict(start=0),
                   dict(at=3), dict(count=1), dict(sha256="a"*64)):
        new = attribute(journal, [dict(saved, **change)], [], initial=[], now=21, maturity_s=40)
        assert not new["searches"][0]["attribution"]["mature"]
    with pytest.raises(ValueError, match="regressed"):
        attribute(journal, [saved], [], initial=[], now=6)
    modified = dict(saved, attribution=dict(saved["attribution"], mature_at=3))
    reset = attribute(journal, [modified], [], initial=[], now=21, maturity_s=40)
    assert not reset["searches"][0]["attribution"]["mature"]
    with pytest.raises(ValueError, match="invalid search attribution"):
        attribute(journal, [dict(row, attribution=[])], [], initial=[], now=21)


def test_migration_preserves_informed_legacy_misses_but_not_api_only_clocks(journal):
    actions = [approval(3, route("issue", search=0))]
    deliver(journal, "issue")
    first = attribute(journal, [query(), query("review", 8)], actions, initial=[], now=20)
    old = first["searches"]
    for item in old:
        item["attribution"].pop("mature_at")
        item["attribution"].pop("maturity_key")
    assert all(r["attribution"]["mature"] for r in old)
    # Older journals persisted the mature bit but no per-search deadline.
    old[0]["delivery_s"] = 22
    migrated = attribute(journal, old, actions, initial=[], now=24)
    assert migrated["strategy"]["review"]["mature"] == 1
    assert migrated["searches"][1]["attribution"]["mature_at"] == 24
    again = attribute(journal, migrated["searches"], actions, initial=[], now=25)
    assert again["searches"] == migrated["searches"]
    cold = attribute(journal, old[1:], [], initial=[], now=25)
    assert cold["strategy"]["review"]["pending"] == 1
    assert "mature_at" not in cold["searches"][0]["attribution"]


def test_explicit_maturity_does_not_precede_a_search_result(journal):
    result = attribute(journal, [query()], [], initial=[], now=2, maturity_s=0)
    assert result["strategy"]["serial"]["mature"] == 1
    assert result["searches"][0]["attribution"]["mature_at"] == 2


def test_pending_wins_cover_all_pending_trials_and_only_one_per_fresh_group():
    from creeperman.d140.directory_search import choose
    from math import ceil, sqrt
    history = []
    def add(tag, mature, providers):
        history.append(dict(query=str(len(history)), strategy=tag, elapsed_s=0.4,
                            attribution=dict(mature=mature, providers=providers)))
    for _ in range(3):
        for tag in ("directory", "review", "serial"):
            add(tag, True, {})
    for i in range(3):
        add("directory", False, {"g"+str(i):dict(objects=1, delivery_s=10)})
        add("review", False, {"single":dict(objects=5000, delivery_s=1)} if i == 0 else {})
        add("serial", False, {})
    plan = choose(dict(independent_needed=1), history)
    assert plan["pending_first"] == dict(directory=3, review=1, serial=0)
    assert plan["pending_lower"] == dict(directory=.5, review=.25, serial=.125)
    assert plan["strategy"] == "directory"
    assert plan["weights"]["serial"] == pytest.approx(.2 + 1/ceil(sqrt(len(history))))
    assert plan["attribution"]["review"]["objects"] == 0
    history[9]["attribution"]["providers"].clear()
    replay = choose(dict(independent_needed=1), history)
    assert replay["pending_lower"]["directory"] == .375
