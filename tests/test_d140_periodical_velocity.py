"""Offline D112 web-yield probes, continuation speeds and original page custody."""
from __future__ import annotations

from hashlib import sha256

from creeperman.d140 import periodical, periodical_recovery as recovery, periodical_velocity as velocity
from creeperman.d140 import series_yield
from creeperman.d140.common import bind, database, decode, save, wire
from d140_periodical_support import document, page
from test_d140_periodical import KIND, emitted, setup
from test_d140_periodical_balance import DEEP, INNER, empty, ordinary
from test_d140_periodical_capacity import boundary, record


def signals(root, events, closed=()):
    # The old cursor is an aggregate. No claim of real production outcomes.
    owner = "a"*64
    folder = root/"series"
    folder.mkdir()
    data = dict(schema="d140.windows.series.v1", data_kind=KIND, cursor=5000, prior=0,
                years={"recorded": {"1996": 5000}},
                history={name: dict(attempts=n, url_editions=web) for name, n, web in events})
    raw = wire(data)
    pin = sha256(raw).hexdigest()
    (folder/f"series-{pin}.json").write_bytes(raw)
    save(folder/"series-input.json", dict(authority=owner, data_kind=KIND, sha256=pin, size=len(raw)))
    feedback = folder/"periodical-live.json"
    save(feedback, dict(schema="d140.series.feedback.v1", authority=owner, prior=pin,
                        data_kind=KIND, data={}, at=9900))
    with database(folder/"series.sqlite", schema=series_yield.SCHEMA, write=True) as db:
        bind(db, "d140.series.v1", [KIND, owner])
        db.execute("UPDATE progress SET last=51 WHERE id=1")
        db.executemany("INSERT INTO series_history VALUES(?,?,?,?,?)", closed)
    return feedback


def pick(p, db, feedback, *, route=None, interval=64, annual=None, stock=None):
    return recovery.choose(p, db, route or ordinary(p), interval=interval, live={}, hints=[],
                           stock=stock or {}, annual=annual or {}, feedback=feedback, kind=KIND)


def priced(db, p, name, added, elapsed, *, n=1, total=5750, topic="refill69-"):
    expr = f'year:1997 AND collection:"{name}"'
    row = record(db, p, expr, found=total, added=added, n=n, topic=topic+name)
    db.execute("UPDATE searches SET elapsed=? WHERE id=?", (elapsed, row))
    return row


def test_verified_history_only_and_no_free_text_or_empty_groups(tmp_path):
    feed = signals(tmp_path, [("news", 50, 20), ("large", 5000, 0), ("archive OR bad", 30, 19),
                              ("arxiv", 900, 600), ("forbidden", 400, 0)],
                   [("club", 1998, 5, 4, 3), ("club", 2000, 1, 0, 0)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        empty(db, p)
        expected, before_boundary = pick(p, db, feed)
        assert before_boundary["metric"] == "measured_web_supply"
        assert before_boundary["boundary_search"] is None
        boundary(db, p, expr=DEEP)
        assert pick(p, db, feed, interval=0) == (ordinary(p), None)
        before = db.total_changes
        choice, trace = pick(p, db, feed)
        assert choice == expected
        assert pick(p, db, feed) == (choice, trace) and db.total_changes == before
        assert choice[0].startswith(velocity.PREFIX)
        assert trace["metric"] == "measured_web_supply"
        facts = trace["velocity"]
        assert set(facts["members"]) == {"news", "club"}
        assert facts["closed_through"] == 51 and facts["dry"]["collection"] == "microfiche"
        assert not set(facts) & {"host_years", "eed", "net_annual", "net_units"}
        expected = next(p.focus("ranked", {facts["members"][0]: 2, facts["members"][1]: 1}, set()))
        assert p.parse(choice[1]) == expected[1:]
        assert velocity.load(feed, KIND).closed["club"] == (6, 3)
        assert velocity.load(feed, "recorded") is None
        prior = feed.parent/("series-"+facts["prior"]+".json")
        prior.write_bytes(b"x"*prior.stat().st_size)
        assert pick(p, db, feed) == (ordinary(p), None)


def test_dry_nested_collection_cannot_return_as_a_whole_group_alias(tmp_path):
    feed = signals(tmp_path, [("microfiche", 1000, 900), ("fresh", 10, 1)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        empty(db, p)
        choice, trace = pick(p, db, feed)
        facts = trace["velocity"]
        assert facts["dry"]["collection"] == "microfiche"
        assert facts["members"] == ["fresh"]
        assert "microfiche" not in p.parse(choice[1])[0]


def test_projection_cache_cannot_cross_authority(tmp_path):
    feed = signals(tmp_path, [("science", 8, 5)], [("society", 1998, 2, 2, 1)])
    assert "society" in velocity.load(feed, KIND).closed
    with database(feed.parent/"series.sqlite", write=True) as db:
        db.execute("UPDATE identity SET value=?", (wire([KIND,"b"*64]),))
    assert velocity.load(feed, KIND) is None


def test_rank_by_actual_new_issues_per_second_and_discount_small_tail(tmp_path):
    feed = signals(tmp_path, [("slow", 100, 20), ("fast", 100, 20), ("tail", 100, 20)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        priced(db, p, "slow", 1700, 40)
        fast = priced(db, p, "fast", 400, 2)
        priced(db, p, "tail", 1900, 0.5, total=2501)
        empty(db, p)
        choice, trace = pick(p, db, feed)
        details = trace["velocity"]
        assert details["parent"] == fast and details["mode"] == "follow"
        assert details["trend"] == dict(pages=1, last=fast, added=400, elapsed=2, per_second=200)
        assert p.parse(choice[1]) == (p.CONSTRAINT+'year:1997 AND collection:"fast"', 2)
        # A partially written or failed spelling is still owned by D112.
        record(db, p, "year:1997 AND collection:(fast)", n=2, state="OSError", added=0)
        assert pick(p, db, feed)[1]["velocity"]["series"] == "slow"
        priced(db, p, "slow", 0, 2, n=2)
        assert pick(p, db, feed)[1]["velocity"]["series"] == "tail"


def test_more_recent_paid_measurements_have_more_weight_and_no_rate_is_fabricated():
    hot = dict(id=2, elapsed=1, added=9)
    cold = dict(id=1, elapsed=1, added=0)
    assert velocity._trend([hot, cold]) == velocity._trend([cold, hot])
    assert velocity._trend([hot, cold])["per_second"] == 6.75
    assert velocity._trend([dict(hot, id=0), cold])["per_second"] == 2.25
    assert velocity._trend([dict(hot, elapsed=0), dict(cold, elapsed=None)]) is None


def test_signed_probe_is_never_recombined_after_an_attempt(tmp_path):
    feed = signals(tmp_path, [(f"club-{i}", 25, 12) for i in range(19)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        empty(db, p)
        first, trace = pick(p, db, feed)
        names = trace["velocity"]["members"]
        assert len(names) == 16
        q = p.parse(first[1])[0]
        record(db, p, q[len(p.CONSTRAINT):], topic=first[0], state="OSError", added=0)
        second, trace = pick(p, db, feed, stock={names[0]: 1500})
        assert len(trace["velocity"]["members"]) == 3
        assert not set(names).intersection(trace["velocity"]["members"])
        assert first != second


def test_unknown_year_is_a_search_filter_only_and_completed_groups_stay_closed(tmp_path):
    feed = signals(tmp_path, [("ready", 60, 42), ("done", 70, 67), ("narrow", 20, 7)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, 'collection:("done" OR "already")', added=2, found=4)
        record(db, p, 'year:2001 AND collection:("ready" OR "narrow")', added=0, found=30)
        record(db, p, "year:2000 AND collection:narrow", state="OSError", added=0)
        empty(db, p)
        choice, trace = pick(p, db, feed)
        assert trace["velocity"]["members"] == ["ready"]
        assert p.parse(choice[1]) == (p.CONSTRAINT+'year:2000 AND collection:("ready")', 1)
        assert all(1996 <= y <= 2001 for _, y in recovery._direct(p.parse(choice[1])[0][len(p.CONSTRAINT):]))
        tested = record(db, p, INNER, n=2, added=0, state="OSError")
        assert tested and pick(p, db, feed) == (ordinary(p), None)


def test_positive_page_returns_to_native_and_real_feedback_only_counts_reported_series(tmp_path):
    feed = signals(tmp_path, [("west", 10, 2), ("east", 10, 2)])
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        i = record(db, p, "title:articles", found=290, added=250)
        db.execute("UPDATE searches SET diagnostics=?,elapsed=2 WHERE id=?",
                   (wire(dict(top=[["east",31]])), i))
        empty(db, p)
        _, trace = pick(p, db, feed)
        facts = trace["velocity"]
        assert facts["series"] == "east" and facts["evidence"]["trend"]["added"] == 31
        assert facts["evidence"]["trend"]["basis"] == "named_issues"
        record(db, p, 'year:1996 AND collection:microfiche', added=7, found=10)
        assert pick(p, db, feed) == (ordinary(p), None)


def test_real_producer_refusal_recovery_and_partial_feed_never_repeat_paid_url(tmp_path):
    feed = signals(tmp_path, [("webclub", 400, 310)])
    owner, args, _ = setup(tmp_path, recovery_interval=64, feedback=feed)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        empty(db, p)
    p.choose69 = lambda *_: ordinary(p)
    refused = []
    assert owner.tick(lambda link: refused.append(link), demand=1)["state"] == "provider_wait"
    calls = []

    def grant(link):
        calls.append(link)
        return page(document("one"), document("two"))

    grant.receipt = dict(attempt_id="velocity-grant", requests=2, last_status=200, unknown=False)
    first = owner.tick(grant, demand=1)
    assert first["diagnostics"]["recovery"]["metric"] == "measured_web_supply"
    again = periodical.Producer(**args)
    second = again.tick(grant, demand=8)
    assert first["remaining"] == 1 and second["remaining"] == 0 and calls == refused
    assert {r["id"] for r in emitted(owner, first)+emitted(again, second)} == {"one", "two"}
    with database(again.path) as db:
        receipt = db.execute("SELECT cost FROM searches ORDER BY id DESC LIMIT 1").fetchone()
        assert decode(receipt[0]) == grant.receipt
