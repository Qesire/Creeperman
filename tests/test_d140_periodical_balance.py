"""Paid D112 admissions, empty collection windows and fresh supply. Offline only."""
from __future__ import annotations

from creeperman.d140 import periodical, periodical_balance as balance, periodical_recovery as recovery
from creeperman.d140.common import database, decode, fingerprint, wire
from d140_periodical_support import document, page
from test_d140_periodical import emitted, setup
from test_d140_periodical_capacity import boundary, record
from test_d140_periodical_recovery import DEEP


OUTER = 'date:[2000-01-01 TO 2000-03-31] AND year:2000 AND collection:"microfiche"'
INNER = 'date:[2000-01-01 TO 2000-02-15] AND year:2000 AND collection:"microfiche"'
TAX = 'year:1998 AND collection:"taxonomyarchive"'
HINT = [["taxonomyarchive", [1998, 2001, 1996, 2000, 1997, 1999], 277]]


def ordinary(p):
    return "slice-d112-window", p.url(p.CONSTRAINT + INNER, 2)


def choose(p, db, *, interval=32, stock=None, live=None, annual=None, hints=HINT, route=None):
    return recovery.choose(p, db, route or ordinary(p), interval=interval, stock=stock or {},
                           live=live or {}, annual=annual or {}, hints=hints)


def empty(db, p, expr=INNER):
    i = record(db, p, expr, found=18999, added=0, topic="slice-d112-prior")
    db.execute("UPDATE searches SET diagnostics=? WHERE id=?", (
        wire(dict(duplicates=2000, reserved=300, other_exclusions=200)), i))
    return i


def test_witnessed_yield_beats_repeated_empty_windows_and_stale_hint_stock(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        parent = empty(db, p, OUTER)
        # Scaled fixture of a family with exhausted years and missing years.
        cells = [(1997, 2397, 1578), (1999, 2646, 1571), (2000, 2595, 1536)]
        for year, found, added in cells:
            expr = f'year:{year} AND collection:"taxonomyarchive"'
            latest = record(db, p, expr, found=found, added=added)
            if found > 2500:
                record(db, p, expr, n=2, found=found, added=found-2510)
        child = empty(db, p)
        changes = db.total_changes
        route, trace = choose(p, db)
        assert db.total_changes == changes and (route, trace) == choose(p, db)
        assert route == ("refill69-taxonomyarchive", p.url(p.CONSTRAINT + TAX, 1))
        assert trace["reason"] == "dry_collection" and trace["metric"] == "witnessed_supply"
        assert trace["dry"] == dict(collection="microfiche", pages=2, first=parent, last=child,
                                    received=5000, consecutive=1, consecutive_received=2500,
                                    equal_nested_hits=[parent, child], classified=5000,
                                    duplicates=4000, reserved=600, other_exclusions=400)
        facts = trace["predicted"]
        assert facts["added"] == facts["sent"] == 4685 and facts["received"] == 7397
        assert (facts["projected_numerator"], facts["projected_denominator"]) == (4685, 3)
        assert facts["source_search"] == latest and facts["signal"] == "series_hint"
        assert facts["live_stock"] == 0 and not set(facts) & {"net_units", "eed", "net_annual"}
        assert choose(p, db, stock={"taxonomyarchive": 1562}) == (ordinary(p), None)
        assert choose(p, db, stock={"other": 1562}) == (ordinary(p), None)
        empty(db, p, OUTER.replace("03-31", "02-29"))
        assert choose(p, db, stock={"other": 1562})[0] == route
        assert choose(p, db, stock={"taxonomyarchive": 1562}) == (ordinary(p), None)
        record(db, p, INNER, n=3, added=1)
        assert choose(p, db) == (ordinary(p), None)


def test_measured_drought_is_independent_of_external_boundary_and_topic(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        empty(db, p)
        assert choose(p, db) == (ordinary(p), None)
        record(db, p, 'year:1999 AND collection:"taxonomyarchive"', found=50, added=40)
        expected, trace = choose(p, db)
        assert expected[0] == "refill69-taxonomyarchive"
        assert trace["metric"] == "witnessed_supply" and trace["boundary_search"] is None
        boundary(db, p, expr=DEEP, unknown=True)
        assert choose(p, db)[0] == expected
        boundary(db, p, expr=DEEP)
        assert choose(p, db, interval=0) == (ordinary(p), None)
        route = ("native", ordinary(p)[1])
        assert choose(p, db, route=route)[0] == expected
        assert choose(p, db, interval=1)[0] == expected
        record(db, p, INNER, n=2, state="OSError", added=0)
        assert choose(p, db) == (ordinary(p), None)


def test_single_positive_scope_never_uses_words_or_charges_from_other_routes(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        for expr in ('title:"collection:magazines"', 'year:1998 AND NOT collection:bar',
                     'year:1999 AND collection:(bar OR baz)', 'collection:"foo" AND title:sites',
                     'year:2014 AND collection:bar', 'collection:("bad)'):
            assert balance._scope(expr) is None
            record(db, p, expr, added=1500)
        record(db, p, "year:1999 AND collection:ia-unrelated", added=2300)
        record(db, p, "year:1999 AND collection:foo", added=2000, state="OSError")
        record(db, p, "year:1999 AND collection:bar", added=2100, topic="resume-d112-page")
        partial = record(db, p, "year:1999 AND collection:incomplete", added=500)
        db.execute("UPDATE searches SET sent=sent-1 WHERE id=?", (partial,))
        i = empty(db, p)
        db.execute("UPDATE searches SET diagnostics=? WHERE id=?", (wire(dict(duplicates=888)), i))
        assert choose(p, db, annual={"no-proof": {"host_years": 300}}) == (ordinary(p), None)
        record(db, p, "year:2001 AND collection:foo", found=95, added=80, total=False)
        assert choose(p, db) == (ordinary(p), None)
        route, trace = choose(p, db, live={"foo": {"urls": 7}})
        assert trace["predicted"]["sent"] is None and trace["dry"]["classified"] == 0
        assert p.parse(route[1])[0].endswith('year:2000 AND collection:"foo"')


def test_direct_annual_signal_has_priority_but_no_ledger_credit(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, 'year:1997 AND collection:"taxonomyarchive"', found=2300, added=1700)
        record(db, p, "year:1997 AND collection:diary", found=200, added=110)
        empty(db, p)
        record(db, p, "year:2001 AND collection:(diary)", state="OSError", added=0)
        record(db, p, 'year:2000 AND collection:("diary")', found=25, added=15)
        empty(db, p, OUTER)
        annual = {"diary": {"host_years": 1}}
        route, trace = choose(p, db, annual=annual)
        assert p.parse(route[1]) == (p.CONSTRAINT+'year:1999 AND collection:"diary"', 1)
        assert trace["predicted"]["signal"] == "series_annual"
        assert "host_years" not in trace["predicted"]
        # A freshly stocked lane does not monopolize the search window.
        assert choose(p, db, annual=annual, stock={"diary": 63})[0][0] == "refill69-taxonomyarchive"


def test_only_actual_reachable_sibling_pages_and_no_equivalent_recharge(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    old = 'year:2000 AND collection:"second"'
    gap = 'year:1999 AND collection:"second"'
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, old, added=0, found=4163)
        record(db, p, old, n=2, added=1345, found=4163)
        parent = record(db, p, gap, added=0, found=5010, topic="refill69-second")
        empty(db, p)
        route, trace = choose(p, db)
        assert p.parse(route[1]) == (p.CONSTRAINT+gap, 2)
        assert trace["predicted"]["mode"] == "sibling_page"
        assert trace["predicted"]["parent"] == parent
        record(db, p, "year:1999 AND collection:(second)", n=2, state="OSError", added=0)
        assert choose(p, db) == (ordinary(p), None)
        record(db, p, "collection:deep", n=4, added=500, found=13000)
        assert choose(p, db) == (ordinary(p), None)


def test_broad_parent_discount_uses_real_later_additions_only(tmp_path):
    owner, _, _ = setup(tmp_path)
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, 'collection:"fresh"', found=2600, added=2400)
        empty(db, p)
        choice, trace = choose(p, db)
        assert p.parse(choice[1]) == (p.CONSTRAINT+'collection:"fresh"', 2)
        assert trace["predicted"]["mode"] == "same_query"
        record(db, p, "year:1999 AND collection:fresh", added=100, found=101)
        route, trace = choose(p, db)
        assert trace["predicted"]["mode"] == "other_year" and p.parse(route[1])[1] == 1


def test_grant_and_partially_sealed_output_keep_original_producer_ownership(tmp_path):
    p0 = periodical.generator()
    owner, args, _ = setup(tmp_path, recovery_interval=32, blocked=[p0.tag("blocked")])
    p = owner.program
    with database(owner.path) as db:
        boundary(db, p, expr=DEEP)
        record(db, p, "year:1997 AND collection:family", found=15, added=11)
        empty(db, p)
        db.execute("INSERT INTO legacy_items(id,disposition) VALUES('done','done')")
    p.choose69 = lambda *_: ordinary(p)
    refused = []
    assert owner.tick(lambda u: refused.append(u), demand=1)["state"] == "provider_wait"
    with database(owner.path) as db:
        assert db.execute("SELECT count(*) FROM searches").fetchone()[0] == 4

    calls = []

    def granted(url):
        calls.append(url)
        return page(*(document(k) for k in ("one", "two", "blocked", "done")))

    granted.receipt = dict(attempt_id="test-grant", unknown=False, last_status=200, requests=2)
    first = owner.tick(granted, demand=1)
    assert refused == calls and first["remaining"] == 1
    assert p.parse(calls[0]) == (p.CONSTRAINT+'year:2001 AND collection:"family"', 1)
    features = first["diagnostics"]["recovery"]
    assert features["query"] == fingerprint(p.parse(calls[0])[0])
    again = periodical.Producer(**args)
    rest = again.tick(granted, demand=10)
    assert len(calls) == 1 and rest["remaining"] == 0
    assert {r["id"] for r in emitted(owner, first)+emitted(again, rest)} == {"one", "two"}
    with database(owner.path) as db:
        cost, data = db.execute("""SELECT s.cost,d.features FROM searches s
                 JOIN decisions d ON d.digest=s.decision ORDER BY s.id DESC LIMIT 1""").fetchone()
        assert decode(cost) == granted.receipt and decode(data)["recovery"] == features
        route, _ = choose(again.program, db)
        assert route[1] != calls[0]
