"""Live refill and cross-channel B under separate journals, no external traffic."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import pytest
from d140_support import Fleet, cdx
from test_d140_carrier_stock import announce, authority
from test_d140_channels import fixture
from test_d140_direct import server
from test_d140_local_baseline import baseline
from test_d140_pacing import sample
from test_d140_publication import enabled, reserve
from test_d140_queue_shapes import make_rows
from creeperman.d140 import carriers, channels, direct, gate, publication, refill, local_baseline
from creeperman.d140.common import database, uid, MIB, wire


def test_worker_hints_cannot_grant_lease_or_consume_twice(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    for i in range(5):
        f.enqueue(cdx(f"key{i}.org"), str(i))
    req = f.claim(stream=dict(slot=1, unlinked=[]), available_outbox_bytes=5*MIB)
    got = f.central.claim_batch("w", req)
    assert got["headroom"] == 4 and len(got["tasks"]) == 1
    assert f.central.claim_batch("w", req) == got
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert db.execute("SELECT sum(n) FROM published_counts").fetchone()[0] == 4
    assert len({f.central.claim_batch("w", f.claim(stream=dict(slot=n, unlinked=[]), available_outbox_bytes=5*MIB))["tasks"][0]["task_id"]
                for n in range(2, 6)}) == 4


@pytest.mark.parametrize("pressure", ["outbox", "volume", "ram", "scratch"])
@pytest.mark.parametrize("exceptions", [False, True])
def test_oversize_prefix_cannot_hide_an_eligible_sibling(tmp_path, pressure, exceptions):
    f, _, _, _ = fixture(tmp_path)
    f.central.clock = f.clock
    first = f.enqueue(cdx("first.org"), "first", priority=3)
    online = pressure == "scratch"
    for n in range(f.central.limits.window):
        f.enqueue(cdx(f"large{n}.org", text="x"*2048), f"large{n}", online=online, priority=2,
                  output=MIB if pressure == "ram" else 2*MIB,
                  memory_bytes=3*MIB if pressure == "ram" else 0)
    if exceptions:
        f.enqueue(cdx("future.org"), "future", not_before=f.now+60)
        missing = f.enqueue(cdx("missing.org"), "missing", priority=1)
        with database(f.central.path, write=True) as db:
            db.execute("INSERT INTO missing_inputs VALUES(?, 'w', NULL)", (missing,))
    tail = f.enqueue(cdx("tail.org"), "tail", online=online)

    def claim(slot):
        return f.claim(stream=dict(slot=slot, unlinked=[]), memory_available_bytes=2*MIB,
                       available_scratch_bytes=1024 if online else MIB,
                       available_outbox_bytes=(2 if pressure == "outbox" else 5)*MIB,
                       available_volume_bytes=(2 if pressure == "volume" else 5)*MIB)

    request = claim(0)
    primary = f.central.claim_batch("w", request)
    assert primary["tasks"][0]["task_id"] == first
    assert primary["headroom"] == 1
    assert f.central.claim_batch("w", request) == primary
    sibling = f.central.claim_batch("w", claim(1))
    assert sibling["tasks"][0]["task_id"] == tail
    assert sibling["headroom"] == 0
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2


def test_auxiliary_headroom_does_not_count_a_peers_cached_input(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    f.central.clock = f.clock
    first = f.enqueue(cdx("local.org"), "local")
    cached = f.enqueue(cdx("cached.org"), "cached", online=True)
    with database(f.central.path, write=True) as db:
        db.execute("""INSERT INTO held_inputs SELECT original,'peer',NULL,?
                      FROM network_inputs WHERE task_id=?""", (f.now+10, cached))
    reply = f.central.claim_batch("w", f.claim(stream=dict(slot=0, unlinked=[])))
    assert reply["tasks"][0]["task_id"] == first
    assert reply["headroom"] == 0
    assert not f.central.claim_batch("w", f.claim(stream=dict(slot=1, unlinked=[])))["tasks"]
    f.now += 11
    # A previously hidden input becomes eligible again on custody expiry.
    assert f.central.claim_batch("w", f.claim(stream=dict(slot=1, unlinked=[])))["tasks"][0]["task_id"] == cached


def test_headroom_uses_shape_counts_for_long_oversize_prefix(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    f.enqueue(output=2*MIB)
    with database(f.central.path, write=True) as db:
        make_rows(db, 3267)
    f.enqueue(cdx("tail.org"), "tail")
    with database(f.central.path) as db:
        version, = db.execute("SELECT version FROM published LIMIT 1").fetchone()
        ticks = []
        db.set_progress_handler(lambda: ticks.append(1) or 0, 1000)
        try:
            assert refill.headroom(db, f.now, [version], [], f.central.limits.window,
                                   node="w", dedicated=False, offer=(MIB, MIB, 0, MIB, 0, 0)) == 1
            assert len(ticks) < 10
        finally:
            db.set_progress_handler(None, 0)


def test_share_one_index_across_inline_slots_and_freeze_room(tmp_path, monkeypatch):
    f, intake, inbox, node = fixture(tmp_path)
    cfg = baseline(tmp_path)
    f.central.baseline = local_baseline.configuration(cfg)
    node.values["baseline_index"] = str(tmp_path)
    node.values["baseline_authority"] = cfg["authority"]
    for i in range(3):
        f.enqueue(cdx(f"key{i}.org"), str(i))
    def slow(*args):
        pytest.fail("new packet was read a second time")
    monkeypatch.setattr(channels.SharedIndex, "screen", slow)
    with server(f, intake) as client, ExitStack() as stack:
        node.client = lambda cfg: client
        lane = channels.open_jobs(node, stack, 3)
        assert len({id(j.baseline.frozen) for j in lane.values()}) == 1
        for j in lane.values():
            j.box.live_room = lambda box=j.box: refill.observe(box, 1234, 3, 1)
        with ThreadPoolExecutor(3) as pool:
            result = list(pool.map(lambda j: j.tick(), lane.values()))
        assert len({r["task_id"] for r in result}) == 3
        intake.account("w")
        assert direct.absorb(f.central, intake.root, inbox)["acked"] == 3
        with database(f.central.path) as db:
            assert {tuple(r) for r in db.execute("SELECT slot,available,workers,parsers FROM slot_feedback")} == {
                (i, 1234, 3, 1) for i in range(3)}
            assert sum(x["record_count"] for x in local_baseline.report(db, cfg["authority"])["groups"]) == 3


def test_prepared_member_successors_do_not_hold_up_directories(tmp_path):
    f = authority(tmp_path)
    f.publisher = {"reserve_bytes": 0, "dedicated": [], "claimants": None}
    with database(f.path, write=True, schema=carriers.DDL+publication.DDL) as db:
        announce(db, "w0", 0, ("text",))
        db.execute("CREATE TABLE portfolio_dispatch(job TEXT PRIMARY KEY,restored REAL)")
        db.execute("INSERT INTO portfolio_dispatch VALUES('catalogue',NULL)")
        db.execute("INSERT INTO carrier_scan(job,kind,state,available,priority)VALUES('catalogue','iso9660','pending',0,80)")
        def ready():
            from creeperman.d140 import native
            desc = wire(dict(contract="member-range-v1", format="text", input={"bytes": 100}))
            db.execute("""INSERT INTO tasks(task_id,description,provider,state,enqueued,not_before,
                          parser_version,requests_max) VALUES(?,?,'ia','READY',9900,0,?,3)""",
                       (uid(), desc, native.version("text")))
        ready()
        assert carriers.demand(f, db, 10000)[0] == 0
        assert carriers.demand(f, db, 10000, buffered=True)[0] > 0
        for _ in range(20):
            ready()
        assert carriers.demand(f, db, 10000, buffered=True)[0] == 0
        assert carriers.runway(f, db, 10000)[0] == 'catalogue'
        assert carriers.runway(f, db, 10601) is None
        f.publisher["reserve_bytes"] = 1 << 62
        assert carriers.runway(f, db, 10000) is None
        f.publisher["reserve_bytes"] = 0
        db.execute("UPDATE portfolio_dispatch SET restored=1")
        assert carriers.runway(f, db, 10000) is None


def test_cohort_costs_are_individual_but_congestion_is_shared(tmp_path):
    f = enabled(Fleet(tmp_path))
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=8")
    issued = f.now
    for i in range(8):
        assert reserve(f, str(i))
    def report(i, status, *, wait=0):
        f.now += .1
        with database(f.central.path, write=True) as db:
            row = dict(provider="provider", requests_max=2, bytes_max=MIB, reuse=None, issued=issued,
                       attempt_id=str(i), window=int(f.now // 3600))
            cost = dict(sample(), last_status=status, retry_after_s=wait)
            gate.reconcile(db, row, cost, f.now, "provider", reason=f"source_http_{status}",
                           wave=refill.Cohort(db, row, f.now, "provider"))
            return tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone())
    for i in range(7):
        assert report(i, 502 if i < 3 else 200) == (8, 0)
    assert report(7, 200) == (8, 0)
    for i in range(8, 16):
        assert reserve(f, str(i))
    assert report(8, 429, wait=30) == (4, 1)
    for i in range(9, 16):
        assert report(i, 503, wait=60) == (4, 1)
    assert not reserve(f, "test")
    with database(f.central.path) as db:
        assert not db.execute("SELECT * FROM origin_grants").fetchall()
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 32
        assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] >= f.now+60


def test_live_room_shape_and_slot_boundaries(tmp_path):
    f, _, _, _ = fixture(tmp_path)
    room = dict(slot=0, workers=2, parsers=1, available=32, reserved=8, volume=410)
    refill.validate(f.central, "w", room)
    for patch in (dict(workers=True), dict(slot=-1), dict(parsers=3), dict(volume=-7), dict(caps=[])):
        with pytest.raises(ValueError):
            refill.validate(f.central, "w", dict(room, **patch))
    with pytest.raises(ValueError):
        refill.validate(f.central, "peer", room)
