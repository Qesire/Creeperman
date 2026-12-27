"""Offline contention between the directory owner and real Frontier worker grants."""
import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed, gate, native
from creeperman.d140.common import database, MIB, uid
from creeperman.d140.frontier import Frontier
from d140_support import KIND, Fleet, cdx, responses
from test_d140_cross_origin import other
from test_d140_potential import activate
from test_d140_waves import release_body

CAPS = ["cdxj", "html"]


def claim(f, node="w", **kwargs):
    body = f.claim(node=node, capabilities=CAPS, adapters=native.versions(CAPS),
                   available_outbox_bytes=64*MIB, available_scratch_bytes=64*MIB, **kwargs)
    return f.central.claim_batch(node, body)


def setup(root, width=2, *, interval=0, parallel=True):
    f = Fleet(root, soft=16*MIB, hard=32*MIB)
    providers = {p: dict(hosts=hosts, interval_s=interval, adaptive={"initial_s": 1},
                         window_seconds=3600, requests=None, bytes=None)
                 for p, hosts in (("provider", ["archive.example.org", "www.educationworld.com"]),
                                  ("other", ["other.example.org"]))}
    owner = dict(node="d", low=2, high=4, providers={"provider": dict(requests_max=2, bytes_max=2*MIB)})
    workers = {"d": ["discovery"], "w": CAPS, "peer": CAPS}
    f.central = Frontier(root/"shared", workers=workers, consumer_id="pc", data_kind=KIND,
                         clock=f.clock, lease_seconds=60, providers=providers, discovery=owner,
                         publisher=dict(reserve_bytes=0, parallel=["provider"] if parallel else [],
                                        claimants=["w", "peer"]))
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=?", (width,))
    activate(f)
    return f


def discover(f, index="education"):
    body = dict(lane="pages", formats=["html"], url=feed.INDEXES[index or "education"],
                output=8*MIB, scratch=4*MIB)
    if index:
        body["directory_index"] = index
    return f.central.claim_batch("d", dict(node_id="d", request_id=uid(), limit=0, data_kind=KIND, discovery=body))


def release(f, task):
    assert claim(f, limit=0, renew=release_body(task))["renewal"]["active"]


def saturate(f, count):
    for i in range(count+1):
        f.enqueue(name=f"geocities-{i}", online=True)
    return [claim(f)["tasks"][0] for _ in range(count)]


def turn(f):
    with database(f.central.path) as db:
        return gate.yield_to_index(db, "provider", f.now)


def test_last_slot_goes_to_index_but_another_source_can_still_dispatch(tmp_path):
    f = setup(tmp_path)
    first, second = saturate(f, 2)
    waiting = discover(f)
    assert waiting["state"] == "index_turn" and waiting["demand"] > 0
    assert not turn(f)  # The slot is not free yet.
    with database(f.central.path) as db:
        assert db.execute("SELECT requests FROM providers WHERE provider='provider'").fetchone()[0] == 4
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
    f.now += waiting["retry_after_s"]
    release(f, first)
    assert turn(f) and not claim(f)["tasks"]
    fresh = other(f)
    assert claim(f)["tasks"][0]["task_id"] == fresh
    assert turn(f)
    granted = discover(f)
    assert granted["state"] == "granted" and granted["grant"]["source_url"] == feed.INDEXES["education"]
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM directory_turns").fetchone()
        assert db.execute("SELECT requests FROM providers WHERE provider='provider'").fetchone()[0] == 6
        assert {row[0] for row in db.execute("SELECT attempt FROM origin_grants")} == {
            second["attempt_id"], granted["grant"]["attempt_id"]}
    release(f, second)
    assert claim(f)["tasks"][0]["provider"] == "provider"


def test_dead_feed_cannot_keep_a_slot_after_the_turn_expires(tmp_path):
    f = setup(tmp_path)
    first, _ = saturate(f, 2)
    waiting = discover(f)
    release(f, first)
    assert turn(f)
    with database(f.central.path) as db:
        until, = db.execute("SELECT until_time FROM directory_turns WHERE provider='provider'").fetchone()
    assert f.now + waiting["retry_after_s"] < until < first["lease_until"]
    f.now = until
    assert not turn(f)
    assert claim(f)["tasks"][0]["provider"] == "provider"


def test_extra_slots_remain_usable_until_only_one_is_left(tmp_path):
    f = setup(tmp_path, width=3)
    first, second, _ = saturate(f, 3)
    assert discover(f)["state"] == "index_turn"
    release(f, first)
    assert turn(f)
    release(f, second)
    assert not turn(f)
    assert claim(f)["tasks"][0]["provider"] == "provider"
    assert turn(f)


@pytest.mark.parametrize("with_index", [False, True])
def test_last_original_is_never_blocked_by_directory_work_alone(tmp_path, with_index):
    f = setup(tmp_path)
    if with_index:
        assert not claim(f)["tasks"]
        assert discover(f, "eduearly")["state"] == "granted"
    tasks = saturate(f, 1 if with_index else 2)
    assert discover(f)["state"] == "index_turn"
    for task in tasks:
        release(f, task)
    assert not turn(f)
    assert claim(f)["tasks"][0]["provider"] == "provider"


def test_verified_continuation_needs_no_slot_during_a_turn(tmp_path):
    f = setup(tmp_path)
    slow = f.enqueue(name="loading", online=True)
    assert claim(f, "peer")["tasks"][0]["task_id"] == slow
    raw = cdx()*2
    f.enqueue(raw, online=True, end=2)
    second = f.enqueue(raw, online=True, start=2)
    respond = responses((404, {}, b""), (200, {}, raw))

    def open_url(url, agent, timeout):
        if not url.endswith("/robots.txt"):
            assert discover(f)["state"] == "index_turn"
        return respond(url, agent, timeout)

    first = f.restart(opener=open_url).tick()
    assert first["keep_input"] and turn(f)
    lease, = claim(f, input_offer=first["keep_input"])["tasks"]
    assert lease["task_id"] == second and lease["grant"]["requests_max"] == 0
    assert lease["grant"]["input_attempt"] == first["attempt_id"] and turn(f)


@pytest.mark.parametrize("policy", ["serial", "single", "interval", "robots", "header", "cooldown", "allowance"])
def test_only_real_concurrency_pressure_creates_a_turn(tmp_path, policy):
    f = setup(tmp_path, width=1 if policy == "single" else 2, parallel=policy != "serial",
              interval=1 if policy == "interval" else 0)
    saturate(f, 1 if policy in ("single", "serial", "interval") else 2)
    with database(f.central.path, write=True) as db:
        if policy == "robots":
            db.execute("UPDATE provider_feedback SET robots=1")
        elif policy == "header":
            db.execute("UPDATE provider_feedback SET header_rate=1")
        elif policy == "cooldown":
            db.execute("UPDATE providers SET next_epoch=?", (f.now+10,))
        elif policy == "allowance":
            db.execute("INSERT INTO provider_allowance VALUES('provider',1,?,?)", (f.now+10, f.now))
    result = discover(f)
    assert result["demand"] > 0 and result["state"] not in ("index_turn", "granted")
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM directory_turns").fetchone()


def test_lost_demand_cancels_an_existing_turn(tmp_path):
    f = setup(tmp_path)
    first, _ = saturate(f, 2)
    assert discover(f)["state"] == "index_turn"
    release(f, first)
    assert turn(f)
    # This worker no longer advertises an HTML parser.
    assert not f.central.claim_batch("w", f.claim())["tasks"]
    result = discover(f)
    assert not result["demand"] and result["state"] == "no_online_capacity"
    assert not turn(f)
    assert claim(f)["tasks"][0]["provider"] == "provider"


def test_page_request_without_a_directory_index_cannot_reserve_a_turn(tmp_path):
    f = setup(tmp_path)
    first, _ = saturate(f, 2)
    result = discover(f, None)
    assert result["demand"] > 0 and result["state"] not in ("index_turn", "granted")
    release(f, first)
    assert not turn(f)
    assert claim(f)["tasks"][0]["provider"] == "provider"
