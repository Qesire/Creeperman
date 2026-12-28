"""Shared controller and Hub, live directory approvals, no external requests."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import time

import pytest

pytest.importorskip("zstandard")

from creeperman import source_network
from creeperman.d140 import cli, directory_feed as feed, history
from creeperman.d140.common import MIB, database, decode, digest, fingerprint, save
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_directory_feed import RULES, setup
from test_d140_directory_growth_feed import BASE, config, profile

HOST = "lists.example.org"
REMOTE = "https://" + HOST + "/pipermail/projects/"
SEED = f'<a href="{REMOTE}">Project archives</a>'.encode()
CALENDAR = b'<title>The projects Archives</title><a href="2001-July/date.html">[ Date ]</a>'
MONTH = b'<title>The projects July 2001 Archive by Date</title><a href="000021.html">Web site directory</a>'


def entry(*hosts, requests=2):
    return dict(policy=dict(hosts=list(hosts or (HOST,)), window_seconds=3600, interval_s=0,
                            bytes=None, requests=None, adaptive=dict(initial_s=1)),
                grant=dict(requests_max=requests, bytes_max=3*MIB), parallel=True)


def approve(path, **services):
    save(path, dict(schema="d140.directory-registry.v1", services=services), replace=True)


def pair(folder, *urls):
    _, w, opts = setup(folder)
    w.close()
    profile(folder/"profile.json", *urls)
    approve(folder/"registry.json")
    save(folder/"node.json", dict(role="frontier", data_kind="recorded", state="hub",
         isolation="separate_quota", frontier=dict(opts, directory_registry="registry.json")))
    node = cli.Node(folder/"node.json")
    return node, node.frontier(), node.frontier()


def controller(hub, path, *bodies, **options):
    return feed.Feed(hub, path/"indexes", providers={}, growth=config(path/"profile.json"),
                     acquire=True, opener=responses(*(r for b in bodies for r in (RULES, (200, {}, b)))), **options)


def test_unknown_index_promoted_between_ticks_and_claimed_by_existing_hub(tmp_path):
    node, hub, control = pair(tmp_path, BASE)
    owner = controller(control, tmp_path, SEED, CALENDAR, MONTH)
    with ThreadPoolExecutor(2) as pool:
        owner.once(pool)
        report = tmp_path/"indexes/index-prospects.json"
        row, = decode(report.read_bytes())["leads"]
        assert row["url"] == REMOTE and row["status"] == "unregistered" and row["parent"] == BASE
        assert HOST not in owner._peer_hosts
        with database(hub.path) as db:
            assert [r[0] for r in db.execute("SELECT provider FROM discovery_attempts")] == ["education"]
        # A stale or altered output has no role in choosing a network target.
        save(report, dict(leads=[dict(row, url=REMOTE+"invented/")]), replace=True)
        approve(tmp_path/"registry.json", peer=entry())
        assert owner.profile_changed()
        owner.once(pool)
        assert not decode(report.read_bytes())["leads"]
        assert "peer" not in hub.providers
        assert owner.witnesses["learned-"+fingerprint(REMOTE)]["parent"] == BASE
        assert not owner.profile_changed()
    worker = Worker(Outbox(tmp_path/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                    hub, opener=responses(RULES, (200, {}, b'<html>Project page</html>')))
    try:
        assert worker.tick()["state"] == "complete"
    finally:
        worker.close()
    assert hub.providers["peer"] == entry()["policy"]
    assert hub.publisher["parallel"] == ["peer"]
    assert hub.discovery["providers"]["peer"] == entry()["grant"]
    restarted = node.frontier()
    with database(restarted.path) as db:
        assert dict(db.execute("SELECT provider,requests FROM providers")) == dict(education=2, lsm=0, peer=6)
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 3
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1


def test_withdrawn_parent_never_promotes_and_review_clears_on_restart(tmp_path):
    node, hub, _ = pair(tmp_path, BASE)
    owner = controller(hub, tmp_path, SEED)
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    profile(tmp_path/"profile.json")
    approve(tmp_path/"registry.json", peer=entry())
    assert owner.tick(None)["forecast"]["pending_index_leads"] == 0
    assert not owner.indexes
    report = tmp_path/"indexes/index-prospects.json"
    save(report, dict(leads=["stale"]), replace=True)
    assert not controller(node.frontier(), tmp_path).tick(None)["pending"]
    assert not decode(report.read_bytes())["leads"]


def test_profile_registration_wakes_service_and_expand_does_not_invent_a_root(tmp_path):
    node, hub, ctrl = pair(tmp_path, REMOTE)
    owner = controller(ctrl, tmp_path)
    assert owner.tick(None)["forecast"]["routed_services"] == 0
    approve(tmp_path/"registry.json", peer=entry(), other=entry("epi.socinfo.fr"))
    owner._refresh()
    assert [idx.url for idx in owner.indexes.values()] == [REMOTE]
    again = controller(node.frontier(), tmp_path, expand_registered=True)
    assert "epinet" not in again.indexes
    assert "peer" not in hub.providers


@pytest.mark.parametrize("host", ["www.lists.example.org", "educationworld.com", "127.0.0.1", "x.internal",
                                   "*.example.org", "test.example.org/", "test.example.org:8443", "UPPER.example.org"])
def test_atomic_rejection_does_not_partially_grant_or_stop_existing_work(tmp_path, host):
    _, hub, _ = pair(tmp_path, BASE, REMOTE)
    owner = controller(hub, tmp_path)
    approve(tmp_path/"registry.json", peer=entry(), zother=entry(host))
    owner._refresh()
    assert owner.registry_error and set(hub.providers) == {"education", "lsm"}
    assert [i.url for i in owner.indexes.values()] == [BASE]
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM directory_services").fetchone()
        assert not db.execute("SELECT 1 FROM origin_windows").fetchone()
        assert db.execute("SELECT count(*) FROM providers").fetchone()[0] == 2


def test_registration_ownership_and_budget_survive_rollover(tmp_path):
    node, hub, ctrl = pair(tmp_path)
    path = tmp_path/"registry.json"
    approve(path, peer=entry())
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda i: i.directory_registry.refresh(i), (hub, ctrl)))
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET requests=11,bytes=303,next_epoch=123 WHERE provider='peer'")
    approve(path, peer=entry(requests=3))
    ctrl.directory_registry.refresh(ctrl)
    with database(hub.path) as db:
        hub.directory_registry.sync(db, hub)
        assert tuple(db.execute("SELECT requests,bytes,next_epoch FROM providers WHERE provider='peer'").fetchone()) == (11, 303, 123)
        assert hub.publisher["parallel"] == ["peer"] and hub.directory_registry.names == ("peer",)
        assert hub.discovery["providers"]["peer"]["requests_max"] == 3
    other = deepcopy(node)
    other.values["frontier"]["directory_registry"] = "alternate.json"
    approve(tmp_path/"alternate.json", peer=entry(requests=3))
    with pytest.raises(ValueError, match="identity|bound|mismatch|changed|conflict"):
        other.frontier()
    del other.values["frontier"]["directory_registry"]
    with pytest.raises(ValueError, match="missing directory registry"):
        other.frontier()
    for services in ({}, {"peer": entry()}, {"peer": entry("new.example.org", requests=3)},
                     {"peer": dict(entry(requests=3), parallel=False)}):
        approve(path, **services)
        with pytest.raises(ValueError, match="reconcile"):
            hub.directory_registry.refresh(hub)
    approve(path, peer=entry(requests=3))
    node.values["frontier"]["providers"]["peer"] = entry()["policy"]
    with pytest.raises(ValueError, match="reconcile"):
        node.frontier()


def legacy_pair(folder):
    node, hub, _ = pair(folder)
    now = int(time.time())
    queue = folder/"legacy.sqlite"
    with database(queue, write=True, schema=source_network.DDL) as db:
        db.execute("INSERT INTO source_network_hosts VALUES(?,?,?,?)", (HOST, now-1, now+20, 1.5))
        db.execute("INSERT INTO source_network_job_backoff VALUES('job',?,2,?)", (HOST, now+40))
        for number, size in enumerate((100, 101)):
            db.execute("""INSERT INTO source_network_permits(id,worker,token_hash,url,host,kind,started,ended,bytes)
                          VALUES(?,'old','hash','url',?,'source',?,?,?)""",
                       (str(number), HOST, now-1, now, size))
    history.inventory(folder/"history", {"queue": queue}, data_kind="recorded")
    with history.inventory_databases(folder/"history", kind="recorded") as (_, old, checksum):
        history.seed_provider_history(hub, old, checksum)
    node.values["isolation"] = "old_provider_paused"
    node.values["supply"] = {"history": "history"}
    return node, node.frontier(), now


def test_legacy_registration_inherits_permits_without_recharging(tmp_path):
    node, hub, now = legacy_pair(tmp_path)
    path = tmp_path/"registry.json"
    approve(path, peer=entry())
    hub.directory_registry.refresh(hub)
    expected = (2, 201, now+40, 1.5)
    with database(hub.path) as db:
        assert tuple(db.execute("""SELECT requests,bytes,next_epoch,interval FROM providers
                                   WHERE provider='peer'""").fetchone()) == expected
    restarted = node.frontier()
    restarted.directory_registry.refresh(restarted)
    approve(path, peer=entry(requests=3))
    hub.directory_registry.refresh(hub)
    with database(hub.path) as db:
        assert tuple(db.execute("""SELECT requests,bytes,next_epoch,interval FROM providers
                                   WHERE provider='peer'""").fetchone()) == expected
        assert hub.discovery["providers"]["peer"]["requests_max"] == 3


def test_legacy_registration_requires_matching_history_and_rolls_back(tmp_path):
    node, hub, _ = legacy_pair(tmp_path)
    with database(hub.path, write=True) as db:
        db.execute("UPDATE identity SET value=? WHERE name='legacy-queue'", (digest("0"*64),))
    approve(tmp_path/"registry.json", peer=entry(), zother=entry("invalid.example.org/"))
    with pytest.raises(ValueError, match="not bound"):
        hub.directory_registry.refresh(hub)
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM directory_services").fetchone()
        assert db.execute("SELECT count(*) FROM providers").fetchone()[0] == 2
    assert "peer" not in hub.providers
    with history.inventory_databases(tmp_path/"history", kind="recorded") as (_, _, checksum):
        with database(hub.path, write=True) as db:
            db.execute("UPDATE identity SET value=? WHERE name='legacy-queue'", (digest(checksum),))
    with pytest.raises(ValueError, match="invalid or conflicting"):
        hub.directory_registry.refresh(hub)
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM directory_services").fetchone()
        assert db.execute("SELECT count(*) FROM providers").fetchone()[0] == 2
    assert "peer" not in hub.providers


def test_legacy_registry_requires_configured_history(tmp_path):
    node, _, _ = pair(tmp_path)
    node.values["isolation"] = "old_provider_paused"
    with pytest.raises(ValueError, match="bound provider history"):
        node.frontier()


def test_alternative_botanical_listing_recovers_paid_redirect_on_same_clock(tmp_path, monkeypatch):
    _, hub, _ = pair(tmp_path, feed._BOTANY_ROOT)
    path = tmp_path/"registry.json"
    approve(path, botanical=entry("www.ou.edu"))
    rules = [(301, {"Location": "/home/robots.txt"}, b""), (200, {}, b"User-agent: *\nAllow: /\n")]
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, growth=config(tmp_path/"profile.json"), acquire=True,
                      opener=responses(*rules, *rules, (200, {}, b'<p>1998: <a href="jul98.shtml">July</a></p>')))
    with ThreadPoolExecutor(1) as pool:
        with monkeypatch.context() as old:
            old.setattr(feed, "index_requests", lambda k: 2)
            owner.once(pool)
            assert "request_grant_exhausted" in owner.problems[feed._BOTANY_KEY]
        approve(path, botanical=entry("www.ou.edu", requests=3))
        # Another instance or a concurrent Hub RPC can adopt the update
        # before this feed sees the new revision. It should still recover.
        hub.directory_registry.refresh(hub)
        assert owner.once(pool)["created"] == {feed._BOTANY_KEY: 1}
    with database(hub.path) as db:
        task, = db.execute("SELECT description,requests_max FROM tasks")
        assert decode(task[0])["origin_family"] == "botany" and task[1] == 3
        assert db.execute("SELECT requests FROM providers WHERE provider='botanical'").fetchone()[0] == 5


@pytest.mark.parametrize("initial", [2, 3])
def test_registered_archive_uses_approved_requests_through_calendar_month_and_worker(tmp_path, initial):
    node, hub, ctrl = pair(tmp_path, REMOTE)
    path = tmp_path/"registry.json"
    approve(path, peer=entry(requests=initial))
    rules = [(301, {"Location": "/home/robots.txt"}, b""), (200, {}, b"User-agent: *\nAllow: /\n")]
    failed = rules if initial == 2 else []
    owner = feed.Feed(ctrl, tmp_path/"idx", providers={}, growth=config(tmp_path/"profile.json"), acquire=True,
                      opener=responses(*failed, *rules, (200, {}, CALENDAR), *rules, (200, {}, MONTH)))
    with ThreadPoolExecutor(1) as pool:
        if initial == 2:
            owner.once(pool)
            assert "request_grant_exhausted" in owner.problems["learned-"+fingerprint(REMOTE)]
            approve(path, peer=entry(requests=3))
            # A different Frontier commits the raise before this feed notices it.
            hub.directory_registry.refresh(hub)
        assert sum(owner.once(pool)["created"].values()) == 1
        assert not owner.problems
    worker = Worker(Outbox(tmp_path/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                    hub, opener=responses(*rules, (200, {}, b"<html>Project page</html>")))
    try:
        assert worker.tick()["state"] == "complete"
    finally:
        worker.close()
    with database(node.frontier().path) as db:
        grants = db.execute("SELECT requests_max,reason FROM discovery_attempts ORDER BY rowid")
        prior = [(2, "request_grant_exhausted")] if initial == 2 else []
        assert [tuple(row) for row in grants] == prior + [(3, "directory_index_received")]*2
        task, = db.execute("SELECT requests_max FROM tasks")
        assert task[0] == 3
        assert db.execute("SELECT requests FROM providers WHERE provider='peer'").fetchone()[0] == 9 + len(failed)


def test_raise_updates_unclaimed_stock_and_charges_full_search_chain(tmp_path):
    from creeperman.d140.directory_forecast import _fundable

    _, hub, ctrl = pair(tmp_path, REMOTE)
    path = tmp_path/"registry.json"
    service = entry()
    service["policy"]["requests"] = 15
    approve(path, peer=service)
    owner = controller(ctrl, tmp_path, CALENDAR, MONTH)
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    root = owner.indexes["learned-"+fingerprint(REMOTE)]
    with database(hub.path) as db:
        assert db.execute("SELECT requests_max FROM tasks").fetchone()[0] == 2
    service["grant"]["requests_max"] = 3
    approve(path, peer=service)
    hub.directory_registry.refresh(hub)
    with database(hub.path) as db:
        assert tuple(db.execute("SELECT requests_max,state FROM tasks").fetchone()) == (3, "READY")
        assert db.execute("SELECT requests FROM providers WHERE provider='peer'").fetchone()[0] == 4
        # 11 left. Calendar, month and article each reserve three.
        assert _fundable(hub, db, hub.clock(), "peer", [root]) == 1
        assert _fundable(hub, db, hub.clock(), "peer", [root], reading=True) == 2


def test_raise_during_get_keeps_inflight_attempt_and_task_boundaries(tmp_path):
    _, hub, ctrl = pair(tmp_path, REMOTE)
    path = tmp_path/"registry.json"
    approve(path, peer=entry())
    owner = controller(ctrl, tmp_path, CALENDAR, MONTH)
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
    get = responses(RULES, (200, {}, b"<html>Archive entry</html>"))

    def raise_during_get(url, agent, timeout):
        if url.endswith("/robots.txt"):
            approve(path, peer=entry(requests=3))
            ctrl.directory_registry.refresh(ctrl)
        return get(url, agent, timeout)

    worker = Worker(Outbox(tmp_path/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0),
                    hub, opener=raise_during_get)
    try:
        assert worker.tick()["state"] == "complete"
    finally:
        worker.close()
    assert ctrl.discovery["providers"]["peer"]["requests_max"] == 3
    with database(hub.path) as db:
        assert tuple(db.execute("""SELECT t.requests_max,a.requests_max,a.requests
                                   FROM tasks t JOIN attempts a USING(task_id)""").fetchone()) == (2, 2, 2)


def test_same_directory_stub_reveals_a_peer_without_manual_catalog_or_extra_service(tmp_path):
    node, hub, ctrl = pair(tmp_path, BASE)
    approve(tmp_path/"registry.json", peer=entry())
    url = BASE+"index.html"
    stub = (f'<meta http-equiv="refresh" content="2;url={url}"/>'
            f'<a href="{url}">{url}</a>').encode()
    owner = controller(ctrl, tmp_path, stub, SEED, CALENDAR, MONTH)
    with ThreadPoolExecutor(2) as pool:
        assert sum(owner.once(pool)["created"].values()) == 1
        assert owner.witnesses["learned-"+fingerprint(url)]["activation"] == "directory_alias"
        assert owner.witnesses["learned-"+fingerprint(REMOTE)]["parent"] == url
        profile(tmp_path/"profile.json")
        owner.once(pool)
        assert not owner.indexes and not owner.witnesses
        profile(tmp_path/"profile.json", BASE)
        replay = controller(node.frontier(), tmp_path)
        assert sum(replay.once(pool)["created"].values()) == 0
        assert not replay.problems and "learned-"+fingerprint(REMOTE) in replay.witnesses
    with database(hub.path) as db:
        assert dict(db.execute("SELECT provider,requests FROM providers")) == dict(education=4, lsm=0, peer=4)
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
