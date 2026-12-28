"""Independent directory origins share the actual reader pool and READY queue."""
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from urllib.parse import urlsplit

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed
from creeperman.d140.common import database, decode
from creeperman.d140.frontier import Frontier
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_directory_feed import EDUCATION, LSM, RULES, setup
from test_d140_directory_growth_feed import config, key, profile

CALENDAR = (b'<title>By Date | Education World</title><a name="1998" id="1998"></a>'
            b'<span class="sidebar">1998</span>'
            b'<a href="/awards/past/months/arc_r0698.shtml">June</a>')
MONTH = (b'<title>June, 1998 | Education World</title><center>JUNE 1998</center>'
         b'<li><a href="/awards/past/r0698-01.shtml">A site</a></li>')


class Slots:
    """Keep submitted calls outstanding until the test releases one."""
    def __init__(self, width):
        self._max_workers = width
        self.calls = []

    def submit(self, read, *, acquire):
        self.calls.append((read.__self__.key, acquire))
        return Future()


def _owner(root):
    hub, worker, _ = setup(root)
    worker.close()
    providers = {k: "education" for k in ("education", "eduearly", "edu00", "edu01")}
    providers["lsm"] = "lsm"
    service = feed.Feed(hub, root/"indexes", providers=providers, acquire=True)
    # Model sibling calendars with a measured yield of one original per read.
    service.learned_roots = {k: "calendar" for k in providers if k != "lsm"}
    service.page_sizes["calendar"] = 1
    return service


@pytest.mark.parametrize("paid", [False, True])
def test_first_two_readers_cover_two_origins_without_backlog(tmp_path, paid):
    service = _owner(tmp_path)
    if paid:
        for key, index in service.indexes.items():
            if key != "lsm":
                index.snapshot.touch()
    pool = Slots(2)
    service.tick(pool)
    service.tick(pool)
    assert pool.calls == [("education", not paid), ("lsm", True)]
    assert set(service.futures) == {"education", "lsm"}


def test_busy_origin_borrows_all_slots_but_yields_next_free_slot(tmp_path):
    service = _owner(tmp_path)
    service.standby.append("lsm")
    pool = Slots(2)
    service.tick(pool)
    assert pool.calls == [("education", True), ("eduearly", True)]
    service.standby.clear()
    service.tick(pool)
    assert len(pool.calls) == 2
    service.futures["education"].set_result(EDUCATION)
    service.tick(pool)
    assert pool.calls[-1] == ("lsm", True)
    assert set(service.futures) == {"eduearly", "lsm"}


def test_one_reader_rotates_to_the_unserved_provider(tmp_path):
    service = _owner(tmp_path)
    pool = Slots(1)
    service.tick(pool)
    service.indexes["education"].wait_reason = "no_online_capacity"
    service.futures["education"].set_result(None)
    service.tick(pool)
    assert pool.calls == [("education", True), ("lsm", True)]


def test_withdrawn_running_read_still_occupies_a_physical_slot(tmp_path):
    service = _owner(tmp_path)
    pool = Slots(1)
    service.tick(pool)
    busy = service.futures.pop("education")
    assert busy.set_running_or_notify_cancel()
    assert not busy.cancel()
    service.indexes.pop("education")
    assert service.tick(pool)["pending"]["lsm"] == "reader_wait"
    assert pool.calls == [("education", True)]
    busy.set_result(EDUCATION)
    service.tick(pool)
    assert pool.calls[-1] == ("lsm", True) and "education" not in service.pending


@pytest.mark.parametrize("low", [1, 2])
def test_first_item_each_before_full_refill_in_same_tick(tmp_path, low):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    hub.discovery["low"] = low
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education", "lsm": "lsm"})
    owner.pending.update(education=feed.candidates("education", EDUCATION), lsm=feed.candidates("lsm", LSM))
    result = owner.tick(None)
    with database(hub.path) as db:
        sequence = [r[0] for r in db.execute("SELECT provider FROM tasks ORDER BY rowid")]
    assert sequence == ["education", "lsm", "education"]
    assert result["created"] == {"education": 2, "lsm": 1}
    assert result["pending"] == {"education": 0, "lsm": 0}


def test_existing_stock_defers_to_empty_origin(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education", "lsm": "lsm"})
    first, second = feed.candidates("education", EDUCATION)
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "education", "education", first))
    owner.pending.update(education=[second], lsm=feed.candidates("lsm", LSM))
    assert owner.tick(None)["created"] == {"education": 1, "lsm": 1}
    with database(hub.path) as db:
        assert [r[0] for r in db.execute("SELECT provider FROM tasks ORDER BY rowid")] == [
            "education", "lsm", "education"]


def test_first_item_and_sibling_calendars_share_one_provider_cap(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education", "edu00": "education",
                                                       "lsm": "lsm"}, max_pending=1)
    first, second = feed.candidates("education", EDUCATION)
    owner.pending.update(education=[first], edu00=[second], lsm=feed.candidates("lsm", LSM))
    result = owner.tick(None)
    assert result["created"] == {"education": 1, "lsm": 1, "edu00": 0}
    assert result["pending"]["edu00"] == 1
    assert not any(owner.tick(None)["created"].values())


def test_once_dispatches_a_new_child_while_an_unrelated_read_is_stalled(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"idx", providers={"lsm": "lsm", "edumonths": "education"})
    started, child, release = Event(), Event(), Event()

    def read(index, *, acquire):
        assert not acquire
        if index.key == "lsm":
            started.set()
            assert release.wait(10)
            return LSM
        if index.key == "edumonths":
            assert started.wait(5)
            return CALENDAR
        assert index.key == "edu0698"
        child.set()
        return MONTH

    monkeypatch.setattr(feed.Index, "read", read)
    with ThreadPoolExecutor(2) as readers, ThreadPoolExecutor(1) as caller:
        run = caller.submit(owner.once, readers)
        try:
            assert child.wait(5) and not run.done()
        finally:
            release.set()
        result = run.result(timeout=5)
    assert result["created"] == {"edumonths": 0, "edu0698": 1, "lsm": 1}


def _specialist(tmp_path, name):
    _, old, opts = setup(tmp_path/"prior")
    old.close()
    opts["providers"][name] = dict(opts["providers"]["education"],
                                   hosts=[urlsplit(feed.INDEXES[name]).hostname])
    opts["discovery"]["providers"][name] = dict(opts["discovery"]["providers"]["education"])
    hub = Frontier(tmp_path/"hub", data_kind="recorded", **opts)
    worker = Worker(old.box, hub, opener=responses())
    assert worker.tick()["state"] == "waiting"
    worker.close()
    return hub


@pytest.mark.parametrize("name", ["crln", "freepint"])
def test_profile_specialist_uses_its_own_parser_and_restores_paid_chain(tmp_path, name):
    if name == "crln":
        from test_d140_crln_archive import ARCHIVE, ISSUE, VIEW, DOWNLOAD_URL
        pages, expected = [ARCHIVE, ISSUE, VIEW], DOWNLOAD_URL
    else:
        from test_d140_reference_guides import ANNUAL, ARCHIVE, INTRO, ISSUE, YEAR
        directory = f'{ARCHIVE}<ul class=plain><li><a href="{YEAR}">1999</a></li></ul>'
        pages, expected = [directory.encode(), (ANNUAL + INTRO).encode()], ISSUE
    hub = _specialist(tmp_path, name)
    root = feed.INDEXES[name]
    path = tmp_path/"profile.json"
    profile(path, root)
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, acquire=True, growth=config(path, name),
                      opener=responses(*(reply for data in pages for reply in (RULES, (200, {}, data)))))
    with ThreadPoolExecutor(2) as readers:
        first = owner.once(readers)
        assert sum(first["created"].values()) == 1 and first["forecast"]["learned"] == 1
        assert set(owner.indexes) == set(owner.learned_roots)
        assert set(owner.learned_roots.values()) == {key(root)}
        children = set(owner.indexes) - {name}
        assert len(children) == len(pages)-1
        assert all(feed.index_url(hub, child) for child in children)
        profile(path)
        owner.tick(readers)
        assert not (owner.indexes or owner.pending or owner.standby or owner.journal_pages)
        assert not (owner.learned_roots or owner.page_sizes or owner.witnesses or owner.futures)
        assert all(feed.index_url(hub, child) is None for child in children)
        profile(path, root)
        again = owner.once(readers)
        assert not owner.problems and not sum(again["created"].values())
        assert set(owner.indexes) == {name, *children}
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == len(pages)
        task, = [decode(row[0]) for row in db.execute("SELECT description FROM tasks")]
        assert task["source_url"] == expected and task["contract"] == f"directory-{name}-v1"


def test_profile_only_calendar_withdrawal_removes_staged_child_but_keeps_registered_job(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, feed.INDEXES["edumonths"])
    month = MONTH + b'<li><a href="/awards/past/r0698-02.shtml">B site</a></li>'
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, acquire=True, growth=config(path), max_pending=1,
                      opener=responses(RULES, (200, {}, CALENDAR), RULES, (200, {}, month)))
    with ThreadPoolExecutor(2) as readers:
        assert owner.once(readers)["pending"]["edu0698"] == 1
        path.write_bytes(b"{")
        assert owner.tick(readers)["forecast"]["profile_error"]
        assert not owner.indexes and not owner.pending
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM tasks WHERE state='READY'").fetchone()[0] == 1


@pytest.mark.parametrize("expanded", [False, True])
def test_withdrawal_keeps_configured_or_expanded_static_activation(tmp_path, expanded):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, feed.INDEXES["education"], feed.INDEXES["edumonths"])
    owner = feed.Feed(hub, tmp_path/"idx", providers={} if expanded else {"education": "education"},
                      expand_registered=expanded, growth=config(path), acquire=True)
    retained = dict(owner.indexes) if expanded else {"education": owner.indexes["education"]}
    profile(path)
    owner._refresh()
    assert owner.indexes == retained and not owner.learned_roots
    assert not any(i.withdrawn for i in retained.values())


def test_withdrawal_during_claim_reconciles_without_sending_http(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"profile.json"
    profile(path, feed.INDEXES["education"])
    owner = feed.Feed(hub, tmp_path/"idx", providers={}, growth=config(path), acquire=True, opener=responses())
    index = owner.indexes["education"]
    claim = hub.claim_batch

    def withdraw(*args):
        answer = claim(*args)
        assert "grant" in answer
        profile(path)
        owner._refresh()
        return answer

    monkeypatch.setattr(hub, "claim_batch", withdraw)
    assert index.read(acquire=True) is None and not index.journal.exists()
    assert index.withdrawn and index.read(acquire=True) is None
    with database(hub.path) as db:
        (reason, cost), = db.execute("SELECT reason,cost FROM discovery_attempts")
        assert reason == "interrupted_before_http" and decode(cost)["requests"] == 0


def test_withdrawal_does_not_revoke_a_second_feeds_witnessed_child(tmp_path):
    from test_d140_reference_guides import ANNUAL, ARCHIVE, INTRO, YEAR
    hub = _specialist(tmp_path, "freepint")
    path = tmp_path/"profile.json"
    profile(path, feed.INDEXES["freepint"])
    directory = f'{ARCHIVE}<ul class=plain><li><a href="{YEAR}">1999</a></li></ul>'
    replies = responses(RULES, (200, {}, directory.encode()), RULES, (200, {}, (ANNUAL + INTRO).encode()))
    dynamic = feed.Feed(hub, tmp_path/"idx", providers={}, acquire=True,
                        growth=config(path, "freepint"), opener=replies)
    with ThreadPoolExecutor(1) as readers:
        dynamic.once(readers)
        configured = feed.Feed(hub, tmp_path/"idx", providers={"freepint": "freepint"},
                               acquire=True, opener=responses())
        configured.once(readers)
        child, = set(configured.indexes) - {"freepint"}
        profile(path)
        dynamic.tick(readers)
        assert not dynamic.indexes and not configured.indexes[child].withdrawn
        assert feed.index_url(hub, child) == YEAR


def test_host_aliases_share_one_service_and_one_demand_read(tmp_path, monkeypatch):
    _, worker, opts = setup(tmp_path)
    worker.close()
    opts["providers"]["education"]["hosts"].append(urlsplit(feed.INDEXES["linguist"]).hostname)
    hub = Frontier(tmp_path/"new", data_kind="recorded", **opts)
    service = feed.Feed(hub, tmp_path/"idx", providers={"education":"education", "linguist":"education"},
                        acquire=True)
    with pytest.raises(ValueError):
        feed.Feed(hub, tmp_path/"other", providers={"linguist":"lsm"})
    service.learned_roots = {"education": "linguist"}
    service.page_sizes["linguist"] = 1
    seen = []

    def demand(idx):
        seen.append(idx.key)
        return 3, "needed"

    monkeypatch.setattr(service, "_demand", demand)
    slots = Slots(2)
    service.tick(slots)
    assert len(slots.calls) == 2 and len(seen) == 1


def test_restore_first_without_stealing_the_other_origin_turn(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    path = tmp_path/"idx"/"edu01"/"index.json"
    path.parent.mkdir(parents=True)
    path.touch()
    service = feed.Feed(hub, tmp_path/"idx", providers={"education":"education", "lsm":"lsm",
                                                        "edu01":"education"}, acquire=True)
    slots = Slots(2)
    service.tick(slots)
    assert slots.calls == [("edu01", False), ("lsm", True)]


def test_refill_rollback_keeps_entire_uncommitted_wave(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    service = feed.Feed(hub, tmp_path/"idx", providers={"education":"education"})
    rows = feed.candidates("education", EDUCATION)
    service.pending["education"] = list(rows)
    register = hub.register
    count = 0

    def fail(db, prepared):
        nonlocal count
        count += 1
        if count == 2:
            raise RuntimeError("rollback")
        return register(db, prepared)

    monkeypatch.setattr(hub, "register", fail)
    with pytest.raises(RuntimeError, match="rollback"):
        service.tick(None)
    with database(hub.path) as db:
        assert not db.execute("select 1 from tasks").fetchone()
    assert service.pending["education"] == rows
    monkeypatch.setattr(hub, "register", register)
    assert service.tick(None)["created"]["education"] == 2


def test_first_turn_accumulates_age_while_old_calendars_replay(tmp_path):
    owner = _owner(tmp_path)
    owner.strategies = {"education": "serial", "lsm": "directory"}
    owner.feedback = {"serial": {"score": .8}, "directory": {"score": .2}}
    owner._turns["education"] = 90
    owner._sequence = 100
    # A just-arrived origin does not preempt every existing waiting reader.
    assert owner._order(owner.indexes)[0] == "education"
    # Many intervening submissions. The first-turn bonus alone would be
    # too small to displace a rotation of publishers waiting ten turns.
    owner._sequence = 120
    owner._turns["education"] = 110
    assert owner._order(owner.indexes)[0] == "lsm"
    owner._turns["lsm"] = 121
    owner._sequence = 121
    assert owner._order(owner.indexes)[0] == "education"
    assert "lsm" not in owner._untried_since
