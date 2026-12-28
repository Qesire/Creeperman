"""Directory replay, staging and first publication under multi-origin contention."""
from concurrent.futures import Future
from copy import copy

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed
from creeperman.d140.common import database
from test_d140_directory_feed import EDUCATION, LSM
from test_d140_feed_fairness import Slots, _owner

THREE = EDUCATION + b'<a href="/awards/past/r0599-09.shtml">Three</a>'


class CountScans(dict):
    scans = 0

    def items(self):
        self.scans += 1
        return super().items()


class Immediate(Slots):
    """Finish the first catalog inside submit, leaving any peers pending."""
    def submit(self, read, *, acquire):
        future = super().submit(read, acquire=acquire)
        if read.__self__.key == "education":
            future.set_result(THREE)
        return future


def _expanded(root):
    owner = _owner(root)
    owner.pending = CountScans(lsm=[])
    # Model many already visited calendar pages and the last waiting siblings.
    for i in range(1100):
        index = copy(owner.indexes["education"])
        index.key = f"learned-{i}"
        owner.indexes[index.key] = index
        owner.learned_roots[index.key] = "calendar"
        if i < 1000:
            owner.pending[index.key] = []
    return owner


def test_full_inflight_page_needs_no_staging_scan(tmp_path):
    owner = _expanded(tmp_path)
    owner.page_sizes["calendar"] = 10
    active = owner.futures["education"] = Future()
    owner._readers.add(active)
    pool = Slots(4)
    result = owner.tick(pool)
    assert result["pending"]["learned-1099"] == "prefetched"
    assert not pool.calls and not owner.pending.scans


def test_many_waiting_siblings_share_one_count_and_refresh_it_next_tick(tmp_path):
    owner = _expanded(tmp_path)
    owner.pending["education"] = feed.candidates("education", THREE)
    owner.pending["lsm"] = feed.candidates("lsm", LSM)
    pool = Slots(4)
    visited = {"education": 3, "lsm": 1}
    first = owner.tick(pool, visited=visited)
    assert not pool.calls and owner.pending.scans == 1
    assert first["pending"]["learned-1099"] == "prefetched"
    owner.pending["education"].pop()
    owner.tick(pool, visited=visited)
    assert owner.pending.scans == 2
    # Another catalog's item does not count towards this one's deficit.
    assert pool.calls == [("eduearly", True)]


def test_immediate_completion_and_deferred_fill_update_the_same_count(tmp_path):
    owner = _owner(tmp_path)
    owner.pending = CountScans()
    pool = Immediate(4)
    result = owner.tick(pool)
    assert owner.pending.scans == 1
    assert pool.calls == [("education", True), ("lsm", True)]
    assert result["pending"]["eduearly"] == "prefetched"
    assert result["created"]["education"] == 3
    assert owner._staged["calendar"] == 0


def test_duplicate_skip_and_later_failure_leave_exact_staged_inventory(tmp_path, monkeypatch):
    owner = _owner(tmp_path)
    hub = owner.hub
    row = feed.candidates("education", THREE)[0]
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "education", "education", row))
        db.execute("UPDATE tasks SET state='PRODUCED'")
    register, calls = hub.register, []

    def fail_second(db, prepared):
        calls.append(prepared[0]["source_url"])
        if len(calls) == 2:
            raise ValueError("bad second item")
        return register(db, prepared)

    monkeypatch.setattr(hub, "register", fail_second)
    pool = Immediate(4)
    owner.tick(pool)
    assert len(calls) == 2 and "education" in owner.problems
    assert owner._staged["calendar"] == len(owner.pending["education"]) == 2
    assert owner._unusable["calendar"] == 2
    assert owner._page_room("education", 1, [])
    owner._staged = None
    assert owner._page_room("education", 1, [])
    # Both next calendars can now search while the failed tail is retained.
    assert pool.calls == [("education", True), ("lsm", True), ("eduearly", True),
                          ("edu00", True), ("edu01", True)]


def test_duplicate_only_calendars_cannot_delay_other_providers_first_publication(tmp_path, monkeypatch):
    owner = _owner(tmp_path)
    hub = owner.hub
    rows = feed.candidates("education", EDUCATION)
    with database(hub.path, write=True) as db:
        for item in rows:
            hub.register(db, feed.prepare(hub, "education", "education", item))
        db.execute("UPDATE tasks SET state='PRODUCED'")
    for key in ("education", "eduearly", "edu00", "edu01"):
        owner.pending[key] = list(rows)
    owner.pending["lsm"] = feed.candidates("lsm", LSM)
    sequence, fill = [], owner._fill

    def record(index, pending, **kwargs):
        count = fill(index, pending, **kwargs)
        sequence.append((index.key, count))
        return count

    monkeypatch.setattr(owner, "_fill", record)
    result = owner.tick(None)
    assert sequence == [("education", 0), ("lsm", 1), ("eduearly", 0), ("edu00", 0), ("edu01", 0)]
    assert sum(result["created"].values()) == 1 and not any(result["pending"].values())
    with database(hub.path) as db:
        assert [r[0] for r in db.execute("SELECT provider FROM tasks WHERE state='READY'")] == ["lsm"]


def test_replay_preserves_reader_priority_and_the_order_within_each_origin(tmp_path):
    owner = _owner(tmp_path)
    owner.futures["education"] = Future()
    owner.futures["education"].set_result(THREE)
    owner.pending.update(eduearly=[{}], lsm=[{}])
    owner.indexes["edu01"].restored = True
    assert owner._order(owner.indexes) == ["education", "eduearly", "lsm", "edu01", "edu00"]


def test_single_provider_still_publishes_a_full_wave(tmp_path):
    owner = _owner(tmp_path)
    owner.pending = {key: [] for key in owner.indexes}
    owner.pending["education"] = list(reversed(feed.candidates("education", THREE)))
    assert owner.tick(None)["created"]["education"] == 3
