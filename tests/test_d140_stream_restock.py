"""An edition shelf is shared across hosts. Actual network grants remain per-object."""
import pytest

from d140_document_support import ROBOTS
from d140_periodical_support import document, page
from d140_support import Fleet, cdx, responses
from test_d140_discovery import factory
from test_d140_publication import enabled

from creeperman.d140 import dispatch, publication
from creeperman.d140.common import database


def test_d112_release_whole_verified_page_even_when_owner_page_is_small(tmp_path):
    query = page(*(document(f"edition-{i}", title=f"Title {i}") for i in range(13)))
    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, query)))
    front = fleet.central
    front.publisher = publication.configure(front, dict(reserve_bytes=0))
    front.discovery["edition_buffer"] = {"low": 3, "high": 8}
    with database(front.path, write=True, schema=publication.DDL) as db:
        publication.initialize(db)
    owner.page = 2
    assert owner.tick()["state"] == "no_online_capacity"
    fleet.worker.tick()
    result = owner.tick()
    assert result["decisions"] == 13 and result["remaining"] == 0
    assert owner.tick()["state"] == "awaiting_supply"
    assert feeder.tick()["created"] == 13
    assert owner.tick()["state"] == "buffered"
    with database(front.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM published").fetchone()[0] == 13


def test_two_watermarks_stop_at_high_and_refill_only_after_crossing_low(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    front = f.central
    front.discovery = dict(low=1, high=2, online_s=600, edition_buffer=dict(low=2500, high=4800))
    online = {"w": ["periodical"], "peer": ["periodical"]}
    counts = iter([10, 2700, 4800, 4700, 2500, 2499])
    def depth(*a, **k):
        total = next(counts)
        return dict(w=0, peer=0), total, max(0, 4800-total)
    monkeypatch.setattr(dispatch, "depth", depth)
    monkeypatch.setattr(publication, "room", lambda f: 3000)
    with database(front.path, write=True) as db:
        assert publication.cover(front, db, f.now, online, "catalog") == (1, 2)
        assert publication.cover(front, db, f.now, online, "periodical") == (1250, 2400)
        for n in (3000, 2100, 0, 0, 0, 2301):
            assert publication.demand(front, db, f.now, ["periodical"], online, {}, None)[0] == n
        monkeypatch.setattr(publication, "room", lambda f: 0)
        assert publication.demand(front, db, f.now, ["periodical"], online, {}, None) == (0, "disk_pressure")


def test_parallel_forecast_is_next_completion_not_a_second_whole_transfer(tmp_path):
    f = enabled(Fleet(tmp_path))
    f.enqueue(cdx("real.org"), online=True)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE origin_windows SET width=8")
        db.execute("UPDATE provider_feedback SET duration=4,delay=4")
        db.execute("UPDATE providers SET busy_until=?,active='metadata-grant'", (f.now+60,))
        db.executemany("INSERT INTO origin_grants VALUES(?,'provider',?)",
                       [(str(i), f.now+60) for i in range(8)])
    result = f.central.claim_batch("w", f.claim())
    assert result["retry_after_s"] == pytest.approx(.5) and not result["tasks"]
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (f.now+10,))
    assert f.central.claim_batch("w", f.claim())["retry_after_s"] >= 10
