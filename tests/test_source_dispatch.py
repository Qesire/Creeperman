from contextlib import closing
import sqlite3

from creeperman import source_dispatch
from creeperman.source_frontier import Frontier

from test_source_supply_planner import config, empty_catalog
from creeperman.source_watch import tick


def test_waiting_native_candidate_granted_before_catalog_with_recent_share(tmp_path):
    db_path = tmp_path / "frontier.sqlite"
    with closing(Frontier(db_path)) as frontier:
        frontier.init(config())
        source_dispatch.initialize(frontier.db)
        with frontier.db:
            for idx in range(3):
                assert source_dispatch.admit_local(frontier.db, "discover_collection", "prior:" + str(idx))
            source_dispatch.offer_local(frontier.db, "consume_remaining_scope", "exact-job:0")

        def discover():
            return tick(frontier, {}, ["ia"], daily_budget=1, interval=0, refresh=0,
                        scan_limit=128, fetch=empty_catalog, detail_providers=[])

        waiting = discover()
        assert waiting["attempted"] == 0
        assert any(wait["reason"] == "shared_dispatch_wait" for wait in waiting["catalog_admission_waits"])
        assert source_dispatch.admit(db_path, "consume_remaining_scope", "exact-job:0")
        assert source_dispatch.admit(db_path, "consume_remaining_scope", "exact-job:0")
        assert discover()["attempted"] == 1
        with closing(sqlite3.connect(db_path)) as db:
            grants = db.execute("SELECT action,candidate FROM source_dispatch_grants ORDER BY seq DESC").fetchall()
        task_id = frontier.db.execute("SELECT task_id FROM attempts").fetchone()[0]
        assert grants[:2] == [("discover_collection", task_id), ("consume_remaining_scope", "exact-job:0")]

def test_expired_offer_cannot_block_native_work():
    with closing(sqlite3.connect(":memory:")) as db:
        source_dispatch.initialize(db)
        with db:
            assert source_dispatch.admit_local(db, "discover_collection", "first", now=1)
            source_dispatch.offer_local(db, "bind_original", "abandoned", now=1)
            assert not source_dispatch.admit_local(db, "discover_collection", "second", now=2)
            assert source_dispatch.admit_local(db, "discover_collection", "second", now=7)
            assert source_dispatch.summary(db, now=7)["pending_offers"]["bind_original"] == 0
