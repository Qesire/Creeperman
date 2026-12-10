from contextlib import closing
from datetime import datetime, timezone

from creeperman import source_deferred_details as details
from creeperman.source_frontier import Frontier, spec
from creeperman.source_watch import _legacy_deferred_details


def test_deferred_index_resumes_and_preserves_rank_and_eligibility(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        db = frontier.db
        rows = [
            ("ia", "favored", "catalog-family", 100, 0),
            ("ia", "cooldown", "catalog-family", 90, 0),
            ("ia", "depth", "catalog-family", 75, 2),
            ("ia", "different-family", "different", 70, 0),
            ("zenodo", "123", "catalog-family", 10, 0),
        ]
        with db:
            for provider, key, family, priority, depth in rows:
                frontier.propose("test-parent", spec(provider, "detail", key), family, depth, priority, "fixture")
            frontier.enqueue(spec("ia", "detail", "favored"), "catalog-family", 0, 100,
                             "test-parent", "fixture")
        details.initialize(db)
        assert not details.backfill(db, limit=2)
        with db:
            frontier.propose("late-parent", spec("ia", "detail", "recent"),
                             "catalog-family", 1, 13, "fixture")
        while not details.backfill(db, limit=2):
            pass
        providers, families = ["ia", "zenodo"], ["catalog-family"]
        now = datetime.now(timezone.utc).timestamp()
        for cooled, max_depth in [(False, None), (False, 1), (True, 1)]:
            if cooled:
                with db:
                    db.execute("INSERT INTO cooldown VALUES(?,?)", ("ia", now + 60))
            expected = _legacy_deferred_details(db, providers, families, now, max_depth)
            candidates = details.ranked(db, providers, families, now, max_depth)
            assert [tuple(row) for row in details.rows(db, candidates)] == [tuple(row) for row in expected]
        with db:
            db.execute("DELETE FROM cooldown")
            first = _legacy_deferred_details(db, providers, families, now, None)[0]
            frontier.enqueue(spec("ia", "detail", "cooldown"), "catalog-family", 0, 90,
                             "test-parent", "fixture")
        assert all(row["child"] != first["child"] for row in details.rows(
            db, details.ranked(db, providers, families, now, None)))
