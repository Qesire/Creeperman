"""Historical IA searches must not be rescanned for each collection week."""
from contextlib import closing
from datetime import date, timedelta
import json

from creeperman.source_frontier import Frontier, digest, spec
from creeperman.source_supply_planner import _collection_week_checkpoints, query_for


def _task(db, query, *, page=1, state="parsed", **kwargs):
    task = spec("ia", "search", query, page=page, **kwargs)
    key = digest(task)
    db.execute("""INSERT INTO tasks VALUES(?,'ia','search',?,'directories',0,5,?,1)""",
               (key, json.dumps(task), state))
    return key


def _plan(db, collection, week=None):
    recipe = dict(kind="collection-inventory", goal="internet-directory", year=1999, collection=collection)
    if week:
        recipe["added_week"] = week.isoformat()
    query = query_for("ia", recipe)
    key = _task(db, query)
    db.execute("INSERT INTO source_supply_plans VALUES(?,'ia',?,?,?,1)",
               (key, query, key, json.dumps(recipe)))
    return query


def test_failed_page_needs_a_real_retry_before_advancing(tmp_path):
    monday = date(2026, 12, 7)
    with closing(Frontier(tmp_path / "catalog.sqlite")) as f, f.db as db:
        _plan(db, "fixture-software")
        query = _plan(db, "fixture-software", monday)
        _task(db, query, page=2, state="http_error")
        _task(db, query, page=2, revisit=10)
        _plan(db, "fixture-texts")
        latest = monday + timedelta(weeks=2)
        expected = {("fixture-software", 1999): monday, ("fixture-texts", 1999): latest}
        assert dict(_collection_week_checkpoints(db, latest)) == expected
        _task(db, query, page=2, retry=1)
        expected["fixture-software", 1999] += timedelta(weeks=1)
        assert dict(_collection_week_checkpoints(db, latest)) == expected


def test_checkpoint_work_does_not_scale_with_irrelevant_search_history(tmp_path):
    monday = date(2026, 12, 7)
    with closing(Frontier(tmp_path / "catalog.sqlite")) as f, f.db as db:
        for i in range(12):
            _plan(db, f"fixture-{i}")

        def measured():
            ticks = 0

            def progress():
                nonlocal ticks
                ticks += 1
                return 0

            db.set_progress_handler(progress, 100)
            try:
                return dict(_collection_week_checkpoints(db, monday)), ticks
            finally:
                db.set_progress_handler(None, 0)

        before, base = measured()
        for i in range(2048):
            _task(db, f'collection:"irrelevant-{i}"')
        after, cost = measured()
        assert len(before) == 12 and before == after
        # Tolerate differences in SQLite bookkeeping, but not a full prefix
        # scan per plan (over 1,400 additional callbacks for this fixture).
        assert cost <= 2 * base + 25
