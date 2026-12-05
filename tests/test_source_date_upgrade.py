"""Replay a real SQLite upgrade using only retained synthetic metadata."""
from contextlib import closing
import json

from creeperman import source_candidates, source_queue_relevance, source_semantics
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


def test_native_date_upgrade_wakes_old_blocked_queue_without_fetch_or_receipt_rewrite(tmp_path, monkeypatch):
    source = tmp_path / "source.sqlite"
    state = tmp_path / "consumer"
    payload = {"id": 902, "metadata": {"title": "Regional web archive", "publication_date": "2026-01-01",
        "dates": [{"type": "Collected", "start": "1996-01-01", "end": "1998-12-31"}]},
        "files": [{"key": "capture.cdxj", "links": {
            "self": "https://zenodo.org/api/records/902/files/capture.cdxj/content"}, "size": 100}]}
    with closing(Frontier(source)) as frontier:
        frontier.init({"schema": "source-frontier-v1", "seeds": [
            {"family": "synthetic-date-upgrade", "provider": "zenodo", "action": "detail", "key": "902"}]})
        frontier.run(providers=["zenodo"], limit=1, interval=0,
                     fetch=lambda _: (200, {}, canonical(payload)), sleeper=lambda _: None)
        receipts = [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")]
        bodies = [tuple(row) for row in frontier.db.execute("SELECT * FROM bodies")]
        with closing(SourceQueue(state, source)) as queue:
            assert queue.intake()["enqueued"] == 1
            job, task = queue.db.execute("SELECT id,task FROM source_jobs").fetchone()
            current = source_semantics.describe
            def previous_adapter(record, *, catalog=None):
                record = {**record, "date_fields": []}
                parent = {**catalog, "date_fields": []} if catalog else None
                return current(record, catalog=parent)
            with monkeypatch.context() as old:
                old.setattr(source_semantics, "describe", previous_adapter)
                decision = queue.admission(json.loads(task))
                assert decision["reason"] == "target_coverage_unknown"
                with queue.db:
                    source_queue_relevance.record(queue, job, decision)
                    queue.db.execute("DELETE FROM source_relevance_rechecks")
                    queue.db.execute("UPDATE creeperman_schema_versions SET version='1' WHERE name='source-queue-relevance'")
                assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "relevance_blocked"
            with frontier.db:
                frontier.db.execute("UPDATE source_candidate_semantics SET state='unknown',core_years='[]'")
                frontier.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.SEMANTICS_CURSOR,))
        feed_before = frontier.db.execute("SELECT max(seq) FROM source_file_changes").fetchone()[0]
    with closing(Frontier(source)) as frontier:
        while not source_candidates.refresh_semantics(frontier, limit=1)["complete"]:
            pass
        assert source_candidates.refresh_semantics(frontier)["scanned"] == 0
        assert frontier.db.execute("SELECT max(seq) FROM source_file_changes").fetchone()[0] > feed_before
        assert "overlap" in {row[0] for row in frontier.db.execute("SELECT state FROM source_candidate_semantics")}
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")] == receipts
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM bodies")] == bodies
        with closing(SourceQueue(state, source)) as queue:
            assert queue.db.execute("SELECT count(*) FROM source_relevance_rechecks").fetchone()[0] == 1
            queue.intake()
            assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "queued"
            assert queue.db.execute("SELECT task FROM source_jobs").fetchone()[0] == task
            assert len(queue.claim("fixture", 1, ["cdxj"], "upgrade")["items"]) == 1
