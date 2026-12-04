"""Bounded custody maintenance over explicit, isolated synthetic history."""
from contextlib import closing
import hashlib

from creeperman import source_cache
from creeperman.source_queue import SourceQueue


def copies(queue, count):
    """Small real object copies; both registered nodes have byte-identical data."""
    identities = []
    with queue.db:
        for number in range(count):
            raw = f"synthetic custody object {number:06d}\n".encode()
            original = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
            identities.append(original["sha256"])
            for worker in ("donor", "receiver"):
                root = queue.state / worker / "objects"
                root.mkdir(parents=True, exist_ok=True)
                path = root / original["sha256"]
                path.write_bytes(raw)
                source_cache.register(queue.db, original, {**original, "worker": worker, "path": str(path)},
                                      receipt_id=f"synthetic:{number}:{worker}", now=queue.clock())
    return identities


def history(queue, count):
    with queue.db:
        queue.db.executemany("INSERT INTO source_jobs(id,task,priority,state,created,available) "
                             "VALUES(?,'{\"format\":\"archive-tar\",\"origin_family\":\"synthetic-history\"}',0,'parsed',0,0)",
                             ((f"synthetic-old-{n}",) for n in range(count)))
        queue.db.executemany("INSERT INTO source_cache_jobs(job,sha) VALUES(?,?)",
                             ((f"synthetic-old-{n}", hashlib.sha256(f"old-{n}".encode()).hexdigest()) for n in range(count)))


def test_unrelated_job_history_does_not_make_custody_checks_full_scans(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        history(queue, 10_000)
        copies(queue, 4)
        steps = 0

        def count_steps():
            nonlocal steps
            steps += 1000
            return 0

        queue.db.set_progress_handler(count_steps, 1000)
        try:
            result = source_cache.maintain(queue, "donor", 1, [])
        finally:
            queue.db.set_progress_handler(None, 0)
        assert len(result["releases"]) == 4
        # VM work, not a wall-clock assertion. A missing reverse SHA index
        # performs hundreds of thousands of steps on this exact history.
        assert steps < 10_000


def test_busy_early_release_authorizations_do_not_hide_later_work(tmp_path):
    with closing(SourceQueue(tmp_path, clock=lambda: 100)) as queue:
        copies(queue, 260)
        first = source_cache.maintain(queue, "donor", 1, [])["releases"]
        assert len(first) == 128
        busy = [row["sha256"] for row in first]
        # Keep all first-generation grants earlier than the following grants.
        queue.clock = lambda: 200
        second = source_cache.maintain(queue, "donor", 1, busy)["releases"]
        assert len(second) == 128
        # No pressure / no new grants: replay the existing actionable tail.
        third = source_cache.maintain(queue, "donor", 0, busy)["releases"]
        assert {row["release_id"] for row in third} == {row["release_id"] for row in second}
        assert queue.db.execute("SELECT count(*) FROM source_cache_releases").fetchone()[0] == 256


def test_candidate_pages_preserve_size_priority_and_skip_busy_prefix(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        identities = copies(queue, 260)
        # Equal-sized items exercise the second index key across pages.
        expected = sorted(identities)
        busy = expected[:190]
        result = source_cache.maintain(queue, "donor", 1, busy)["releases"]
        assert [row["sha256"] for row in result] == expected[190:]
        assert all((queue.state / "receiver" / "objects" / sha).is_file() for sha in identities)


def test_index_upgrade_preserves_receipts_without_replaying_history(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        copies(queue, 2)
        before = [tuple(row) for row in queue.db.execute("SELECT * FROM source_cache_receipts ORDER BY id")]
        with queue.db:
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-cache-access'")
            for name in ("source_cache_jobs_content", "source_cache_worker_size", "source_cache_releases_order"):
                queue.db.execute("DROP INDEX " + name)
            queue.db.execute("CREATE INDEX source_cache_worker ON source_cache_locations(worker,state,sha)")
            queue.db.execute("CREATE INDEX source_cache_releases_pending ON source_cache_releases(worker,state)")

    def forbid_replay(db):
        raise AssertionError("an index upgrade must not replay all acquisitions")

    monkeypatch.setattr(source_cache, "seed", forbid_replay)
    with closing(SourceQueue(tmp_path)) as queue:
        assert [tuple(row) for row in queue.db.execute("SELECT * FROM source_cache_receipts ORDER BY id")] == before
        assert len(source_cache.maintain(queue, "donor", 1, [])["releases"]) == 2
        names = {row[0] for row in queue.db.execute("SELECT name FROM sqlite_schema WHERE type='index'")}
        assert "source_cache_jobs_content" in names
        assert not names.intersection({"source_cache_worker", "source_cache_releases_pending"})
