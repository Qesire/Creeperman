"""Lane scheduling and exact retry evidence on synthetic data only."""
from contextlib import closing

import pytest

from creeperman import source_queue_groups as groups
from creeperman.source_queue import SourceQueue
from test_source_iso_version_backoff import attempt, task
from test_io_wait import test_inspection_parser_retry_preserves_cache_and_replay as _inspection


@pytest.mark.parametrize("reason", [
    "Little-endian and big-endian set size disagree",
    "Little-endian and big-endian logical block size disagree",
    "Multiple occurrences of PVD did not agree!",
])
@pytest.mark.parametrize("mode", ["exact", "missing", "changed", "other", "delay"])
def test_verified_iso_retry(tmp_path, reason, mode):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        waits = []
        for i in range(3):
            body = {"missing": None, "changed": b"different"}.get(mode, b"abc") if i == 1 else b"abc"
            waits.append(attempt(queue, clock, i, body=body, delay=93 if mode == "delay" else 60,
                                 reason=reason + (" extra" if mode == "other" else "")))
        expected = {"exact": [60, 120, 21600], "delay": [93, 93, 93]}
        assert waits == expected.get(mode, [60, 120, 240])


@pytest.mark.parametrize("fmt,reason", [
    ("iso9660", "unpack_from requires a buffer of at least 8 bytes for unpacking 8 bytes at offset 0 (actual buffer size is 2)"),
    ("iso9660", "unpack_from requires a buffer of at least 16 bytes for unpacking 16 bytes at offset 0 (actual buffer size is 0)"),
    ("pdf", "encrypted PDF requires an explicitly accessible original"),
])
def test_inspection_retry_is_scoped_to_the_owner(tmp_path, fmt, reason):
    _inspection(tmp_path / "owned", fmt, reason)
    clock = [100.]
    with closing(SourceQueue(tmp_path / "generic", clock=lambda: clock[0])) as queue:
        queue.enqueue(task(fmt))
        assert [attempt(queue, clock, i, fmt=fmt, body=None, reason=reason, phase="download")
                for i in range(3)] == [60] * 3


def test_small_large_lane_and_custody_cursor(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue, queue.db as db:
        db.execute("CREATE TEMP TABLE source_claim_custody(job TEXT PRIMARY KEY)")
        db.execute("CREATE TEMP TABLE source_claim_deferrals(job TEXT PRIMARY KEY)")
        for i, (priority, files) in enumerate([
            (8, [("pdf", 101)]), (8, [("text", 0)]), (8, [("pdf", 100)]),
            (8, [("text", 0), ("pdf", 111), ("iso9660", 50)]),
            (7, [("text", 0), ("iso9660", 101), ("pdf", 101)]), (6, [("pdf", 0)]),
        ]):
            key = str(i)
            db.execute("INSERT INTO source_record_lanes VALUES(?,?,?,0)", (key, priority, i))
            for k, (fmt, due) in enumerate(files):
                db.execute("""INSERT INTO source_record_members
                    (job,record_key,priority,state,available,format,size_unknown,created,attempts)
                    VALUES(?,?,?,'queued',?,?,1,0,0)""", (f"{i}-{k}", key, priority, due, fmt))
        db.execute("INSERT INTO source_claim_deferrals VALUES ('2-0'),('3-2')")
        db.execute("INSERT INTO source_claim_custody VALUES ('3-2'),('1-0')")

        def order(formats, **opts):
            seen, after = [], None
            while lane := groups.next_lane(db, formats, 100., after, **opts):
                after = (lane["priority"], lane["turn_seq"], lane["record_key"])
                assert after[2] not in seen
                seen.append(after[2])
            return seen

        assert order(["pdf"]) == ["2", "5"]
        assert order(["pdf", "iso9660"]) == ["2", "3", "5"]
        assert order(["pdf", "iso9660"], exclude_deferred=True) == ["5"]
        assert order(["pdf", "iso9660"], custody_only=True) == ["3"]
        assert not order(["pdf", "iso9660"], custody_only=True, exclude_deferred=True)


def test_storage_miss_short_page_is_not_read_twice(tmp_path, monkeypatch):
    original, calls = groups.member_batch, []

    def record(*args, **kwargs):
        rows = original(*args, **kwargs)
        calls.append(len(rows))
        return rows

    monkeypatch.setattr(groups, "member_batch", record)
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        def pull(identity, space):
            return queue.claim("reader", 1, ["pdf", "iso9660"], identity, storage={"available_bytes": space})
        first = pull("no-space", 0)
        assert first["storage"]["skipped_for_storage"] == 1
        assert pull("no-space", 2**30)["storage"] == first["storage"]
        assert calls == [1]
        assert len(pull("available", 2**30)["items"]) == 1
