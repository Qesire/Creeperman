"""An oversized parser result must not starve later capture evidence."""
import hashlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from creeperman import source_capture_evidence as evidence
from creeperman import source_capture_feed as feed
from creeperman.store import MAX_OBJECT


@pytest.fixture
def lane():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""
        ATTACH ':memory:' AS evidence;
        CREATE TABLE evidence.screens(job TEXT, digest TEXT, state TEXT, next_at REAL,
                                      report TEXT, PRIMARY KEY(job,digest));
        CREATE TABLE source_capture_parser_feed(seq INTEGER PRIMARY KEY, job TEXT,
                                                review_state TEXT, digest TEXT);
        CREATE TABLE source_reviews(job TEXT PRIMARY KEY, manifest TEXT);
        CREATE TABLE source_jobs(id TEXT PRIMARY KEY, task TEXT, manifest TEXT);
    """)
    for seq, job, size in [(1, "large", MAX_OBJECT + 1), (2, "small", 50)]:
        digest = hashlib.sha256(job.encode()).hexdigest()
        db.execute("INSERT INTO source_capture_parser_feed VALUES(?,?,'review_pending',?)",
                   (seq, job, digest))
        review = {"result": {"sha256": "b" * 64}, "policy_sha256": "c" * 64}
        db.execute("INSERT INTO source_reviews VALUES(?,?)", (job, json.dumps(review)))
        manifest = {"result": {"sha256": digest, "bytes": size}}
        db.execute("INSERT INTO source_jobs VALUES(?,'{}',?)", (job, json.dumps(manifest)))
    db.commit()
    obj = SimpleNamespace(db=db, hub=Path("."), now=100.0)
    obj.clock = lambda: obj.now
    obj._feed_row = lambda kind: feed.parser(db, obj.now, evidence.SCREEN_REVISION, indexed=True)
    obj.screen = lambda job, *args, **kwargs: job
    try:
        yield obj
    finally:
        db.close()


def scan(lane):
    return evidence.CaptureEvidence._scan_sources(lane, None, lambda: False)


def test_oversize_retries_without_starving_later_work(lane):
    failure = scan(lane)
    assert failure["state"] == "parser_error"
    assert failure["error"] == "invalid object size"
    assert failure["review_sha256"] == "b" * 64
    assert failure["review_policy_sha256"] == "c" * 64
    assert lane.db.execute("SELECT next_at FROM evidence.screens").fetchone()[0] == 1000
    assert scan(lane) == "small"
    lane.now = 999.99
    assert scan(lane) == "small"
    lane.now = 1000
    assert scan(lane)["state"] == "parser_error"
    assert lane.db.execute("SELECT count(*) FROM evidence.screens").fetchone()[0] == 1


def test_oversize_retry_rechecks_review_changes(lane):
    scan(lane)
    lane.db.execute("UPDATE source_reviews SET manifest='{}' WHERE job='large'")
    assert scan(lane)["state"] == "parser_error"


def test_size_boundary_and_invalid_digest(lane):
    lane.db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.result.bytes',?)", (MAX_OBJECT,))
    assert scan(lane) == "large"
    lane.db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.result.sha256','bad')")
    with pytest.raises(ValueError, match="invalid object hash"):
        scan(lane)
    assert lane.db.execute("SELECT count(*) FROM evidence.screens").fetchone()[0] == 0
