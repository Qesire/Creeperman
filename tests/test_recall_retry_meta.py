import hashlib
import json
import sqlite3

import pytest

from creeperman import recall_offline as lane
from creeperman.recall_retry_meta import RetryMetadata


@pytest.fixture
def retry():
    db = sqlite3.connect(":memory:")
    lane.start(db)
    job = dict(id="periodical-test", series="archive", doc_index=1, query_sha256="a"*64)
    db.execute("INSERT INTO retry VALUES(?, 3700, 'HTTP 500')", (job["id"],))
    db.commit()
    now = [100]
    cache = RetryMetadata(clock=lambda: now[0], wall=lambda: now[0])
    try:
        yield cache, db, job, now
    finally:
        db.close()


def test_retry_once_after_committed_cooldown(retry):
    c, db, job, now = retry
    assert c.remember(job, b"public", db)
    assert not c.remember(job, b"late", db)
    assert c.take(job, db) is None and c.has(job)
    now[0] = 3700
    for k, v in (("doc_index", 0), ("query_sha256", "b"*64), ("series", "other"), ("id", "z")):
        assert not c.has(dict(job, **{k:v}))
    assert c.take(job, db) == b"public"
    assert c.take(job, db) is None
    assert c.metrics()["raw_bytes"] == 0 and c.metrics()["hit"] == 1
    assert db.execute("SELECT count(*) FROM retry").fetchone() == (1,)
    assert not db.in_transaction


@pytest.mark.parametrize("change", [
    "UPDATE retry SET error='HTTP 503'", "UPDATE retry SET after_at=3701",
    "INSERT INTO done(id) VALUES('periodical-test')",
    "INSERT INTO control VALUES('provider_stop','HTTP 429')", "DELETE FROM retry",
])
def test_retry_invalidated(retry, change):
    c, db, job, now = retry
    assert c.remember(job, b"fixture", db)
    db.execute(change)
    db.commit()
    now[0] = 3700
    assert c.take(job, db) is None and c.metrics()["rejected"] == 1
    now[0] = 100
    assert not c.remember(job, b"fixture", db)


def test_expiration_and_size_limits(retry):
    c, db, job, now = retry
    assert not c.remember(job, b"A"*262145, db)
    for i in range(10):
        item = dict(job, id=f"unique-{i}")
        db.execute("INSERT INTO retry VALUES(?,3700,'HTTP 500')", (item["id"],))
        db.commit()
        assert c.remember(item, b"A"*262144, db)
    assert c.metrics()["raw_bytes"] == 2097152
    assert c.metrics()["evicted"] == 2
    now[0] = 4600
    assert c.metrics()["expired"] == 8
    assert c.metrics()["raw_bytes"] == 0


def test_normal_source_rechecks_public_status_and_sha(retry):
    c, db, job, now = retry
    payload = b" " * 3800
    meta = dict(metadata={"identifier":job["id"], "date":"1999-01-01"},
                files=[dict(name="test_djvu.txt",size=len(payload),
                            sha1=hashlib.sha1(payload).hexdigest())])
    raw = json.dumps(meta).encode()
    assert c.remember(job, raw, db)
    now[0] = 3701
    saved = c.take(job, db)
    def get(url, limit):
        return saved if "/metadata/" in url else payload
    info, *_ = lane.source(job, {"com"}, get)
    assert info["date_sha256"] == hashlib.sha256(raw).hexdigest()
    payload = b"X"*len(payload)
    with pytest.raises(ValueError, match="checksum"):
        lane.source(job, {"com"}, get)
    saved = json.dumps(dict(meta, is_dark=True)).encode()
    with pytest.raises(ValueError, match="restricted"):
        lane.source(job, {"com"}, get)
