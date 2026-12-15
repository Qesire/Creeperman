"""Deterministic local publication races. No worker, network or production state."""
import gzip
import hashlib
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from creeperman import recall_publication as pub

D = "a" * 64
KEY = (1999, "www.test.org")


def commit(root, keys, digest=D):
    with closing(sqlite3.connect(root / "recall.sqlite3")) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS batches(digest TEXT PRIMARY KEY, n INTEGER, at INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS sightings(seq INTEGER, y INTEGER, h TEXT, digest TEXT)")
        db.execute("INSERT INTO batches VALUES (?,?,?)", (digest, len(keys), 123))
        db.executemany("INSERT INTO sightings VALUES (?,?,?,?)",
                       [(i, y, h, digest) for i, (y, h) in enumerate(keys, 1)])


def publish(root, snapshot, keys, pace=None, **kwargs):
    name = snapshot + ".jsonl.gz"
    rows = [dict(year=y or None, hostname=h) for y, h in keys]
    data = gzip.compress(b"".join(json.dumps(r).encode() + b"\n" for r in rows))
    (root / name).write_bytes(data)
    latest = dict(snapshot=snapshot, file=name, sha256=hashlib.sha256(data).hexdigest())
    latest.update(kwargs)
    (root / "latest.json").write_text(json.dumps(latest))
    (root / "pace.json").write_text(json.dumps(dict(snapshot=pace or snapshot)))
    return rows


def clock(monkeypatch, on_poll):
    waits = []

    def advance(duration):
        waits.append(duration)
        on_poll(len(waits))

    monkeypatch.setattr(pub, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=advance))
    return waits


def test_commit_old_report_lag_then_concurrent_publication(tmp_path, monkeypatch):
    extra = (2000, "extra.org")
    publish(tmp_path, "old", [extra])
    result = []
    decoded = []
    original = pub._decode

    def decode(blob, expected):
        decoded.append(blob)
        return original(blob, expected)

    def step(index):
        if index == 1:
            commit(tmp_path, [KEY])
        if index == 4:
            commit(tmp_path, [extra], "b" * 64)
            result.extend(publish(tmp_path, "both", [extra, KEY], pace="old"))
        if index == 5:
            (tmp_path / "pace.json").write_text('{"snapshot":"both"}')

    monkeypatch.setattr(pub, "_decode", decode)
    waits = clock(monkeypatch, step)
    latest, pace, rows = pub.wait_for_publication(tmp_path, D, {KEY}, timeout=7, poll=1)
    assert latest["snapshot"] == pace["snapshot"] == "both"
    assert rows == result and len(decoded) == 2 and len(waits) == 5


def test_derived_keys_deduplicate_and_support_undated(tmp_path):
    commit(tmp_path, [KEY, KEY, (0, "undated.org"), (1999, "")])
    expected = publish(tmp_path, "v", [KEY, (0, "undated.org")])
    assert pub.wait_for_publication(tmp_path, D, None, timeout=0)[2] == expected


def test_unrelated_batch_cannot_satisfy_wait_and_no_db_created(tmp_path):
    with pytest.raises(TimeoutError, match="batch=unseen"):
        pub.wait_for_publication(tmp_path, D, {KEY}, timeout=0)
    assert not list(tmp_path.iterdir())
    commit(tmp_path, [KEY], "b" * 64)
    publish(tmp_path, "older", [KEY], payloads=1)
    with pytest.raises(TimeoutError, match="batch not committed"):
        pub.wait_for_publication(tmp_path, D, {KEY}, timeout=0)
    commit(tmp_path, [KEY])
    with pytest.raises(TimeoutError, match="predates batch"):
        pub.wait_for_publication(tmp_path, D, {KEY}, timeout=0)


def test_checksum_precedes_decompression_and_can_recover(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    expected = publish(tmp_path, "current", [KEY])
    path = tmp_path / "current.jsonl.gz"
    good = path.read_bytes()
    path.write_bytes(b"corrupt")
    with pytest.raises(TimeoutError, match="sha256 mismatch"):
        pub.wait_for_publication(tmp_path, D, None, timeout=0)
    clock(monkeypatch, lambda i: path.write_bytes(good))
    assert pub.wait_for_publication(tmp_path, D, None, timeout=2, poll=1)[2] == expected


def test_missing_keys_timeout_bounds_and_diagnostics(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    publish(tmp_path, "wrong", [(1998, KEY[1])])
    waits = clock(monkeypatch, lambda i: None)
    with pytest.raises(TimeoutError) as error:
        pub.wait_for_publication(tmp_path, D, None, timeout=5, poll=2)
    assert waits == [2, 2, 1]
    assert all(s in str(error.value) for s in (D, "n=1,at=123", "latest=wrong", "missing_keys=1/1", KEY[1]))


def test_snapshot_changes_during_decode(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    publish(tmp_path, "first", [KEY])
    original = pub._decode
    result = []

    def race(blob, keys):
        if not result:
            result.extend(publish(tmp_path, "second", [KEY, (2000, "second.org")]))
        return original(blob, keys)

    monkeypatch.setattr(pub, "_decode", race)
    clock(monkeypatch, lambda i: None)
    latest, pace, rows = pub.wait_for_publication(tmp_path, D, {KEY}, timeout=2, poll=1)
    assert latest["snapshot"] == pace["snapshot"] == "second" and rows == result


def test_bad_gzip_with_valid_checksum_only_decoded_once(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    broken = b"not a gzip stream"
    publish(tmp_path, "bad", [KEY], sha256=hashlib.sha256(broken).hexdigest())
    (tmp_path / "bad.jsonl.gz").write_bytes(broken)
    calls = []
    original = pub._decode

    def count(blob, keys):
        calls.append(blob)
        return original(blob, keys)

    monkeypatch.setattr(pub, "_decode", count)
    clock(monkeypatch, lambda i: None)
    with pytest.raises(TimeoutError, match="snapshot decode failed"):
        pub.wait_for_publication(tmp_path, D, None, timeout=3, poll=1)
    assert calls == [broken]



def test_no_payload_reads_while_older_snapshot_visible(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    publish(tmp_path, "old", [], payloads=0)
    calls = []
    original = pub._published_keys

    def observed(*args):
        calls.append(1)
        return original(*args)

    def step(i):
        assert not calls
        if i == 1:
            publish(tmp_path, "latest", [KEY], payloads=1, pace="old")
        if i == 2:
            (tmp_path / "pace.json").write_text('{"snapshot":"latest"}')

    monkeypatch.setattr(pub, "_published_keys", observed)
    clock(monkeypatch, step)
    assert pub.wait_for_publication(tmp_path, D, None, timeout=3, poll=1)[0]["snapshot"] == "latest"
    assert calls == [1]


def test_paged_sightings_match_original_and_detect_missing_sequence(tmp_path):
    keys = [KEY, (0, "extra.org"), (1996, ""), KEY, (1999, "other.org")]
    commit(tmp_path, keys)
    assert pub._published_keys(tmp_path, D, len(keys), page=2) == {k for k in keys if k[1]}
    with closing(sqlite3.connect(tmp_path / "recall.sqlite3")) as db, db:
        db.execute("DELETE FROM sightings WHERE seq=3")
    with pytest.raises(ValueError, match="non-contiguous"):
        pub._published_keys(tmp_path, D, len(keys), page=2)

def test_rename_missed_while_service_was_active(tmp_path, monkeypatch):
    commit(tmp_path, [KEY])
    payload = b"new inbox receipt"
    digest = hashlib.sha256(payload).hexdigest()
    (tmp_path / "inbox").mkdir()
    (tmp_path / "inbox" / (digest + ".jsonl.gz")).write_bytes(gzip.compress(payload))
    calls = []
    waits = clock(monkeypatch, lambda i: None)
    state = lambda: "activating" if len(waits) < 2 else "inactive"
    action = pub.ensure_scan(tmp_path, digest, state, lambda: calls.append(1), timeout=4, poll=1)
    assert action == "requested" and calls == [1] and len(waits) == 2


def test_already_ingested_does_not_restart(tmp_path, monkeypatch):
    commit(tmp_path, [KEY], "b" * 64)
    waits = clock(monkeypatch, lambda i: commit(tmp_path, [KEY]))
    assert pub.ensure_scan(tmp_path, D, lambda: "active", pytest.fail, timeout=3, poll=1) == "committed"
    assert len(waits) == 1


def test_corrupt_upload_or_failed_service_never_triggers(tmp_path):
    commit(tmp_path, [KEY], "b"*64)
    (tmp_path / "inbox").mkdir()
    (tmp_path / "inbox" / (D + ".jsonl.gz")).write_bytes(gzip.compress(b"other"))
    with pytest.raises(ValueError, match="digest"):
        pub.ensure_scan(tmp_path, D, lambda: "inactive", pytest.fail, timeout=0)
    with pytest.raises(RuntimeError):
        pub.ensure_scan(tmp_path, D, lambda: "failed", pytest.fail, timeout=0)
    with pytest.raises(TimeoutError):
        pub.ensure_scan(tmp_path, D, lambda: "activating", pytest.fail, timeout=0)
