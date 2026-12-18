"""Regression tests for repeated exclusions across SQLite grouping checkpoints."""
from contextlib import closing
import json
import sqlite3

import pytest

from creeperman import source_review as sr
from creeperman.core import canonical, sha
from test_source_review import cdx, parsed, review


BAD = "strange.notarealtld"
OTHER = "other.notarealtld"


@pytest.fixture(autouse=True)
def grouped(monkeypatch):
    sr.close_contexts()
    monkeypatch.setattr(sr, "CHECKPOINT_RECORDS", 1)
    monkeypatch.setattr(sr, "CHECKPOINT_SECONDS", 10**8)
    yield
    sr.close_contexts()


def test_same_exclusion_across_70_checkpoints_stays_integer_and_validates(tmp_path):
    parts = parsed(tmp_path, cdx(BAD) * 70)
    manifest, rows = review(parts)
    row, = rows
    assert row["record_type"] == "exclusion" and row["first_record_line"] == 1
    assert type(row["records"]) is int and row["records"] == 70
    assert manifest["stats"]["excluded_records"] == manifest["stats"]["reviewed_records"] == 70
    assert "exclusion_grouping" not in manifest


def test_unequal_groups_add_incoming_counts_and_keep_first_occurrence(tmp_path, monkeypatch):
    monkeypatch.setattr(sr, "CHECKPOINT_RECORDS", 3)
    raw = cdx() + cdx(BAD) + cdx(OTHER) + cdx(BAD) * 3 + cdx(OTHER) * 2 + cdx(BAD)
    manifest, rows = review(parsed(tmp_path, raw))
    groups = {r["hostname"]: (r["records"], r["first_record_line"])
              for r in rows if r["record_type"] == "exclusion"}
    assert groups == {BAD: (5, 2), OTHER: (3, 3)}
    assert manifest["stats"]["excluded_records"] == 8


def test_legacy_checkpoint_rebuilds_corrupt_groups_from_existing_parser(tmp_path, monkeypatch):
    parts = parsed(tmp_path, cdx(BAD) * 5)

    def interrupt(*args, **kwargs):
        raise InterruptedError("after grouping")

    with monkeypatch.context() as patch:
        patch.setattr(sr, "_publish_review", interrupt)
        with pytest.raises(InterruptedError, match="after grouping"):
            review(parts)
    checkpoint, = tmp_path.glob("review-*.sqlite")
    with closing(sqlite3.connect(checkpoint)) as db, db:
        state = json.loads(db.execute("SELECT v FROM meta WHERE k='state'").fetchone()[0])
        assert state["line"] == 5
        state.pop("exclusion_grouping")
        db.execute("UPDATE meta SET v=? WHERE k='state'", (json.dumps(state),))
        db.execute("UPDATE excluded SET n=16")
    manifest, rows = review(parts)
    assert rows[0]["records"] == manifest["stats"]["excluded_records"] == 5
    assert not checkpoint.exists()


def test_old_cached_result_with_exclusions_is_regenerated_and_reusable(tmp_path, monkeypatch):
    parts = parsed(tmp_path, cdx(BAD) * 3)
    original, rows = review(parts)
    output = tmp_path / "review.jsonl"
    metadata = output.with_suffix(".manifest.json")
    cached = json.loads(metadata.read_bytes())
    cached.pop("exclusion_grouping")
    # This locally consistent old sidecar passes all identity checks but
    # contains the doubled count that the Hub correctly refuses.
    output.write_bytes(canonical(dict(rows[0], records=4)))
    cached["output_identity"] = sr.identity(output)
    cached["manifest"]["result"] = {"sha256": sha(output), "bytes": output.stat().st_size}
    metadata.write_bytes(canonical(cached))
    fixed, corrected = review(parts)
    assert corrected == rows and fixed["result"] == original["result"]
    assert fixed["policy_sha256"] == original["policy_sha256"]
    sr.validate_review_manifest(parts[0], parts[1], original, output)
    monkeypatch.setattr(sr, "_publish_review", lambda *args: pytest.fail("fresh cache should be reusable"))
    assert review(parts)[0] == fixed


def test_old_cache_without_exclusions_stays_valid(tmp_path, monkeypatch):
    parts = parsed(tmp_path, cdx())
    original, _ = review(parts)
    metadata = tmp_path / "review.manifest.json"
    cached = json.loads(metadata.read_bytes())
    cached.pop("exclusion_grouping")
    metadata.write_bytes(canonical(cached))
    monkeypatch.setattr(sr, "_publish_review", lambda *args: pytest.fail("unaffected result rebuilt"))
    assert review(parts)[0] == original


@pytest.mark.parametrize("wrong", [7, 1.0e25])
def test_group_count_guard_stops_invalid_output_before_publication(tmp_path, monkeypatch, wrong):
    parts = parsed(tmp_path, cdx(BAD))
    flush = sr._flush_groups

    def corrupt(db, keys, excluded):
        flush(db, keys, excluded)
        db.execute("UPDATE excluded SET n=?", (wrong,))

    monkeypatch.setattr(sr, "_flush_groups", corrupt)
    with pytest.raises(ValueError, match="grouped source exclusion count"):
        review(parts)
    assert not (tmp_path / "review.jsonl").exists()
    assert not (tmp_path / "review.manifest.json").exists()
