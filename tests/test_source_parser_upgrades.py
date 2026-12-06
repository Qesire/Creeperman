"""Descriptor-only upgrade fixtures; no historical original is synthesized."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_parser_upgrades as upgrades


def fixture(tmp_path):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript("""CREATE TABLE source_jobs(id TEXT PRIMARY KEY,task TEXT,state TEXT,manifest TEXT);
        CREATE INDEX source_jobs_content ON source_jobs(json_extract(task,'$.source_url'),json_extract(task,'$.format'));""")
    queue = SimpleNamespace(db=db, result_path=lambda sha: tmp_path / sha)
    task = {"schema": "source-execution-v1", "source_id": "descriptor-only-fixture", "origin_family": "fixture",
        "source_url": upgrades.HARLEY_URL, "format": "iso9660", "expected_bytes": upgrades.HARLEY_BYTES,
        "checksums": {"sha1": upgrades.HARLEY_SHA1}}
    manifest = {"input": {"bytes": upgrades.HARLEY_BYTES, "sha256": "a" * 64},
        "stats": {"records": 112, "observations": 0, "source_links": 0, "rejected": 112},
        "result": {"bytes": 10000, "sha256": "b" * 64},
        "media_metadata": {"parsed_member_formats": {}, "member_parse_outcomes": {"attempted": 1, "failed": 1}}}
    return queue, task, manifest


def put(queue, task, manifest, *, identity="old", state="parsed"):
    queue.db.execute("INSERT INTO source_jobs VALUES(?,?,?,?)", (identity, json.dumps(task), state, json.dumps(manifest)))


def test_exact_zero_result_gets_new_operation_without_mutating_previous_receipt(tmp_path):
    queue, task, manifest = fixture(tmp_path)
    put(queue, task, manifest)
    before = tuple(queue.db.execute("SELECT * FROM source_jobs").fetchone())
    upgrade, = upgrades.pending(queue)
    assert upgrade["operation_id"] == upgrades.OPERATION_ID
    assert upgrade["previous_job_id"] == "old"
    assert upgrade["required_formats"] == ["installshield-v3", "winhelp"]
    assert upgrade["input"] == manifest["input"]
    assert tuple(queue.db.execute("SELECT * FROM source_jobs").fetchone()) == before
    assert upgrades.pending(queue) == [upgrade]  # Enqueue, not discovery, owns operation idempotency.
    plan = queue.db.execute("EXPLAIN QUERY PLAN SELECT id FROM source_jobs WHERE json_extract(task,'$.source_url')=? AND json_extract(task,'$.format')='iso9660'", (upgrades.HARLEY_URL,)).fetchall()
    assert any("USING INDEX source_jobs_content" in row["detail"] for row in plan)


@pytest.mark.parametrize("change", ["url", "checksum", "size", "expected", "observed", "already_operation", "adapter_present", "not_parsed"])
def test_unaffected_or_current_results_are_not_reprocessed(tmp_path, change):
    queue, task, manifest = fixture(tmp_path)
    state = "parsed"
    if change == "url": task["source_url"] = "https://archive.org/download/WWWYP/WWWYP.iso"
    elif change == "checksum": task["checksums"]["sha1"] = "0" * 40
    elif change == "size": manifest["input"]["bytes"] += 2048
    elif change == "expected": task["expected_bytes"] += 2048
    elif change == "observed": manifest["stats"]["observations"] = 1
    elif change == "already_operation": task["operation_id"] = upgrades.OPERATION_ID
    elif change == "adapter_present": manifest["media_metadata"]["parsed_member_formats"]["installshield-v3"] = 1
    else: state = "leased"
    put(queue, task, manifest, state=state)
    assert upgrades.pending(queue) == []


def test_retained_rejection_and_review_only_old_receipt_both_work(tmp_path):
    queue, task, manifest = fixture(tmp_path)
    manifest.pop("media_metadata")
    manifest["stats"].update(records=1, rejected=1)
    reference = manifest["result"]
    queue.result_path(reference["sha256"]).write_text(json.dumps({"type": "rejection", "record": {
        "reason": "unsupported_iso_member_format", "media_member": {"member_path": "/DATA.Z;1"}}}) + "\n")
    put(queue, task, manifest)
    assert upgrades.pending(queue)[0]["parser_upgrade"]["evidence"]["basis"] == "retained_unsupported_iso_member"
    queue.result_path(reference["sha256"]).unlink()
    assert upgrades.pending(queue) == []
    manifest["stats"].update(records=112, rejected=112)
    queue.db.execute("UPDATE source_jobs SET manifest=?", (json.dumps(manifest),))
    assert upgrades.pending(queue)[0]["parser_upgrade"]["evidence"]["basis"] == "adjudicated_exact_source_zero_output_receipt"


@pytest.mark.parametrize("state", ["queued", "leased", "parsed"])
def test_existing_operation_prevents_repeat_receipt_reads_in_every_state(tmp_path, state):
    queue, task, manifest = fixture(tmp_path)
    put(queue, task, manifest)
    descriptor, = upgrades.pending(queue)
    put(queue, descriptor, manifest, identity="new-operation", state=state)
    queue.result_path = lambda sha: (_ for _ in ()).throw(AssertionError("old receipt must not be reopened"))
    assert upgrades.pending(queue) == []
