"""Transactional diagnostics from isolated synthetic manifests, never awards."""
from contextlib import closing
from copy import deepcopy
import sqlite3

import pytest

from creeperman.core import canonical
from creeperman.source_queue import SourceQueue, review_identity
from creeperman import source_queue_stats as stats


def parser_manifest(profile=None):
    result = {"input": {"sha256": "a" * 64, "bytes": 1},
              "result": {"sha256": "b" * 64, "bytes": 0},
              "stats": {"observations": 5, "source_links": 0}}
    if profile is not None:
        result["observation_profile"] = profile
    return result


def raw_profile():
    return {"schema": stats.PROFILE_SCHEMA, "with_observed_year": 3, "without_observed_year": 2,
            "core_year_records": 2, "outside_core_year_records": 1,
            "explicit_reference_only_records": 4, "dated_reference_only_records": 2}


def review_manifest(keys, *, empty=False):
    result = {"data_kind": "synthetic_fixture", "policy_sha256": "c" * 64,
              "result": {"sha256": "d" * 64, "bytes": 0},
              "authority": {"id": "synthetic-authority"},
              "review_policy": {"rule_version": "fixture", "rules": [] if empty else [{"id": "fixture"}]},
              "stats": {"source_reviewable_keys": 0}, "diagnostics": []}
    if keys is not None:
        result["stats"]["unique_host_years"] = keys
    return result


def add_job(queue, name, manifest, review=None, state="review_pending"):
    # Retained parsed rows model legacy jobs without acquisition scope. They
    # remain readable for diagnostics; this helper does not acquire originals.
    task = {"format": "cdxj", "source_id": name, "source_url": "https://fixture.invalid/" + name,
            "origin_family": "synthetic-fixture"}
    queue.db.execute("""INSERT INTO source_jobs(id,task,priority,state,created,available,manifest)
        VALUES(?,?,1,'parsed',1,1,?)""", (name, canonical(task).decode(), canonical(manifest).decode()))
    if review is not None:
        queue.db.execute("""INSERT INTO source_reviews(job,manifest,worker,created,state,available)
            VALUES(?,?,'fixture',1,?,1)""", (name, canonical(review).decode(), state))
    queue.db.commit()


def test_current_review_gauges_separate_content_policy_and_unknown_counts(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        empty = review_manifest(0, empty=True)
        add_job(queue, "undated-and-empty", parser_manifest(), empty)
        add_job(queue, "dated-no-decision", parser_manifest(), review_manifest(2))
        add_job(queue, "legacy-count-unknown", parser_manifest(), review_manifest(None))
        summary = stats.readiness_summary(queue.db)
        waiting = summary["review_readiness_by_state"]["review_pending"]
        assert waiting["tasks"] == 3
        assert waiting["with_core_year_keys"] == waiting["without_core_year_keys"] == waiting["unknown_core_year_keys"] == 1
        assert waiting["core_year_keys_lack_qualification"] == 1
        assert waiting["empty_review_rules"] == waiting["known_policy_blocked"] == 1
        assert summary["review_waiting_policy_sources"] == summary["review_pending_without_core_year_keys_sources"] == 1

        # A completed re-review replaces the current gauges, without adding a
        # second source or pretending the other pending source has no dates.
        revised = review_manifest(3)
        revised["stats"]["source_reviewable_keys"] = 3
        queue.db.execute("UPDATE source_reviews SET manifest=?,state='pending' WHERE job='undated-and-empty'",
                         (canonical(revised).decode(),))
        queue.db.execute("UPDATE source_reviews SET state='settled' WHERE job='dated-no-decision'")
        summary = stats.readiness_summary(queue.db)
        assert summary["review_waiting_policy_sources"] == summary["review_pending_without_core_year_keys_sources"] == 0
        assert summary["review_readiness_by_state"]["review_pending"]["unknown_core_year_keys"] == 1
        assert summary["review_readiness_by_state"]["pending"]["with_core_year_keys"] == 1
        assert summary["review_readiness_by_state"]["settled"]["with_core_year_keys"] == 1
        queue.db.execute("DELETE FROM source_reviews WHERE job='undated-and-empty'")
        assert "pending" not in stats.readiness_summary(queue.db)["review_readiness_by_state"]


def test_known_policy_categories_overlap_but_union_counts_each_source_once(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        review = review_manifest(0, empty=True)
        review["authority"] = None
        review["review_policy"]["rule_version"] = None
        review["diagnostics"] = ["hostname_semantics_unavailable: fixture"]
        add_job(queue, "several-blockers", parser_manifest(), review)
        add_job(queue, "already-settled", parser_manifest(), deepcopy(review), "settled")
        summary = stats.readiness_summary(queue.db)
        pending = summary["review_readiness_by_state"]["review_pending"]
        for key in ("empty_review_rules", "missing_authority", "missing_rule_version", "hostname_semantics_unavailable"):
            assert pending[key] == 1
        assert pending["known_policy_blocked"] == 1
        assert summary["review_waiting_policy_sources"] == 1  # Excludes the settled source.


@pytest.mark.parametrize("invalid", [None, {}, {**raw_profile(), "with_observed_year": 99},
                                     {**raw_profile(), "without_observed_year": True}])
def test_missing_or_invalid_parser_profile_remains_unknown(tmp_path, invalid):
    with closing(SourceQueue(tmp_path)) as queue:
        add_job(queue, "known", parser_manifest(raw_profile()))
        add_job(queue, "unknown", parser_manifest(invalid))
        profile = stats.readiness_summary(queue.db)["parser_observation_profile"]
        assert profile["profiled_sources"] == profile["unknown_sources"] == 1
        assert {key: profile[key] for key in stats.PROFILE_FIELDS} == {
            key: raw_profile()[key] for key in stats.PROFILE_FIELDS}
        # Updates and deletes subtract the old current version exactly once.
        queue.db.execute("UPDATE source_jobs SET manifest=? WHERE id='unknown'", (canonical(parser_manifest(raw_profile())).decode(),))
        profile = stats.readiness_summary(queue.db)["parser_observation_profile"]
        assert profile["profiled_sources"] == 2 and profile["unknown_sources"] == 0
        queue.db.execute("UPDATE source_jobs SET state='queued' WHERE id='known'")
        queue.db.execute("DELETE FROM source_jobs WHERE id='unknown'")
        profile = stats.readiness_summary(queue.db)["parser_observation_profile"]
        assert all(profile[key] == 0 for key in stats.PROFILE_COLUMNS)


def test_readiness_status_reads_only_materialized_rows(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        add_job(queue, "fixture", parser_manifest(), review_manifest(0, empty=True))
        def authorize(action, table, column, database, trigger):
            if action == sqlite3.SQLITE_READ and table in {
                "source_jobs", "source_reviews", "source_review_versions", "source_review_receipts"}:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        queue.db.set_authorizer(authorize)
        assert stats.readiness_summary(queue.db)["review_pending_without_core_year_keys_sources"] == 1
        queue.db.set_authorizer(None)


def test_version_seven_migration_seeds_gauges_without_rewriting_receipts(tmp_path):
    review = review_manifest(None, empty=True)
    manifest = parser_manifest()
    receipt = canonical({"state": "review_pending", "reason": "retained fixture receipt"}).decode()
    with closing(SourceQueue(tmp_path)) as queue:
        add_job(queue, "legacy", manifest, review)
        queue.db.execute("UPDATE source_reviews SET receipt=?", (receipt,))
        queue.db.execute("INSERT INTO source_review_receipts VALUES(?,?,?,?,?)",
                         ("legacy", review_identity(review), "review_pending", receipt, 1))
        for table in ("source_review_readiness_totals", "source_parser_profile_totals"):
            queue.db.execute("DROP TABLE " + table)
        for name in ("source_review_readiness", "source_parser_profile"):
            for event in ("insert", "update", "delete"):
                queue.db.execute("DROP TRIGGER " + name + "_" + event)
        queue.db.execute("UPDATE creeperman_schema_versions SET version='7' WHERE name='source-consumption-v1'")
        queue.db.commit()
    with closing(SourceQueue(tmp_path)) as queue:
        summary = stats.readiness_summary(queue.db)
        assert summary["review_readiness_by_state"]["review_pending"]["unknown_core_year_keys"] == 1
        assert summary["parser_observation_profile"]["unknown_sources"] == 1
        assert queue.db.execute("SELECT manifest,receipt FROM source_reviews").fetchone()[:] == (canonical(review).decode(), receipt)
        assert queue.db.execute("SELECT manifest FROM source_jobs").fetchone()[0] == canonical(manifest).decode()
        assert queue.db.execute("SELECT receipt FROM source_review_receipts").fetchall()[0][0] == receipt
        # Seeding is idempotent; reopening does not accumulate a historic source.
        stats.readiness_seed(queue.db)
        assert stats.readiness_summary(queue.db) == summary
