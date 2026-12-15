"""Publisher-record scheduling is not file equivalence or evidence qualification."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import hashlib
import json
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from relevance_fixtures import target_task

from creeperman.core import canonical
from creeperman.source_candidates import WITNESSES
from creeperman.source_frontier import Frontier
from creeperman.source_identity import acquisition_identity, record_identity
from creeperman.source_intake import _task, pending_sources
from creeperman import source_queue, source_queue_groups
from creeperman.source_queue import SourceQueue, readonly
from test_source_intake import import_files
from test_source_queue import CDX, delivery


def task(record, flavor, size=20, priority=24, qualifiers=None, fmt="archive-tar"):
    url = f"https://zenodo.org/records/{record}/files/web-archive-{flavor}.tar.gz"
    qualifiers = {} if qualifiers is None else qualifiers
    checksums = {"md5": hashlib.md5(CDX, usedforsecurity=False).hexdigest()}
    return target_task({"source_id": f"synthetic-{record}-{flavor}", "origin_family": "synthetic-record-fixture",
            "source_url": url, "source_file_name": f"web-archive-{flavor}.tar.gz", "format": fmt,
            "record_id": str(record), "source_record": record_identity({"record_id": str(record)}, url),
            "expected_bytes": size, "checksums": checksums, "priority": priority,
            "acquisition_qualifiers": qualifiers,
            "acquisition_key": acquisition_identity(url, size, checksums, qualifiers)})


def claim(queue, worker, count=1, pull="first", capacity=None, formats=None):
    return queue.claim(worker, count, formats or ["archive-tar"], pull,
                       None if capacity is None else {"available_bytes": capacity, "unknown_size_bytes": 7})


def flavor_records(reply):
    return [(item["task"]["record_id"], item["task"]["source_record"]["flavor"]) for item in reply["items"]]


def test_record_rotation_chooses_distinct_records_then_fills_spare_slots(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(1001, "parquet", 30))
        queue.enqueue(task(1001, "auk", 10))
        queue.enqueue(task(1002, "auk", 20))
        first = claim(queue, "azure")
        assert flavor_records(first) == [("1001", "auk")]
        assert claim(queue, "azure") == first  # replay cannot rotate the group again
        assert flavor_records(claim(queue, "aws", count=3)) == [("1002", "auk"), ("1001", "parquet")]
        groups = queue.summary()["source_record_groups"]
        assert groups["publisher_records"] == 2 and groups["file_jobs"] == 3
        assert groups["records_with_started_file"] == 2 and groups["started_file_jobs"] == 3
        assert groups["records_with_parsed_file"] == 0
        assert queue.summary()["metrics"]["by_stage"]["intake"]["counters"] == {
            "admitted_sources": 3, "admitted_source_records": 2}


def test_new_groups_append_after_an_existing_groups_second_flavor(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(1001, "auk", 10))
        queue.enqueue(task(1001, "parquet", 20))
        queue.enqueue(task(1002, "auk", 10))
        assert flavor_records(claim(queue, "one")) == [("1001", "auk")]
        queue.enqueue(task(1003, "auk", 1))
        assert flavor_records(claim(queue, "two")) == [("1002", "auk")]
        queue.enqueue(task(1004, "auk", 1))
        assert flavor_records(claim(queue, "three")) == [("1001", "parquet")]


def test_priority_remains_first_and_one_record_can_fill_all_slots(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(1001, "parquet", 30, priority=100))
        queue.enqueue(task(1001, "auk", 10, priority=100))
        queue.enqueue(task(1002, "auk", 1, priority=24))
        assert flavor_records(claim(queue, "worker", 3)) == [("1001", "auk"), ("1001", "parquet"), ("1002", "auk")]


def test_capacity_and_format_eligibility_do_not_block_other_groups(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        large, _ = queue.enqueue(task(1001, "parquet", 1000))
        queue.enqueue(task(1001, "auk", 20))
        queue.enqueue(task(1002, "auk", 30))
        queue.enqueue(task(1003, "auk", 1, fmt="cdxj"))
        reply = claim(queue, "small-node", 5, capacity=60)
        assert flavor_records(reply) == [("1001", "auk"), ("1002", "auk")]
        assert reply["storage"]["committed_original_bytes"] == 50
        assert reply["storage"]["skipped_for_storage"] == 1
        assert tuple(queue.db.execute("SELECT state,attempts FROM source_jobs WHERE id=?", (large,)).fetchone()) == ("queued", 0)
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
        assert len(claim(queue, "other-parser", formats=["cdxj"])["items"]) == 1


@pytest.mark.parametrize("capacity", [40, 41, None])
def test_resumed_scan_revisits_skipped_job_when_storage_recovers(tmp_path, monkeypatch, capacity):
    tick = [0.]
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(2001, "first", 40))
        admission = queue.admission

        def slow(task, **kwargs):
            tick[0] += 6
            return admission(task, **kwargs)

        monkeypatch.setattr(queue, "admission", slow)
        monkeypatch.setattr(source_queue, "time", SimpleNamespace(monotonic=lambda: tick[0], sleep=lambda _: None))
        old = claim(queue, "one", pull="a", capacity=4)
        assert old["claim_state"] == "scan_pending"
    with closing(SourceQueue(tmp_path)) as queue:
        # A recovered pull only replays its receipt, even if disk space changed.
        assert claim(queue, "one", pull="a", capacity=capacity) == old
        assert flavor_records(claim(queue, "one", pull="b", capacity=capacity)) == [("2001", None)]
        assert not queue.db.execute("SELECT 1 FROM source_queue_settings WHERE key LIKE 'claim-scan-%'").fetchone()


def test_scan_keeps_earliest_storage_threshold_through_small_fluctuations(tmp_path, monkeypatch):
    tick, seen = [0.], []
    with closing(SourceQueue(tmp_path)) as queue:
        for flavor, size in (("first", 40), ("second", 60), ("third", 80)):
            queue.enqueue(task(2001, flavor, size))
        admission = queue.admission

        def slow(task, **kwargs):
            if "source" in kwargs:  # Only scan probes, not the leased item's admission check.
                seen.append(task["expected_bytes"])
                tick[0] += 6
            return admission(task, **kwargs)

        monkeypatch.setattr(queue, "admission", slow)
        monkeypatch.setattr(source_queue, "time", SimpleNamespace(monotonic=lambda: tick[0], sleep=lambda _: None))
        for pull, capacity in (("a", 4), ("b", 39), ("c", 37)):
            assert claim(queue, "one", pull=pull, capacity=capacity)["claim_state"] == "scan_pending"
        assert seen == [40, 60, 80]
        assert flavor_records(claim(queue, "one", pull="d", capacity=41)) == [("2001", None)]
        assert seen == [40, 60, 80, 40]


def test_unknown_size_is_not_ranked_as_a_zero_byte_file(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(1001, "auk", None))
        queue.enqueue(task(1001, "parquet", 20))
        assert flavor_records(claim(queue, "worker", count=2)) == [("1001", "parquet"), ("1001", "auk")]


def test_queued_priority_updates_both_directions_without_rewriting_descriptor(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        original = task(1001, "auk", 20)
        identity, _ = queue.enqueue(original)
        saved = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]
        assert queue.enqueue({**original, "priority": 100}) == (identity, False)
        assert queue.db.execute("SELECT priority FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == 100
        assert queue.enqueue({**original, "priority": -5}) == (identity, False)
        assert queue.db.execute("SELECT priority FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == -5
        assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == saved
        assert queue.db.execute("SELECT priority FROM source_record_members WHERE job=?", (identity,)).fetchone()[0] == -5
        item, = claim(queue, "worker")["items"]
        queue.enqueue({**original, "priority": 999})
        assert queue.db.execute("SELECT priority FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == -5
        assert item["task"]["priority"] == 24


def test_parsed_record_metric_counts_first_file_once_across_restart_and_ack_replay(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        for flavor in ("auk", "parquet"):
            queue.enqueue(task(1001, flavor, len(CDX), fmt="cdxj"))
        first, second = claim(queue, "worker", count=2, formats=["cdxj"])["items"]
        manifest, cache, _ = delivery(queue, first, "worker")
        assert queue.complete("worker", first["token"], manifest, cache)["status"] == "committed"
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.complete("worker", first["token"], manifest, cache)["status"] == "duplicate"
        manifest, cache, _ = delivery(queue, second, "worker")
        assert queue.complete("worker", second["token"], manifest, cache)["status"] == "committed"
        status = queue.summary()
        assert status["source_record_groups"]["records_with_parsed_file"] == 1
        assert status["source_record_groups"]["records_all_known_files_parsed"] == 1
        assert status["source_record_groups"]["parsed_file_jobs"] == 2
        assert status["metrics"]["by_stage"]["parse"]["counters"]["first_parsed_source_records"] == 1
        assert status["metrics"]["by_stage"]["parse"]["counters"]["parsed_sources"] == 2
        assert status["qualified_new_eed"] is None


def descriptors(frontier, license_hint, **extra):
    import_files(frontier, {"url": "https://zenodo.org/records/1001/files/web-archive-auk.tar.gz",
        "record_id": "1001", "file_name": "web-archive-auk.tar.gz", "description": "Historical web archive",
        "size": 42, "declared_md5": "a" * 32, "license_hint": license_hint, **extra})
    candidate = frontier.db.execute("SELECT * FROM source_candidates WHERE kind='archive_derivative'").fetchone()
    for row in frontier.db.execute(WITNESSES + " WHERE w.candidate_id=?", (candidate["id"],)):
        if json.loads(row["observation"]).get("license_hint") == license_hint:
            return _task(frontier.db, candidate, row)
    raise AssertionError("synthetic witness missing")


def legacy(task):
    value = deepcopy(task)
    value["acquisition_key"] = hashlib.sha256(canonical([value["source_url"], value["expected_bytes"],
        value["checksums"], value["acquisition_qualifiers"]])).hexdigest()
    for key in ("source_record", "source_record_conflict", "record_id", "acquisition_qualifiers"):
        value.pop(key, None)
    return value


def test_bound_legacy_file_alias_retains_leased_task_and_adds_new_witness(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        old = legacy(descriptors(frontier, "old"))
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            identity, _ = queue.enqueue(old)
            leased, = claim(queue, "worker")["items"]
            saved = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]
            new = descriptors(frontier, "clarified")
            assert old["acquisition_key"] != new["acquisition_key"]
            assert queue.enqueue(new) == (identity, False)
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert queue.db.execute("SELECT count(*) FROM source_job_witnesses").fetchone()[0] == 2
            assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == saved
            assert json.loads(saved) == leased["task"]


def test_legacy_key_mismatch_or_missing_witness_cannot_bridge_hidden_qualifiers(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        current = descriptors(frontier, "old")
        old = legacy(current)
        old["acquisition_key"] = "opaque-unverified-version"
        assert source_queue_groups.describe(old, frontier.db)["fingerprint"] is None
        assert source_queue_groups.describe(legacy(current))["fingerprint"] is None
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            first, _ = queue.enqueue(old)
            second, inserted = queue.enqueue(current)
            assert inserted and second != first


@pytest.mark.parametrize("qualifier", ["version", "metadata_mtime"])
def test_explicit_version_and_mtime_still_distinguish_same_url_digest(tmp_path, qualifier):
    with closing(SourceQueue(tmp_path)) as queue:
        first, _ = queue.enqueue(task(1001, "auk", qualifiers={qualifier: "one"}))
        second, inserted = queue.enqueue(task(1001, "auk", qualifiers={qualifier: "two"}))
        assert inserted and first != second


@pytest.mark.parametrize("claim_value", [{"record_id": "1002"}, {"doi": "10.5281/zenodo.1002"}])
def test_legacy_task_and_witness_conflicts_remain_ungrouped(tmp_path, claim_value):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        old = {**legacy(descriptors(frontier, "old")), **claim_value}
        description = source_queue_groups.describe(old, frontier.db)
        assert description["record"] is None and description["conflicting"]


def test_confirmed_record_conflict_stays_ungrouped_after_later_single_witness(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        original = {**task(1001, "auk"), "metadata_witness": {"fixture": "synthetic"}}
        identity, _ = queue.enqueue(original)
        queue.enqueue({**original, "record_id": "1002", "doi": "10.5281/zenodo.1002",
                       "source_record": None, "source_record_conflict": True})
        queue.enqueue(original)
        receipts = [json.loads(row[0]) for row in queue.db.execute("SELECT body FROM source_job_witnesses WHERE job=?", (identity,))]
        assert len(receipts) == 2
        conflict, = [row for row in receipts if row.get("source_record_conflict")]
        assert conflict["record_id"] == "1002" and conflict["doi"] == "10.5281/zenodo.1002"
        assert conflict["source_record"] is None
        summary = queue.summary()["source_record_groups"]
        assert summary["publisher_records"] == 0 and summary["conflicting_record_file_jobs"] == 1
        assert summary["ungrouped_file_jobs"] == 1
        assert len(claim(queue, "worker")["items"]) == 1  # uncertainty is not a consumption ban


def test_old_schema_backfill_preserves_tasks_metrics_and_reviewed_dispositions(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        original = legacy(descriptors(frontier, "old"))
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            identity, _ = queue.enqueue(original)
            before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone())
            metric_events = queue.db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0]
            with queue.db:
                for row in queue.db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND name LIKE 'source_record_%'").fetchall():
                    queue.db.execute('DROP TRIGGER "' + row[0] + '"')
                for name in ("source_file_identities", "source_record_members", "source_record_lanes", "source_record_groups", "source_record_clock", "source_record_totals"):
                    queue.db.execute("DROP TABLE " + name)
                queue.db.execute("UPDATE creeperman_schema_versions SET version='9' WHERE name='source-consumption-v1'")
        with frontier.db:
            frontier.db.execute("UPDATE source_candidates SET state='deferred' WHERE id=?", (original["candidate_id"],))
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()) == before
            assert queue.db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0] == metric_events
            assert queue.summary()["source_record_groups"]["publisher_records"] == 1
            assert claim(queue, "worker")["items"] == []
            with pytest.raises(ValueError, match="source_candidate_deferred"):
                queue.enqueue(descriptors(frontier, "clarified"))
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == before["task"]
            assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 0
            assert frontier.db.execute("SELECT state FROM source_candidates WHERE id=?",
                                       (original["candidate_id"],)).fetchone()[0] == "deferred"


def test_group_summary_is_read_only_and_uses_small_materialized_totals(tmp_path):
    with closing(sqlite3.connect(":memory:")) as old:
        assert source_queue_groups.summary(old)["available"] is False
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(1001, "auk"))
        statements = []
        queue.db.set_trace_callback(statements.append)
        summary = source_queue_groups.summary(queue.db)
        queue.db.set_trace_callback(None)
        assert summary["publisher_records"] == 1
        assert len(statements) == 2 and all(sql.startswith("SELECT") for sql in statements)
        assert not any("source_jobs" in sql for sql in statements)


def test_concurrent_nodes_share_one_record_rotation_order(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        for record in (1001, 1002, 1003):
            queue.enqueue(task(record, "parquet", 20))
            queue.enqueue(task(record, "auk", 10))
    barrier = threading.Barrier(3)
    def one(worker):
        with closing(SourceQueue(tmp_path)) as queue:
            barrier.wait(timeout=10)
            return flavor_records(claim(queue, worker))[0]
    with ThreadPoolExecutor(3) as workers:
        replies = list(workers.map(one, ("azure", "aws", "windows")))
    assert set(replies) == {("1001", "auk"), ("1002", "auk"), ("1003", "auk")}


def test_old_successful_file_upgrade_reuses_result_without_new_job_or_claim(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        properties = {"size": len(CDX), "declared_md5": hashlib.md5(CDX, usedforsecurity=False).hexdigest(), "format": "cdxj"}
        old = legacy(descriptors(frontier, "old", **properties))
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            identity, _ = queue.enqueue(old)
            item, = claim(queue, "worker", formats=["cdxj"])["items"]
            manifest, cache, content = delivery(queue, item, "worker")
            queue.complete("worker", item["token"], manifest, cache)
            before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone())
            events = queue.db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0]
            with queue.db:
                for row in queue.db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND name LIKE 'source_record_%'").fetchall():
                    queue.db.execute('DROP TRIGGER "' + row[0] + '"')
                for name in ("source_file_identities", "source_record_members", "source_record_lanes", "source_record_groups", "source_record_clock", "source_record_totals"):
                    queue.db.execute("DROP TABLE " + name)
                queue.db.execute("UPDATE creeperman_schema_versions SET version='9' WHERE name='source-consumption-v1'")
        descriptors(frontier, "clarified", **properties)
        with closing(SourceQueue(tmp_path / "queue", tmp_path / "source.sqlite")) as queue:
            assert queue.intake()["enqueued"] == 0
            assert claim(queue, "new-node", formats=["cdxj"])["items"] == []
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1
            assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()) == before
            assert queue.db.execute("SELECT count(*) FROM pipeline_metric_events").fetchone()[0] == events
            assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == content
            assert queue.summary()["source_record_groups"]["records_with_parsed_file"] == 1


@pytest.mark.parametrize("parsed", [False, True])
def test_schema_upgrade_without_source_repairs_legacy_alias_when_source_is_later_bound(tmp_path, parsed):
    source_path, state = tmp_path / "source.sqlite", tmp_path / "queue"
    with closing(Frontier(source_path)) as frontier:
        properties = {"size": len(CDX), "declared_md5": hashlib.md5(CDX, usedforsecurity=False).hexdigest(), "format": "cdxj"}
        old = legacy(descriptors(frontier, "old", **properties))
        # Prepare the historical task while its real metadata is available.
        # The schema upgrade below deliberately opens without that source DB.
        with closing(SourceQueue(state, source_path)) as queue:
            identity, _ = queue.enqueue(old)
            if parsed:
                item, = claim(queue, "worker", formats=["cdxj"])["items"]
                manifest, cache, content = delivery(queue, item, "worker")
                queue.complete("worker", item["token"], manifest, cache)
            before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone())
            receipts = {table: [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)]
                        for table in ("source_leases", "source_acquisitions", "source_reviews", "source_review_versions",
                                      "source_review_receipts", "source_deliveries", "pipeline_metric_events")}
            with queue.db:
                for row in queue.db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND name LIKE 'source_record_%'").fetchall():
                    queue.db.execute('DROP TRIGGER "' + row[0] + '"')
                for name in ("source_file_identities", "source_record_members", "source_record_lanes", "source_record_groups", "source_record_clock", "source_record_totals"):
                    queue.db.execute("DROP TABLE " + name)
                queue.db.execute("UPDATE creeperman_schema_versions SET version='9' WHERE name='source-consumption-v1'")
        # A status/tool opening without the discovery ledger upgrades the schema,
        # but cannot reconstruct the legacy version/mtime from its opaque hash.
        with closing(SourceQueue(state)) as queue:
            assert queue.db.execute("SELECT version FROM creeperman_schema_versions WHERE name='source-consumption-v1'").fetchone()[0] == "11"
            assert queue.db.execute("SELECT count(*) FROM source_file_identities").fetchone()[0] == 0
            assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()) == before
        descriptors(frontier, "clarified", **properties)
        with closing(SourceQueue(state, source_path)) as queue:
            assert queue.db.execute("SELECT count(*) FROM source_file_identities").fetchone()[0] == 1
            assert queue.intake()["enqueued"] == 0
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone()) == before
            assert {table: [tuple(row) for row in queue.db.execute("SELECT * FROM " + table)] for table in receipts} == receipts
            if parsed:
                assert claim(queue, "new-node", formats=["cdxj"])["items"] == []
                assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == content
            with closing(readonly(source_path)) as source:
                with pytest.raises(sqlite3.OperationalError, match="readonly"):
                    source.execute("UPDATE settings SET value=value")
                statements = []
                queue.db.set_trace_callback(statements.append)
                repeated = source_queue_groups.repair_source_binding(queue.db, source, source_path.resolve())
                queue.db.set_trace_callback(None)
                assert repeated == {"examined": 0, "aliases_added": 0, "already_current": True, "through_rowid": 1}
                # An unchanged binding costs only the marker and tail lookups;
                # no descriptor/history scan is hidden in repeated intake.
                assert len(statements) == 2 and all(sql.startswith("SELECT") for sql in statements)
                assert not any("j.task" in sql or "json_type" in sql or "source_file_identities" in sql for sql in statements)
            assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == int(parsed)


def test_unstarted_remote_alias_can_use_verified_retained_bytes_and_actual_capacity(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        original = task(1001, "auk", None, fmt="cdxj")
        identity, _ = queue.enqueue(original)
        reference = {"sha256": hashlib.sha256(CDX).hexdigest(), "bytes": len(CDX)}
        assert queue.enqueue({**original, "acquisition": "retained", "input": reference}) == (identity, False)
        item, = claim(queue, "worker", capacity=len(CDX), formats=["cdxj"])["items"]
        assert item["task"]["input"] == reference and item["task"]["acquisition"] == "retained"


def test_different_verified_original_hashes_are_not_aliased_by_publisher_md5(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        original = task(1001, "auk", 42)
        first, _ = queue.enqueue({**original, "acquisition": "retained", "input": {"sha256": "a" * 64, "bytes": 42}})
        second, inserted = queue.enqueue({**original, "acquisition": "retained", "input": {"sha256": "b" * 64, "bytes": 42}})
        assert inserted and first != second
        assert queue.summary()["source_record_groups"]["file_jobs"] == 2
