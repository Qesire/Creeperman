"""Synthetic source results verify durable, stage-specific throughput accounting."""
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
import sqlite3
from pathlib import Path

import pytest

from relevance_fixtures import target_task

from creeperman import pipeline_metrics
from creeperman.source_execution import parse_bytes
from creeperman.source_queue import SourceQueue
from creeperman.source_review import review_to_file, close_contexts


CDX = b'org,example)/ 20010101000000 {"url":"http://example.org/","status":"200","mime":"text/html"}\n'


def task(**extra):
    return target_task({"source_id": "metrics-fixture", "source_url": "https://data.example.org/history.cdxj",
            "origin_family": "fixture-archive", "format": "cdxj", **extra})


def delivery(queue, item, raw=CDX, *, review=False):
    original = queue.state / "worker-original"
    original.write_bytes(raw)
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    bound = {**item["task"], "input": ref}
    manifest, data = parse_bytes(bound, raw)
    parsed = queue.upload_path(item["token"], manifest["result"]["sha256"], "worker")
    parsed.write_bytes(data)
    cache = {**ref, "worker": "worker", "path": str(original.resolve())}
    if not review:
        return manifest, cache, None
    spec = importlib.util.spec_from_file_location("source_metrics_fixture", Path(__file__).parents[1] / "examples/make_fixture.py")
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    _, audit, model, _ = fixture.make(queue.state / "fixture")
    config = {"audit": str(audit), "model": str(model), "source_review": {
        "data_kind": "synthetic_fixture", "rule_version": "fixture", "rules": [{
            "id": "fixture-capture", "profile": "capture_index", "reviewer": "fixture",
            "reason": "synthetic fixture only", "date_semantics": "archive_capture_timestamp", "input_sha256": ref["sha256"]}]}}
    path = queue.state / "review.jsonl"
    reviewed = review_to_file(bound, manifest, parsed, original, path, worker="worker", config=config)
    queue.upload_path(item["token"], reviewed["result"]["sha256"], "worker").write_bytes(path.read_bytes())
    return manifest, cache, reviewed


def test_download_receipt_survives_parse_failure_and_expired_lease(tmp_path):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0], lease_seconds=5)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "pull")["items"]
        manifest, cache, _ = delivery(queue, item)
        now[0] = 106
        assert not queue.acquired("worker", item["token"], manifest["input"], cache)["idempotent"]
        assert queue.acquired("worker", item["token"], manifest["input"], cache)["idempotent"]
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "stale"
        live = queue.summary()["metrics"]["by_stage"]
        assert live["download"]["counters"]["downloaded_sources"] == 1
        assert live["download"]["active_rates_per_second"]["downloaded_sources"] is None
        assert "parse" not in live
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions").fetchone()[0] == 1


def test_review_transport_counts_one_key_not_66_and_never_awards_eed(tmp_path):
    now = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: now[0])) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "pull")["items"]
        manifest, cache, review = delivery(queue, item, CDX * 66, review=True)
        try:
            assert review["stats"]["source_reviewable_keys"] == 1
            assert queue.complete("worker", item["token"], manifest, cache, review)["status"] == "committed"
            assert queue.complete("worker", item["token"], manifest, cache, review)["status"] == "duplicate"
            pending, = queue.pending_reviews()
            assert pending["review_manifest"] == review
            assert pending["review_path"].read_bytes() == (queue.state / "review.jsonl").read_bytes()
            status = queue.summary()
            assert status["metrics"]["by_stage"]["parse"]["counters"]["observation_records"] == 66
            counters = status["metrics"]["by_stage"]["review"]["counters"]
            assert counters["source_reviewable_keys"] == counters["evidence_bearing_sources"] == 1
            assert counters["reviewed_records"] == 66
            assert "net_host_years" not in status["metrics"]["live"]["counters"]
            assert status["settlement_pending_sources"] == 1 and status["review_pending_sources"] == 0
            assert queue.retry_review(item["id"], "fixture unavailable authority", 5)
            assert queue.pending_reviews() == []
            now[0] = 106
            assert len(queue.pending_reviews()) == 1
            receipt = {"batch_id": "fixture-receipt", "new_host_years": 0}
            assert queue.mark_review_settled(item["id"], receipt)
            assert not queue.mark_review_settled(item["id"], receipt)
            assert queue.pending_reviews() == []
            assert queue.summary()["review_states"] == {"settled": 1}
            assert "settle" not in queue.summary()["metrics"]["by_stage"]
            changed = deepcopy(review)
            changed["stats"]["source_reviewable_keys"] = 66
            with pytest.raises(ValueError, match="duplicate review"):
                queue.complete("worker", item["token"], manifest, cache, changed)
        finally:
            close_contexts()


def test_bad_review_does_not_commit_parser_or_metrics(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "pull")["items"]
        manifest, cache, review = delivery(queue, item, review=True)
        try:
            review["parser_result"] = {"sha256": "0" * 64, "bytes": 0}
            with pytest.raises(ValueError, match="binding"):
                queue.complete("worker", item["token"], manifest, cache, review)
            assert queue.summary()["states"] == {"leased": 1}
            assert queue.pending_reviews() == []
            assert "parse" not in queue.summary()["metrics"]["by_stage"]
        finally:
            close_contexts()


def test_crash_after_published_sidecars_before_sql_is_replayed_once(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "pull")["items"]
        manifest, cache, review = delivery(queue, item, review=True)
        try:
            original_record = pipeline_metrics.record_batch
            def crash(db, event, **kwargs):
                if event.startswith("source-reviewed:"):
                    raise RuntimeError("synthetic crash before SQL commit")
                return original_record(db, event, **kwargs)
            with monkeypatch.context() as patch:
                patch.setattr(pipeline_metrics, "record_batch", crash)
                with pytest.raises(RuntimeError, match="synthetic crash"):
                    queue.complete("worker", item["token"], manifest, cache, review)
            assert queue.result_path(manifest["result"]["sha256"]).exists()
            assert queue.result_path(review["result"]["sha256"]).exists()
            assert queue.summary()["states"] == {"leased": 1}
            assert queue.pending_reviews() == []
            assert queue.complete("worker", item["token"], manifest, cache, review)["status"] == "committed"
            assert queue.summary()["metrics"]["by_stage"]["review"]["counters"]["reviewed_sources"] == 1
        finally:
            close_contexts()


def test_old_queue_migration_preserves_state_without_inventing_live_speed(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "pull")["items"]
        manifest, cache, _ = delivery(queue, item)
        queue.complete("worker", item["token"], manifest, cache)
        queue.enqueue(task(source_url="https://data.example.org/next.cdxj", expected_bytes=10))
        with queue.db:
            for name, in queue.db.execute("SELECT name FROM sqlite_schema WHERE type='trigger'").fetchall():
                queue.db.execute('DROP TRIGGER "' + name + '"')
            for table in ("source_queue_totals", "source_blocker_totals", "source_review_totals", "pipeline_metric_meta",
                          "pipeline_metric_events", "pipeline_metric_totals", "pipeline_metric_buckets"):
                queue.db.execute("DROP TABLE " + table)
            queue.db.execute("UPDATE creeperman_schema_versions SET version='4' WHERE name='source-consumption-v1'")
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name=?", (pipeline_metrics.SCHEMA,))
    with closing(SourceQueue(tmp_path)) as queue:
        queries = []
        queue.db.set_trace_callback(queries.append)
        status = queue.summary()
        assert status["states"] == {"parsed": 1, "queued": 1}
        assert status["parsed_input_bytes"] == len(CDX)
        assert status["pending_known_input_bytes"] == 10
        assert status["metrics"]["live"]["counters"] == {}
        assert status["metrics"]["windows"][0]["total"]["counters"] == {}
        assert not any("pipeline_metric_events" in query for query in queries)
        assert not any("FROM source_jobs" in query and "LIMIT 1" not in query for query in queries)
        assert not any("FROM source_blockers" in query for query in queries)


def compact_delivery(queue, item):
    manifest, cache, review = delivery(queue, item, CDX * 66, review=True)
    parser_path = queue.state / "worker-retained-parser.jsonl"
    # Review construction is local to this fixture worker. Its full parser file
    # is retained outside Hub's upload/object directories and is never uploaded.
    os.replace(queue.upload_path(item["token"], manifest["result"]["sha256"], "worker"), parser_path)
    parser_cache = {**manifest["result"], "worker": "worker", "path": str(parser_path.resolve())}
    return manifest, cache, review, parser_cache


def test_review_only_accepts_only_sidecar_and_exports_its_retained_parser_locator(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        def forbid_parser_scan(*args):
            raise AssertionError("Hub must not read the full parser stream in review_only mode")
        try:
            monkeypatch.setattr(queue, "_validate_result", forbid_parser_scan)
            assert queue.complete("worker", item["token"], manifest, cache, review,
                                  result_delivery="review_only", parser_cache=parser_cache)["status"] == "committed"
            assert not queue.result_path(manifest["result"]["sha256"]).exists()
            assert Path(parser_cache["path"]).is_file()
            pending, = queue.pending_reviews()
            assert pending["result_delivery"] == "review_only" and pending["parser_cache"] == parser_cache
            assert pending["review_path"].is_file()
            status = queue.summary()
            assert status["result_deliveries"] == {"review_only": 1}
            assert status["logical_result_bytes"] == manifest["result"]["bytes"]
            assert status["committed_parser_payload_bytes"] == 0
            assert status["committed_review_payload_bytes"] == status["committed_payload_bytes"] == review["result"]["bytes"]
            assert status["committed_payload_bytes"] < status["logical_result_bytes"]
            stages = status["metrics"]["by_stage"]
            assert stages["parse"]["counters"]["logical_result_bytes"] == manifest["result"]["bytes"]
            assert stages["parse"]["counters"]["committed_payload_bytes"] == 0
            assert stages["review"]["counters"]["committed_payload_bytes"] == review["result"]["bytes"]
            exported = tmp_path / "export.jsonl"
            report = queue.export_review(exported, review["authority"]["id"])
            rows = [json.loads(line) for line in exported.read_bytes().splitlines()]
            assert len(rows) == report["review_sidecar_records"] == report["exported_rows"] == 1
            assert report["retained_parser_observation_records"] == 66
            assert report["observation_records"] == 0
            assert rows[0]["parser_cache"] == parser_cache
            assert rows[0]["node_review"]["decision"]["hostname"] == "example.org"
            assert rows[0]["source_ref"] == manifest["input"]
            assert queue.complete("worker", item["token"], manifest, cache, review,
                                  result_delivery="review_only", parser_cache=parser_cache)["status"] == "duplicate"
            with pytest.raises(ValueError, match="delivery differs"):
                queue.complete("worker", item["token"], manifest, cache, review,
                               result_delivery="review_only", parser_cache={**parser_cache, "path": "/another-copy"})
            with pytest.raises(ValueError, match="delivery differs"):
                queue.complete("worker", item["token"], manifest, cache, review)
            assert queue.summary()["committed_payload_bytes"] == review["result"]["bytes"]
        finally:
            close_contexts()


@pytest.mark.parametrize("missing", ["review", "parser_cache", "wrong_worker", "wrong_hash", "wrong_size"])
def test_review_only_rejects_missing_or_mismatched_retained_parser_binding(tmp_path, missing):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        try:
            if missing == "review":
                review = None
            elif missing == "parser_cache":
                parser_cache = None
            elif missing == "wrong_worker":
                parser_cache["worker"] = "different-node"
            elif missing == "wrong_hash":
                parser_cache["sha256"] = "0" * 64
            else:
                parser_cache["bytes"] += 1
            with pytest.raises(ValueError, match="requires review|cache binding"):
                queue.complete("worker", item["token"], manifest, cache, review,
                               result_delivery="review_only", parser_cache=parser_cache)
            assert queue.summary()["states"] == {"leased": 1}
            assert queue.pending_reviews() == []
        finally:
            close_contexts()


def test_review_only_crash_before_sql_replays_without_publishing_or_reading_parser(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        original = pipeline_metrics.record_batch
        def crash(db, event, **kwargs):
            if event.startswith("source-reviewed:"):
                raise RuntimeError("synthetic crash after sidecar publish")
            return original(db, event, **kwargs)
        try:
            with monkeypatch.context() as patch:
                patch.setattr(pipeline_metrics, "record_batch", crash)
                with pytest.raises(RuntimeError, match="synthetic crash"):
                    queue.complete("worker", item["token"], manifest, cache, review,
                                   result_delivery="review_only", parser_cache=parser_cache)
            assert queue.result_path(review["result"]["sha256"]).is_file()
            assert not queue.result_path(manifest["result"]["sha256"]).exists()
            assert queue.db.execute("SELECT count(*) FROM source_deliveries").fetchone()[0] == 0
            assert queue.summary()["states"] == {"leased": 1}
        finally:
            close_contexts()
    with closing(SourceQueue(tmp_path)) as queue:
        for expected in ("committed", "duplicate"):
            assert queue.complete("worker", item["token"], manifest, cache, review,
                                  result_delivery="review_only", parser_cache=parser_cache)["status"] == expected
        assert queue.summary()["metrics"]["by_stage"]["review"]["counters"]["reviewed_sources"] == 1
        assert queue.summary()["committed_payload_bytes"] == review["result"]["bytes"]


def test_review_only_checks_manifest_arithmetic_without_full_file(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        try:
            manifest["stats"]["records"] += 1
            with pytest.raises(ValueError, match="sum to records"):
                queue.complete("worker", item["token"], manifest, cache, review,
                               result_delivery="review_only", parser_cache=parser_cache)
            assert queue.summary()["states"] == {"leased": 1}
        finally:
            close_contexts()


def test_review_only_sidecar_reaches_authoritative_settlement_without_remote_files(tmp_path):
    from creeperman.core import canonical
    from creeperman.source_settlement import Coordinator
    state = tmp_path / "hub"
    with closing(SourceQueue(state)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "compact")["items"]
        manifest, cache, review, parser_cache = compact_delivery(queue, item)
        queue.complete("worker", item["token"], manifest, cache, review,
                       result_delivery="review_only", parser_cache=parser_cache)
    prior, pointer = tmp_path / "prior.jsonl", tmp_path / "current-reviewed.json"
    prior.write_bytes(b"")
    pointer.write_bytes(canonical({"authority": review["authority"]["id"], "ledger": prior.name,
                                   "sha256": hashlib.sha256(b"").hexdigest()}))
    fixture = state / "fixture"
    config = {"state": str(tmp_path / "settlement"), "baseline": str(fixture / "synthetic-baseline"),
        "audit": str(fixture / "audit.json"), "model": str(fixture / "model.json"), "source_db": str(tmp_path / "source.sqlite"),
        "reviewed_pointer": str(pointer), "source_hub": {"state": str(state)},
        "source_settlement": {"data_kind": "synthetic_fixture"}, "source_review": {
            "data_kind": "synthetic_fixture", "rule_version": review["review_policy"]["rule_version"],
            "rules": review["review_policy"]["rules"]}}
    # The coordinator has the trusted audit/baseline and the small sidecar, while
    # original and parser paths belong to a remote node and are inaccessible.
    for remote in (cache, parser_cache):
        path = Path(remote["path"])
        path.rename(path.with_suffix(".remote"))
    try:
        with closing(Coordinator(config)) as coordinator:
            result = coordinator.tick()
            assert result["errors"] == []
            assert result["receipts"][0]["new_count"] == 1
            assert Decimal(result["receipts"][0]["net_eed"]) == Decimal("0.7101")
            assert result["published_reviewed"]["host_years"] == 1
            assert coordinator.tick()["receipts"] == []
            counts = pipeline_metrics.snapshot(coordinator.f.db)["by_stage"]["settle"]["counters"]
            assert counts["net_host_years"] == 1 and Decimal(counts["net_eed"]) == Decimal("0.7101")
    finally:
        close_contexts()


def revised_review(queue, item, manifest, cache, parser_cache, prior_review, *, version, rules=None):
    fixture = queue.state / "fixture"
    config = {"audit": str(fixture / "audit.json"), "model": str(fixture / "model.json"), "source_review": {
        "data_kind": "synthetic_fixture", "rule_version": version,
        "rules": prior_review["review_policy"]["rules"] if rules is None else rules}}
    output = queue.state / version / "review.jsonl"
    review = review_to_file({**item["task"], "input": manifest["input"]}, manifest, Path(parser_cache["path"]),
                            Path(cache["path"]), output, worker="worker", config=config)
    queue.upload_path(item["token"], review["result"]["sha256"], "worker").write_bytes(output.read_bytes())
    return review


def initial_coarse_review(queue):
    queue.enqueue(task())
    item, = queue.claim("worker", 1, ["cdxj"], "first")["items"]
    manifest, cache, qualified, parser_cache = compact_delivery(queue, item)
    coarse = revised_review(queue, item, manifest, cache, parser_cache, qualified, version="coarse-v1", rules=[])
    queue.upload_path(item["token"], manifest["result"]["sha256"], "worker").write_bytes(Path(parser_cache["path"]).read_bytes())
    queue.complete("worker", item["token"], manifest, cache, coarse, parser_cache=parser_cache)
    return item, manifest, cache, qualified, coarse, parser_cache


def review_receipt(review, state="settled"):
    return {"state": state, "review_sha256": review["result"]["sha256"],
            "review_policy_sha256": review["policy_sha256"], "new_count": 0, "net_eed": "0"}


def test_coarse_review_waits_for_new_policy_and_rereview_is_not_a_new_source(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        item, manifest, cache, qualified, coarse, parser_cache = initial_coarse_review(queue)
        try:
            receipt = review_receipt(coarse, "review_pending")
            assert queue.mark_review_pending(item["id"], receipt)
            assert not queue.mark_review_pending(item["id"], receipt)
            assert queue.pending_reviews() == []
            status = queue.summary()
            assert status["review_states"] == {"review_pending": 1}
            assert status["review_pending_sources"] == status["review_waiting_policy_sources"] == 1
            assert status["settlement_pending_sources"] == 0
            review = revised_review(queue, item, manifest, cache, parser_cache, qualified, version="qualified-v2")
            reply = queue.replace_review("worker", item["token"], review, parser_cache=parser_cache)
            assert reply["status"] == "committed"
            current, = queue.pending_reviews()
            assert current["review_manifest"] == review and current["parser_cache"] == parser_cache
            assert queue.summary()["review_waiting_policy_sources"] == 0
            stats = queue.summary()["metrics"]["by_stage"]
            assert stats["parse"]["counters"]["parsed_sources"] == 1
            assert stats["download"]["counters"]["downloaded_sources"] == 1
            assert stats["review"]["counters"]["reviewed_sources"] == 1
            assert stats["review"]["counters"]["reviewed_versions"] == 2
            assert stats["review"]["counters"]["evidence_bearing_sources"] == 1
            assert queue.summary()["current_source_reviewable_keys"] == 1
            history = queue.review_history(item["id"])
            assert len(history) == 2 and history[0]["receipt"] == receipt and history[0]["current"] is False
            # Replaying the original complete or an old review ACK cannot roll
            # the active projection back to its earlier coarse result.
            assert queue.complete("worker", item["token"], manifest, cache, coarse, parser_cache=parser_cache)["status"] == "duplicate"
            assert queue.replace_review("worker", item["token"], coarse, parser_cache=parser_cache)["status"] == "duplicate"
            assert queue.pending_reviews()[0]["review_manifest"] == review
        finally:
            close_contexts()


def test_policy_change_rebinds_gaps_as_a_distinct_immutable_version(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        item, manifest, cache, qualified, coarse, parser_cache = initial_coarse_review(queue)
        try:
            queue.mark_review_pending(item["id"], review_receipt(coarse, "review_pending"))
            coarse_path = queue.result_path(coarse["result"]["sha256"])
            coarse_bytes = coarse_path.read_bytes()
            newer = revised_review(queue, item, manifest, cache, parser_cache, qualified, version="coarse-v2", rules=[])
            assert newer["result"] != coarse["result"] and newer["policy_sha256"] != coarse["policy_sha256"]
            previous_rows = list(map(json.loads, coarse_bytes.splitlines()))
            current_rows = list(map(json.loads, (queue.state / "coarse-v2" / "review.jsonl").read_bytes().splitlines()))
            for rows, policy in ((previous_rows, coarse["policy_sha256"]), (current_rows, newer["policy_sha256"])):
                gaps = [row for row in rows if row["record_type"] == "evidence_gap"]
                assert gaps and all(row["qualification"]["policy_revision"] == policy for row in gaps)
                for row in gaps:
                    row["qualification"].pop("policy_revision")
            assert previous_rows == current_rows
            assert queue.replace_review("worker", item["token"], newer, parser_cache=parser_cache)["status"] == "committed"
            assert queue.replace_review("worker", item["token"], newer, parser_cache=parser_cache)["status"] == "duplicate"
            changed = deepcopy(newer)
            changed["timings"]["active_seconds"] += 1
            with pytest.raises(ValueError, match="immutable"):
                queue.replace_review("worker", item["token"], changed, parser_cache=parser_cache)
            assert queue.summary()["review_versions"] == 2
            assert coarse_path.read_bytes() == coarse_bytes
            assert queue.summary()["metrics"]["by_stage"]["review"]["counters"]["reviewed_sources"] == 1
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                with queue.db:
                    queue.db.execute("UPDATE source_review_versions SET manifest='{}' WHERE job=?", (item["id"],))
        finally:
            close_contexts()


def test_old_settlement_ack_cannot_finish_new_current_review(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "first")["items"]
        manifest, cache, original, parser_cache = compact_delivery(queue, item)
        queue.complete("worker", item["token"], manifest, cache, original,
                       result_delivery="review_only", parser_cache=parser_cache)
        try:
            newer = revised_review(queue, item, manifest, cache, parser_cache, original, version="qualified-v2")
            queue.replace_review("worker", item["token"], newer, parser_cache=parser_cache)
            assert queue.mark_review_settled(item["id"], review_receipt(original))
            assert queue.pending_reviews()[0]["review_manifest"] == newer
            assert not queue.retry_review(item["id"], "old attempt failed", 100,
                review_sha256=original["result"]["sha256"], review_policy_sha256=original["policy_sha256"])
            assert queue.mark_review_settled(item["id"], review_receipt(newer))
            assert queue.pending_reviews() == []
            history = queue.review_history(item["id"])
            assert all(row["receipt_state"] == "settled" for row in history)
            assert history[0]["receipt"] == review_receipt(original)
            assert queue.summary()["current_source_reviewable_keys"] == 1
            counters = queue.summary()["metrics"]["by_stage"]["review"]["counters"]
            assert counters["reviewed_versions"] == 2 and counters["evidence_bearing_sources"] == 1
        finally:
            close_contexts()


def test_rereview_publish_crash_keeps_current_and_replays_only_once(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        item, manifest, cache, qualified, coarse, parser_cache = initial_coarse_review(queue)
        try:
            queue.mark_review_pending(item["id"], review_receipt(coarse, "review_pending"))
            newer = revised_review(queue, item, manifest, cache, parser_cache, qualified, version="qualified-v2")
            original = pipeline_metrics.record_batch
            def crash(db, event, **kw):
                if event.startswith("source-reviewed:"):
                    raise RuntimeError("synthetic rereview transaction crash")
                return original(db, event, **kw)
            with monkeypatch.context() as patch:
                patch.setattr(pipeline_metrics, "record_batch", crash)
                with pytest.raises(RuntimeError, match="synthetic rereview"):
                    queue.replace_review("worker", item["token"], newer, parser_cache=parser_cache)
            assert queue.result_path(newer["result"]["sha256"]).is_file()
            assert queue.summary()["review_states"] == {"review_pending": 1}
            assert len(queue.review_history(item["id"])) == 1
        finally:
            close_contexts()
    with closing(SourceQueue(tmp_path)) as queue:
        for status in ("committed", "duplicate"):
            assert queue.replace_review("worker", item["token"], newer, parser_cache=parser_cache)["status"] == status
        assert queue.summary()["review_versions"] == 2
        assert queue.summary()["metrics"]["by_stage"]["review"]["counters"]["reviewed_sources"] == 1


def test_old_misclassified_coarse_settlement_migrates_back_to_review_pending(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        item, manifest, cache, qualified, coarse, parser_cache = initial_coarse_review(queue)
        try:
            receipt = review_receipt(coarse, "review_pending")
            queue.mark_review_pending(item["id"], receipt)
            with queue.db:
                queue.db.execute("UPDATE source_reviews SET state='settled' WHERE job=?", (item["id"],))
                queue.db.execute("UPDATE creeperman_schema_versions SET version='6' WHERE name='source-consumption-v1'")
        finally:
            close_contexts()
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.summary()["review_states"] == {"review_pending": 1}
        assert queue.review_history(item["id"])[0]["receipt"] == receipt
        assert queue.pending_reviews() == []
