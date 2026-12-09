"""Synthetic source review/settlement integration; never production evidence."""
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import socket
import sys
import threading
import time

import pytest

from relevance_fixtures import target_task

from creeperman import pipeline_metrics
from creeperman.core import audit_binding, canonical, sha
from creeperman.source_execution import parse_to_file
from creeperman.source_queue import SourceQueue
from creeperman.source_performance import report as performance_report
from creeperman.source_review import close_contexts, review_to_file
from creeperman.source_settlement import Coordinator, _directory

_spec = importlib.util.spec_from_file_location("settlement_source_fixture", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fixture)


@pytest.fixture
def configured(tmp_path):
    baseline, audit, model, _ = fixture.make(tmp_path / "fixture")
    authority = audit_binding(audit, model)[0]
    prior = tmp_path / "reviewed-original.jsonl"
    prior.write_bytes(b"")
    pointer = tmp_path / "current-reviewed.json"
    pointer.write_bytes(canonical({"authority": authority["id"], "ledger": prior.name, "sha256": sha(prior)}))
    config = {"state": str(tmp_path / "node"), "baseline": str(baseline), "audit": str(audit), "model": str(model),
        "source_db": str(tmp_path / "source.sqlite"), "reviewed_pointer": str(pointer),
        "source_hub": {"state": str(tmp_path / "queue")}, "source_settlement": {"data_kind": "synthetic_fixture"},
        "source_review": {"rule_version": "fixture-rule-v1", "data_kind": "synthetic_fixture", "rules": [{
            "id": "fixture-captures", "profile": "capture_index", "origin_family": "synthetic_fixture",
            "trusted_scope": {"origin": "https://archive.example.org", "path_prefix": "/indexes/"},
            "reviewer": "synthetic-test", "reason": "isolated fixture, no production contribution",
            "date_semantics": "archive_capture_timestamp", "statuses": [200], "mimetypes": ["text/html"]}]}}
    yield config, pointer, prior
    close_contexts()


def deliver(config, name, rows, *, worker="aws", review_config=None):
    root = Path(config["state"]) / "workers" / name
    root.mkdir(parents=True)
    raw = b"".join(("org,fixture)/ " + str(year) + '0101000000 ' +
        json.dumps({"url": "http://" + hostname + "/", "status": str(status), "mime": "text/html"}) + "\n").encode()
        for hostname, year, status in rows)
    original, parsed, reviewed = root / "original", root / "parsed.jsonl", root / "review.jsonl"
    original.write_bytes(raw)
    with closing(SourceQueue(config["source_hub"]["state"], config["source_db"])) as queue:
        queue.enqueue(target_task({"source_id": "fixture:" + name, "source_url": "https://archive.example.org/indexes/" + name + ".cdxj",
                                  "origin_family": "synthetic_fixture", "format": "cdxj"}))
        item, = queue.claim(worker, 1, ["cdxj"], name)["items"]
        bound = {**item["task"], "input": {"sha256": sha(original), "bytes": len(raw)}}
        manifest = parse_to_file(bound, original, parsed)
        review = review_to_file(bound, manifest, parsed, original, reviewed, worker=worker,
                                config=review_config or config, cache=root / "review-cache")
        queue.upload_path(item["token"], manifest["result"]["sha256"], worker).write_bytes(parsed.read_bytes())
        queue.upload_path(item["token"], review["result"]["sha256"], worker).write_bytes(reviewed.read_bytes())
        result = queue.complete(worker, item["token"], manifest, {**bound["input"], "worker": worker, "path": str(original)}, review=review)
        assert result["status"] == "committed"
    return item, review, original


def test_nodes_with_the_same_old_a_award_once_and_publish_current_a(configured):
    config, pointer, original_prior = configured
    with closing(Coordinator(config)) as coordinator:
        first, first_review, first_original = deliver(config, "one", [("new.com", 1999, 200)] * 66 + [("same.org", 1999, 200)])
        second, second_review, second_original = deliver(config, "two", [("new.com", 1999, 200), ("www.new.com", 1999, 200), ("new.com", 2000, 200)], worker="windows")
        assert first_review["reviewed_snapshot"] == second_review["reviewed_snapshot"]
        assert first_review["stats"]["unique_host_years"] == 2
        # Simulate originals being on remote nodes, unavailable to this host.
        first_original.rename(first_original.with_suffix(".remote"))
        second_original.rename(second_original.with_suffix(".remote"))
        result = coordinator.tick()
        assert not result["errors"]
        assert sum(row["new_count"] for row in result["receipts"]) == 3
        assert sum((Decimal(row["net_eed"]) for row in result["receipts"]), Decimal(0)) == Decimal("1.8963")
        assert result["published_reviewed"]["host_years"] == 3
        current = json.loads(pointer.read_bytes())
        ledger = pointer.parent / current["ledger"]
        assert sha(ledger) == current["sha256"]
        assert {(r["hostname"], r["year"]) for r in map(json.loads, ledger.read_text().splitlines())} == {
            ("new.com", 1999), ("new.com", 2000), ("www.new.com", 1999)}
        assert original_prior.read_bytes() == b""
        assert not coordinator.tick()["receipts"]
        metrics = pipeline_metrics.snapshot(coordinator.f.db)
        assert metrics["live"]["counters"]["net_host_years"] == 3
        assert Decimal(metrics["live"]["counters"]["net_eed"]) == Decimal("1.8963")

        cohorts = performance_report(config["source_db"], config["source_hub"]["state"],
                                     inspect_supply=False, cohort_jobs=[first["id"], second["id"]])["source_cohorts"]
        a, b = cohorts["cohorts"]
        assert a["raw_observation_records"] == 67
        assert a["candidate_keys"] == 2 and a["node_baseline_hits"] == 1
        assert a["capacity_state"] == "measured"
        assert b["node_reviewed_hits"] == 0
        assert b["settlement"]["submitted_keys_already_in_global_a"] == 1
        assert sum(row["net_keys"] for row in cohorts["cohorts"]) == 3
        assert sum(Decimal(row["net_eed"]) for row in cohorts["cohorts"]) == Decimal("1.8963")
        assert cohorts["reconciliation"]["outside_rows_or_unmatched"]["batches"] == 0
        limited = performance_report(config["source_db"], config["source_hub"]["state"],
                                     inspect_supply=False, cohort_jobs=[first["id"]])["source_cohorts"]
        assert limited["reconciliation"]["outside_rows_or_unmatched"]["net_keys"] == 2


def test_central_confirmation_can_finish_node_without_baseline(configured):
    config, _, _ = configured
    worker = deepcopy(config)
    worker.pop("baseline")
    with closing(Coordinator(config)) as coordinator:
        _, review, _ = deliver(config, "no-b", [("new.com", 1999, 200), ("same.org", 1999, 200)], review_config=worker)
        assert review["baseline_snapshot"] is None and review["local_settlement"] is None
        result = coordinator.tick()
        assert not result["errors"]
        assert result["receipts"][0]["new_count"] == 1


def test_columnar_shadow_confirms_exact_award_and_keeps_a_delta(configured):
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    config, pointer, _ = configured
    config["source_settlement"]["columnar_shadow"] = True
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "shadow", [("same.org", 1999, 200), ("new.com", 1999, 200)])
        result = coordinator.tick()
        assert not result["errors"]
        receipt, = result["receipts"]
        shadow = receipt["columnar_shadow"]
        assert shadow["match"] and shadow["exact_new"] == shadow["columnar_new"] == receipt["new_count"] == 1
        assert Decimal(shadow["exact_eed"]) == Decimal(shadow["columnar_eed"]) == Decimal(receipt["net_eed"])
        delta, = pointer.parent.glob("reviewed-delta-*.json")
        assert json.loads(delta.read_bytes())["additions"] == [{"hostname": "new.com", "year": 1999}]


def test_columnar_exact_cold_hot_and_receipt_parity(configured, tmp_path):
    pytest.importorskip("duckdb")
    config, _, _ = configured
    config["source_settlement"]["columnar_exact"] = True
    config["baseline_index"] = str(tmp_path / "columnar-index")
    with closing(Coordinator(config)) as coordinator:
        values = [("new.com", 1999, 200), ("same.org", 1999, 200)]
        deliver(config, "exact-cold", values, review_config={**config, "baseline_index": str(tmp_path / "worker-index")})
        assert not Path(config["baseline_index"]).exists()
        cold_item, = coordinator.queue.pending_reviews()
        expected = _directory(tmp_path / "parity", "exact", coordinator._records(cold_item), coordinator.binding,
            coordinator.rule_version, coordinator.model, cold_item["review_manifest"]["reviewed_snapshot"]["sha256"])
        cold = coordinator.consume(cold_item)
        retained, = (coordinator.state / "receipts").glob("[0-9a-f]" * 64)
        for artifact in ["report.json", "reviewed_decisions.jsonl", "1999.txt"]:
            assert (retained / artifact).read_bytes() == (expected / artifact).read_bytes()
        assert cold["columnar_difference"]["mode"] == "exact"
        assert cold["columnar_difference"]["columnar_new"] == cold["new_count"] == 1
        assert Decimal(cold["net_eed"]) == Decimal("0.6321")
        assert Path(config["baseline_index"]).is_dir()
        batch_bytes = coordinator.f.db.execute(
            "SELECT report,records_sha256 FROM discovery_batch_receipts WHERE batch_id=?", (cold["batch_id"],)
        ).fetchone()
        coordinator.publish_reviewed()
        assert tuple(batch_bytes) == tuple(coordinator.f.db.execute(
            "SELECT report,records_sha256 FROM discovery_batch_receipts WHERE batch_id=?", (cold["batch_id"],)
        ).fetchone())

        # Supply a fresh Worker bound to the stale, empty A. The warmed B
        # index and the coordinator's pinned current A still classify exactly.
        stale = deepcopy(config)
        stale_pointer = tmp_path / "worker-stale.json"
        current = json.loads(Path(config["reviewed_pointer"]).read_bytes())
        stale_pointer.write_bytes(canonical({"authority": current["authority"], "ledger": "reviewed-original.jsonl",
            "sha256": sha(tmp_path / "reviewed-original.jsonl")}))
        stale["reviewed_pointer"] = str(stale_pointer)
        deliver(config, "exact-hot", [("new.com", 1999, 200), ("www.new.com", 1999, 200)], review_config=stale)
        hot_item, = coordinator.queue.pending_reviews()
        hot = coordinator.consume(hot_item)
        assert hot["columnar_difference"]["mode"] == "exact"
        assert hot["columnar_difference"]["batch_keys"] == 2
        assert hot["columnar_difference"]["columnar_new"] == hot["new_count"] == 1
        assert hot["net_eed"] == cold["net_eed"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_batch_keys WHERE batch_id=?",
                                        (hot["batch_id"],)).fetchone()[0] == 2


def test_columnar_exact_falls_back_if_a_changes_before_writer(configured, monkeypatch):
    pytest.importorskip("duckdb")
    config, _, _ = configured
    config["source_settlement"]["columnar_exact"] = True
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "first", [("new.com", 1999, 200), ("www.new.com", 1999, 200)])
        deliver(config, "competing", [("new.com", 1999, 200)])
        first, competing = coordinator.queue.pending_reviews()
        prepare = coordinator._prepare_columnar

        def prepare_then_compete(staged):
            result = prepare(staged)
            with monkeypatch.context() as ordinary:
                ordinary.setattr(coordinator, "columnar_exact", False)
                assert coordinator.consume(competing)["new_count"] == 1
            return result

        monkeypatch.setattr(coordinator, "_prepare_columnar", prepare_then_compete)
        receipt = coordinator.consume(first)
        assert receipt["columnar_difference"]["mode"] == "stale_a_fallback"
        assert receipt["columnar_difference"]["columnar_new"] == 2
        assert receipt["new_count"] == 1 and Decimal(receipt["net_eed"]) == Decimal("0.6321")
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 2


def test_columnar_exact_rejects_changed_baseline_and_retains_pending_review(configured):
    pytest.importorskip("duckdb")
    config, _, _ = configured
    config["source_settlement"]["columnar_exact"] = True
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "damaged-baseline", [("new.com", 1999, 200)])
        close_contexts()
        annual = Path(config["baseline"]) / "1999.txt"
        original = annual.read_bytes()
        annual.write_bytes(b"new.com\n")
        result = coordinator.tick()
        assert not result["receipts"] and "baseline" in result["errors"][0]["error"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        annual.write_bytes(original)
        with coordinator.queue.db:
            coordinator.queue.db.execute("UPDATE source_reviews SET available=0")
        result = coordinator.tick()
        assert not result["errors"] and result["receipts"][0]["new_count"] == 1


def test_columnar_exact_missing_dependency_preserves_unawarded_review(configured, monkeypatch):
    config, _, _ = configured
    config["source_settlement"]["columnar_exact"] = True
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "dependency", [("new.com", 1999, 200)])
        monkeypatch.setitem(sys.modules, "duckdb", None)
        result = coordinator.tick()
        assert not result["receipts"] and "requires the local DuckDB dependency" in result["errors"][0]["error"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        coordinator.columnar_exact = False
        with coordinator.queue.db:
            coordinator.queue.db.execute("UPDATE source_reviews SET available=0")
        assert coordinator.tick()["receipts"][0]["new_count"] == 1


@pytest.mark.parametrize("columnar", [False, True])
def test_crash_after_award_before_queue_ack_does_not_double_qualify(configured, monkeypatch, columnar):
    if columnar:
        pytest.importorskip("duckdb")
    config, _, _ = configured
    config["source_settlement"]["columnar_exact"] = columnar
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "crash", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        original = coordinator.queue.mark_review_settled
        monkeypatch.setattr(coordinator.queue, "mark_review_settled", lambda *a: (_ for _ in ()).throw(RuntimeError("simulated crash after award")))
        with pytest.raises(RuntimeError, match="after award"):
            coordinator.consume(item)
        monkeypatch.setattr(coordinator.queue, "mark_review_settled", original)
    with closing(Coordinator(config)) as recovered:
        result = recovered.tick()
        assert not result["errors"] and result["receipts"][0]["idempotent"]
        metrics = pipeline_metrics.snapshot(recovered.f.db)
        assert metrics["live"]["counters"]["settlement_batches"] == 1
        assert metrics["live"]["counters"]["net_host_years"] == 1


def test_coarse_or_unknown_policy_never_trains_zero_yield(configured):
    config, _, _ = configured
    coarse = deepcopy(config)
    coarse["source_review"]["rules"] = []
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "coarse", [("new.com", 1999, 200)], review_config=coarse)
        result = coordinator.tick()
        assert not result["errors"] and result["receipts"][0]["state"] == "review_pending"
        assert dict(coordinator.queue.db.execute("SELECT state,count(*) FROM source_reviews GROUP BY state")) == {"review_pending": 1}
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_training").fetchone()[0] == 0
        unknown = deepcopy(config)
        unknown["source_review"]["rules"][0]["id"] = "unapproved-policy"
        deliver(config, "unapproved", [("new.com", 1999, 200)], review_config=unknown)
        result = coordinator.tick()
        assert len(result["errors"]) == 1 and "policy" in result["errors"][0]["error"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0


def test_committed_sidecar_damage_cannot_enter_the_award_ledger(configured):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "damaged", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        row = json.loads(item["review_path"].read_bytes())
        row["decision"]["evidence"]["capture_status"] = "404"
        item["review_path"].write_bytes(canonical(row))
        result = coordinator.tick()
        assert "digest/size" in result["errors"][0]["error"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert all(
            path.parent.name.startswith("prior-") for path in (coordinator.state / "receipts").glob("*/report.json"))


def test_parser_rejections_do_not_train_a_complete_zero_outcome(configured):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "rejected", [("same.org", 1999, 200), ("www.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        assert item["manifest"]["stats"]["rejected"] == 1
        result = coordinator.tick()
        assert not result["errors"] and result["receipts"][0]["new_count"] == 0
        assert not result["receipts"][0]["path_training"]
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_training").fetchone()[0] == 0


def test_interrupted_pointer_publication_recovers_exact_ledger(configured, monkeypatch):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "publish", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        coordinator.consume(item)
        original = coordinator._meta
        def crash(key, value=None):
            if key == "published_revision" and value is not None:
                raise RuntimeError("crash after pointer rename")
            return original(key, value)
        monkeypatch.setattr(coordinator, "_meta", crash)
        with pytest.raises(RuntimeError, match="pointer rename"):
            coordinator.publish_reviewed()
        published = json.loads(pointer.read_bytes())
    with closing(Coordinator(config)) as recovered:
        assert json.loads(pointer.read_bytes()) == published
        assert recovered._meta("pending_publication") is None
        assert recovered._meta("published_sha256") == published["sha256"]
        assert recovered.tick()["receipts"] == []


def test_interrupted_delta_publication_recovers_before_advancing_pointer(configured, monkeypatch):
    config, pointer, _ = configured
    original_pointer = pointer.read_bytes()
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "delta-crash", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        coordinator.consume(item)

        def crash(*args):
            raise RuntimeError("before writing the delta")

        monkeypatch.setattr(coordinator, "_publish_delta", crash)
        with pytest.raises(RuntimeError, match="before writing the delta"):
            coordinator.publish_reviewed()
        assert pointer.read_bytes() == original_pointer
    with closing(Coordinator(config)) as recovered:
        published = json.loads(pointer.read_bytes())
        delta, = pointer.parent.glob("reviewed-delta-*.json")
        changes = json.loads(delta.read_bytes())
        assert changes["base_sha256"] == json.loads(original_pointer)["sha256"]
        assert changes["result_sha256"] == published["sha256"]
        assert changes["additions"] == [{"hostname": "new.com", "year": 1999}]
        assert recovered.publish_reviewed() is None


def test_heartbeat_io_failure_does_not_interrupt_real_settlement(configured, tmp_path, monkeypatch):
    from creeperman import source_settlement
    config, pointer, _ = configured
    path = tmp_path / "settlement.heartbeat.json"
    blocked, attempted, published = threading.Event(), threading.Event(), threading.Event()
    blocked.set()
    atomic = source_settlement._atomic

    def write(target, body):
        if Path(target) == path:
            if blocked.is_set():
                attempted.set()
                raise PermissionError(13, "fixture ordinary reader blocks heartbeat replacement")
            atomic(target, body)
            published.set()
        else:
            atomic(target, body)

    monkeypatch.setattr(source_settlement, "_atomic", write)
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "heartbeat-conflict", [("new.com", 1999, 200)])
        with closing(source_settlement._Heartbeat(path)) as heartbeat:
            assert attempted.wait(3), "heartbeat publisher never reached the injected conflict"
            result = coordinator.tick(progress=heartbeat.update)
            assert not result["errors"] and result["receipts"][0]["new_count"] == 1
            current = json.loads(pointer.read_bytes())
            assert current["host_years"] == 1
            assert sha(pointer.parent / current["ledger"]) == current["sha256"]
            assert heartbeat.thread.is_alive()
            blocked.clear()
            # A readiness transition wakes the existing writer; no business
            # thread writes the heartbeat or waits for the next five-second tick.
            heartbeat.update(ready=False)
            assert published.wait(3), "readiness change did not wake the heartbeat writer"
            body = json.loads(path.read_bytes())
            assert body["heartbeat_write_errors"] >= 1
            assert body["last_heartbeat_write_error"]["type"] == "PermissionError"
            blocked.set()  # A final status snapshot may fail without undoing work.
        assert coordinator.tick()["receipts"] == []


def test_pointer_io_failure_remains_strict_and_replayable(configured, monkeypatch):
    from creeperman import source_settlement
    config, pointer, _ = configured
    atomic = source_settlement._atomic
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "pointer-conflict", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        coordinator.consume(item)
        before = pointer.read_bytes()

        def write(target, body):
            if Path(target) == pointer:
                raise PermissionError(13, "fixture durable pointer replacement failed")
            return atomic(target, body)

        monkeypatch.setattr(source_settlement, "_atomic", write)
        with pytest.raises(PermissionError, match="durable pointer"):
            coordinator.publish_reviewed()
        assert pointer.read_bytes() == before
        assert coordinator._meta("pending_publication") is not None
        monkeypatch.setattr(source_settlement, "_atomic", atomic)
        assert coordinator.publish_reviewed()["host_years"] == 1
        current = json.loads(pointer.read_bytes())
        assert sha(pointer.parent / current["ledger"]) == current["sha256"]


def test_node_local_a_cannot_hide_a_key_missing_from_global_a(configured):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator:
        # Build a legitimate node decision once, then use it as that node's A.
        _, review, _ = deliver(config, "already-local", [("new.com", 1999, 200)])
        item, = coordinator.queue.pending_reviews()
        decision = next(json.loads(line)["decision"] for line in item["review_path"].read_text().splitlines())
        local_a = Path(config["state"]) / "node-only-a.jsonl"
        local_a.write_bytes(canonical(decision))
        local_pointer = local_a.with_suffix(".pointer.json")
        local_pointer.write_bytes(canonical({"authority": review["authority"]["id"], "ledger": local_a.name, "sha256": sha(local_a)}))
        worker = {**config, "reviewed_pointer": str(local_pointer)}
        _, review, _ = deliver(config, "node-a", [("new.com", 1999, 200)], worker="windows", review_config=worker)
        assert review["stats"]["already_reviewed_keys"] == 1
        other = next(item for item in coordinator.queue.pending_reviews() if item["worker"] == "windows")
        reply = coordinator.consume(other)
        assert reply["new_count"] == 1


def test_managed_service_consumes_reviews_and_drains_without_manual_settlement(configured, tmp_path):
    from creeperman import node_supervisor
    config, pointer, _ = configured
    token = tmp_path / "service.token"
    token.write_text("isolated-synthetic-service-token")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config.update(runtime="crawler", node_role="controller", python=sys.executable)
    config["source_settlement"]["publication_seconds"] = .2
    config["source_hub"].update(port=port, token_file=str(token))
    config_path = tmp_path / "node.json"
    config_path.write_bytes(canonical(config))
    try:
        status = node_supervisor.operate(config_path, "start", timeout=20)
        assert status["ready"]
        assert set(status["components"]) == {"source-hub", "source-settlement"}
        deliver(config, "automatic", [("new.com", 1999, 200)] * 66)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            current = json.loads(pointer.read_bytes())
            if current.get("host_years") == 1:
                break
            time.sleep(.1)
        assert current.get("host_years") == 1
        with closing(SourceQueue(config["source_hub"]["state"], config["source_db"])) as queue:
            assert queue.pending_reviews() == []
    finally:
        node_supervisor.operate(config_path, "stop", timeout=15)
    status = node_supervisor.operate(config_path, "status")
    assert not status["ready"] and not any(item["process_running"] for item in status["components"].values())


def test_award_between_prior_import_and_publication_binding_is_not_skipped(configured, monkeypatch):
    from creeperman.discovery_policy import LivePolicy
    from creeperman.source_frontier import Frontier
    from creeperman.source_settlement import _directory
    config, pointer, prior = configured
    with closing(Frontier(config["source_db"])):
        pass
    _, review, _ = deliver(config, "prior-race", [("new.com", 1999, 200)])
    with closing(SourceQueue(config["source_hub"]["state"], config["source_db"])) as queue:
        item, = queue.pending_reviews()
        decision = json.loads(item["review_path"].read_bytes())["decision"]
    directory = _directory(Path(config["state"]) / "external", "delta", [decision],
        review["authority"], "fixture-rule-v1", Path(config["model"]), sha(prior))
    original = LivePolicy.import_settlement
    def interleaved(policy, *args, **kwargs):
        result = original(policy, *args, **kwargs)
        if kwargs.get("prior"):
            with policy.db:
                node = policy.register("external-reviewed", kind="artifact", family="synthetic_fixture",
                    url="https://archive.example.org/indexes/prior-race.cdxj", operator="fixture")
            original(policy, directory, config["model"], node_id=node, scope_id="fixture-full",
                complete=True, cost={"requests": 0, "bytes": 1, "wall_millis": 0})
        return result
    monkeypatch.setattr(LivePolicy, "import_settlement", interleaved)
    with closing(Coordinator(config)) as coordinator:
        published = coordinator.publish_reviewed()
        assert published["host_years"] == 1
        assert json.loads(pointer.read_bytes())["sha256"] == published["sha256"]


def test_publications_coalesce_without_delaying_awards_and_old_a_is_reconstructible(configured):
    config, pointer, prior = configured
    config["source_settlement"].update(publication_seconds=3600, snapshot_retention=2)
    snapshots = []
    with closing(Coordinator(config)) as coordinator:
        for number, year in enumerate((1998, 1999, 2000)):
            deliver(config, "snapshot" + str(number), [("new.com", year, 200)])
            report = coordinator.tick(force_publication=not number)
            if number:
                assert report["published_reviewed"] is None
                # The ledger and real output counters are already committed;
                # only the cumulative interchange file waits for publication.
                assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == number + 1
                coordinator.publish_reviewed()
            snapshots.append(json.loads(pointer.read_bytes()))
        assert not (pointer.parent / snapshots[0]["ledger"]).exists()
        assert all((pointer.parent / row["ledger"]).exists() for row in snapshots[1:])
        assert prior.exists() and prior.read_bytes() == b""
        output = pointer.parent / "reconstructed-first.jsonl"
        result = coordinator.export_reviewed_snapshot(snapshots[0]["sha256"], output)
        assert sha(output) == result["sha256"] == snapshots[0]["sha256"]
        assert result["host_years"] == 1
        assert json.loads(pointer.read_bytes()) == snapshots[-1]
