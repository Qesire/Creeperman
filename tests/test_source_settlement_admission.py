"""Accepted source receipts must pass ledger admission before teaching discovery."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path

import pytest

from creeperman.core import canonical
from creeperman.source_settlement import Coordinator
from test_source_settlement import configured, deliver


def feedback_snapshot(coordinator):
    tables = ("discovery_source_outcomes", "discovery_source_labels", "discovery_cost_events",
              "discovery_cost_nodes", "discovery_cost_arms", "discovery_feedback_arms",
              "discovery_signal_terms", "discovery_seen", "discovery_batches")
    return {name: sorted(tuple(row) for row in coordinator.f.db.execute("SELECT * FROM " + name))
            for name in tables}


@pytest.mark.parametrize("failure,coarse", [
    ("kind", False), ("kind", True), ("authority", False), ("authority", True),
    ("policy", False), ("assets", False), ("assets", True),
])
def test_wrong_review_contract_cannot_change_feedback_or_finish_review(configured, tmp_path, failure, coarse):
    config, _, _ = configured
    worker = deepcopy(config)
    if coarse:
        worker["source_review"]["rules"] = []
    if failure == "kind":
        worker["source_review"]["data_kind"] = "recorded"
    elif failure == "authority":
        audit = json.loads(Path(config["audit"]).read_bytes())
        audit["baseline"] = "synthetic-other-authority"
        alternate = tmp_path / "other-audit.json"
        alternate.write_bytes(canonical(audit))
        worker.update(audit=str(alternate), baseline=None, reviewed_pointer=None)
    elif failure == "policy":
        worker["source_review"]["rules"][0]["id"] = "unapproved-policy"
    with closing(Coordinator(config)) as coordinator:
        deliver(config, failure + str(coarse), [("new.com", 1999, 200)], review_config=worker)
        item, = coordinator.queue.pending_reviews()
        if failure == "assets":
            path = Path(config["model"])
            path.write_bytes(path.read_bytes() + b" ")
        before = feedback_snapshot(coordinator)
        result = coordinator.tick()
        assert not result["receipts"] and len(result["errors"]) == 1
        assert feedback_snapshot(coordinator) == before
        assert not coordinator.f.db.execute("SELECT 1 FROM discovery_nodes WHERE id=?",
                                          ("source-result:" + item["job"],)).fetchone()
        assert tuple(coordinator.queue.db.execute("SELECT state,attempts FROM source_reviews WHERE job=?",
                                                 (item["job"],)).fetchone()) == ("pending", 1)
        assert coordinator.queue.db.execute("SELECT count(*) FROM source_review_receipts").fetchone()[0] == 0


@pytest.mark.parametrize("coarse", [False, True])
@pytest.mark.parametrize("damage", ["missing", "changed"])
def test_sidecar_failure_retries_without_learning_then_recovers_same_receipt(configured, coarse, damage):
    config, _, _ = configured
    worker = deepcopy(config)
    if coarse:
        worker["source_review"]["rules"] = []
    with closing(Coordinator(config)) as coordinator:
        deliver(config, damage + str(coarse), [("new.com", 1999, 200)], review_config=worker)
        item, = coordinator.queue.pending_reviews()
        path = item["review_path"]
        original = path.read_bytes()
        if damage == "missing":
            path.unlink()
        else:
            # Keep valid JSON and identical assertions, changing only bytes.
            path.write_bytes(original.rstrip(b"\n") + b" \n")
        before = feedback_snapshot(coordinator)
        result = coordinator.tick()
        assert not result["receipts"] and len(result["errors"]) == 1
        assert feedback_snapshot(coordinator) == before
        row = coordinator.queue.db.execute("SELECT state,available,attempts FROM source_reviews WHERE job=?",
                                           (item["job"],)).fetchone()
        assert row["state"] == "pending" and row["attempts"] == 1
        assert not coordinator.queue.pending_reviews()
        path.write_bytes(original)
        coordinator.queue.clock = lambda: row["available"] + 1
        recovered = coordinator.tick()
        assert not recovered["errors"] and len(recovered["receipts"]) == 1
        receipt, = recovered["receipts"]
        assert receipt["state"] == ("review_pending" if coarse else "settled")
        assert receipt["new_count"] == (0 if coarse else 1)
        assert receipt["review_sha256"] == item["review_manifest"]["result"]["sha256"]
        after = feedback_snapshot(coordinator)
        repeated = coordinator.tick()
        assert not repeated["receipts"] and not repeated["errors"]
        assert feedback_snapshot(coordinator) == after


def test_same_kind_unqualified_review_keeps_pending_feedback_without_evidence_label(configured):
    config, _, _ = configured
    coarse = deepcopy(config)
    coarse["source_review"]["rules"] = []
    with closing(Coordinator(config)) as coordinator:
        deliver(config, "legitimate-pending", [("new.com", 1999, 200)], review_config=coarse)
        result = coordinator.tick()
        assert not result["errors"] and result["receipts"][0]["state"] == "review_pending"
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_cost_events").fetchone()[0] == 3
        assert set(tuple(row) for row in coordinator.f.db.execute("SELECT target,label FROM discovery_source_labels")) == {
            ("source_located", 1), ("core_year_content", 1)}
        assert not coordinator.f.db.execute("SELECT 1 FROM discovery_seen").fetchone()
