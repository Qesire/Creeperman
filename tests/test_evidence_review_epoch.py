"""An approved settle artifact uses one central import and one v2 finish."""
import json

import pytest

from creeperman.baseline_index import BaselineIndex, CacheMiss
from creeperman.core import audit_binding, canonical, sha
from creeperman.discovery_feedback import record_cost
from creeperman.discovery_epoch import DiscoveryEpoch
from creeperman.evidence_review_epoch import APPROVAL, _stage_reviewed_decisions, finish_settlement
from test_competition_actions import declare, v2  # noqa: F401
from test_discovery_policy import artifact, reviewed


def test_reviewed_proof_stream_preserves_bytes_and_checks_later_items(tmp_path):
    source = tmp_path / "reviewed.jsonl"
    destination = tmp_path / "staged.jsonl"
    first = {"source_sha256": "a" * 64, "record_locator": {"note": "字节", "byte": 12},
             "reason": "padding" * 160000}
    second = {"body_sha256": "b" * 64, "record_locator": "page:2"}
    source.write_bytes(canonical(first) + b"\r\n" + canonical(second).rstrip(b"\n"))
    _stage_reviewed_decisions(source, destination, sha(source))
    assert destination.read_bytes() == source.read_bytes()
    source.write_bytes(canonical(first) + canonical({**second, "record_locator": None}))
    with pytest.raises(ValueError, match="original evidence digest and locator"):
        _stage_reviewed_decisions(source, destination, sha(source))


def test_selected_review_recovers_award_before_finish(v2, tmp_path, monkeypatch):
    frontier, epoch, authority, _, operator, rules = v2
    node = artifact(frontier, "approved-review")
    directory = reviewed(tmp_path, authority, "approval-batch", [
        ("new.com", 1999), ("same.org", 1999), ("old.com", 1999),
    ])
    approval_path = tmp_path / "approval.json"
    approval_path.write_bytes(canonical({
        "schema": APPROVAL, "scope_id": "approved:all", "node_id": node,
        "report_sha256": sha(directory / "report.json"),
        "reviewed_decisions_sha256": sha(directory / "reviewed_decisions.jsonl"),
        "cost_event_ids": ["proof:fixture-review"],
    }))
    with frontier.db:
        record_cost(frontier.policy, "proof:fixture-review", node, stage="review",
                    requests=0, received_bytes=0, active_seconds=.060)
    declare(epoch, node, approval_path, operator, "approved", initial=True)
    with pytest.raises(ValueError, match="declare and select"):
        finish_settlement(epoch, "approved", directory)
    assert epoch.choose_action()["action_id"] == "approved"
    cache = tmp_path / "published-baseline-index"
    with pytest.raises(CacheMiss, match="1999"):
        finish_settlement(epoch, "approved", directory, baseline_index=cache)
    assert not cache.exists()
    _, annual = audit_binding(authority[1], authority[2])
    with BaselineIndex(authority[0], annual, cache, years=[1999]):
        pass
    indexes = {path.name: sha(path) for path in cache.glob("*.fences")}
    original = (directory / "reviewed_decisions.jsonl").read_bytes()
    (directory / "reviewed_decisions.jsonl").write_bytes(original + b"\n")
    with pytest.raises(ValueError, match="frozen approval"):
        finish_settlement(epoch, "approved", directory)
    (directory / "reviewed_decisions.jsonl").write_bytes(original)
    assert frontier.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 0

    def interrupt(*args, **kwargs):
        raise OSError("simulated interruption after central import")

    with monkeypatch.context() as failure:
        failure.setattr(epoch, "finish", interrupt)
        with pytest.raises(OSError, match="after central import"):
            finish_settlement(epoch, "approved", directory, baseline_index=cache)
    existing = frontier.db.execute("SELECT id,new_count FROM discovery_batches WHERE prior=0").fetchone()
    assert existing["new_count"] == 1
    assert not epoch._strategy_state()["events"]

    result = finish_settlement(epoch, "approved", directory, baseline_index=cache)
    assert result["batch"]["idempotent"] and result["batch"]["batch_id"] == existing["id"]
    assert result["outcome"]["state"] == "complete"
    assert {r["hostname"] for r in result["outcome"]["records"]} == {"new.com", "same.org", "old.com"}
    assert result["outcome"]["cost"] == {"requests": 0, "bytes": 0, "wall_millis": 60}
    with monkeypatch.context() as completed:
        def no_import(*args, **kwargs):
            pytest.fail("completed receipt must not restage the central import")

        completed.setattr(frontier.policy, "import_settlement", no_import)
        repeated = finish_settlement(epoch, "approved", directory, baseline_index=cache)
    assert repeated == result
    assert {path.name: sha(path) for path in cache.glob("*.fences")} == indexes
    assert not (tmp_path / ".baseline-index").exists()
    assert epoch._strategy_state()["events"][0]["net_eed_units"] == 6321
    assert len(epoch._strategy_state()["events"]) == 1
    stored = frontier.db.execute("SELECT body FROM discovery_batch_cost_evidence WHERE batch_id=?", (existing["id"],))
    assert json.loads(stored.fetchone()[0])["event_ids"] == ["proof:fixture-review"]
    with pytest.raises(ValueError, match="retained individual evidence changed"), frontier.db:
        frontier.db.execute("UPDATE discovery_reviewed_records SET record=json_set(record,'$.reason','changed') WHERE batch_id=?",
                            (existing["id"],))
        finish_settlement(epoch, "approved", directory, baseline_index=cache)

    second = DiscoveryEpoch(frontier, "second-approved-epoch")
    second.initialize(baseline=authority[0], audit=authority[1], model=authority[2], rules=rules,
                      budget=epoch.context()["budget"], data_kind="synthetic_fixture")
    other = reviewed(tmp_path, authority, "other-approval-batch", [("other.com", 1999)])
    other_approval = tmp_path / "other-approval.json"
    other_approval.write_bytes(canonical({
        **json.loads(approval_path.read_bytes()), "scope_id": "other:all",
        "report_sha256": sha(other / "report.json"),
        "reviewed_decisions_sha256": sha(other / "reviewed_decisions.jsonl"),
    }))
    declare(second, node, other_approval, operator, "other", initial=True)
    assert second.choose_action()["action_id"] == "other"
    with pytest.raises(ValueError, match="cost already belongs"):
        finish_settlement(second, "other", other)
    assert frontier.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 1
