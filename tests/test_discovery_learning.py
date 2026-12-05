"""Online ranking behavior and receipt/sample identity; synthetic fixtures only."""
from contextlib import closing
import hashlib
import json
import math

import pytest

from creeperman.core import canonical
from creeperman import catalog_relevance
from creeperman.discovery_feedback import record_cost, record_outcome, select_unconfigured, summary
from creeperman.discovery_learning import backfill, batch_features as model_features
from creeperman.discovery_policy import DEFAULT, tokens
from creeperman.discovery_rank import batch_features
from creeperman.source_frontier import Frontier, SCHEMA, spec


def configure_catalog(frontier, *tasks):
    """Register the fixture's current source operations, preserving policy inputs."""
    catalog_relevance.register_seeds(frontier.db, {"schema": SCHEMA, "seeds": list(tasks)})


def source(policy, name, *, parent=None, context="", url="https://example.invalid/common", family="fixture"):
    return policy.register("artifact:" + name, kind="artifact", family=family,
                           url=url, context=context, operator="fixture", parent=parent)


def outcome(policy, name, node, value, *, target="core_year_content", original=None, **kwargs):
    provenance = {"input": {"sha256": original}} if original else None
    return record_outcome(policy, "fixture:" + name, node, facts={target: value},
                          scope="parser:" + name, provenance=provenance, **kwargs)


def features(policy, node):
    row = policy.db.execute("SELECT * FROM discovery_nodes WHERE id=?", (node,)).fetchone()
    return batch_features(policy, [({"priority": 1, "depth": 0}, row)])[0][2]


def test_receipts_change_real_frontier_choice_and_survive_restart(tmp_path):
    path = tmp_path / "f.sqlite"
    with closing(Frontier(path)) as f, f.db:
        configure_catalog(f, spec("ia", "search", "generic catalogue"), spec("ia", "search", "historical capture index"))
        bad = f.enqueue(spec("ia", "search", "generic catalogue"), "bad", 0, 20, "seed", "fixture")
        good = f.enqueue(spec("ia", "search", "historical capture index"), "good", 0, 10, "seed", "fixture")
        assert f.choose(["ia"], None)["id"] == bad
        negative = source(f.policy, "bad-result", parent="catalog:" + bad)
        positive = source(f.policy, "good-result", parent="catalog:" + good)
        outcome(f.policy, "bad", negative, False)
        outcome(f.policy, "good", positive, True)
        assert f.choose(["ia"], None)["id"] == good
        assert features(f.policy, "catalog:" + good)["core_arm_mean"] > .5
        assert features(f.policy, "catalog:" + bad)["core_arm_mean"] < .5
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        before = summary(f.policy)["learning"]["targets"]
    with closing(Frontier(path)) as f:
        assert f.choose(["ia"], None)["id"] == good
        assert summary(f.policy)["learning"]["targets"] == before
        rows = [f.db.execute("SELECT * FROM tasks WHERE id=?", (v,)).fetchone() for v in (bad, good)]
        assert select_unconfigured(f.policy, "catalog", rows, explore=True)["id"] == bad


def test_pending_unknown_and_failed_http_do_not_train_negative(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        n = source(f.policy, "unresolved")
        outcome(f.policy, "pending", n, None)
        record_cost(f.policy, "failed", n, stage="download", requests=1, received_bytes=5,
                    active_seconds=1, provenance={"http_status": 503})
        assert summary(f.policy)["learning"]["state"] == "waiting_for_known_labels"
        assert summary(f.policy)["learning"]["targets"] == {}
        assert features(f.policy, n)["core_arm_mean"] == .5
        assert features(f.policy, n)["core_arm_support"] == 0


def test_same_record_derivatives_are_one_training_unit(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for index, flavor in enumerate(("auk", "parquet")):
            n = source(f.policy, flavor, url=f"https://zenodo.org/api/records/3701455/files/fixture-{flavor}.tar.gz/content")
            outcome(f.policy, flavor, n, True, original=str(index) * 64)
        learning = summary(f.policy)["learning"]
        assert learning["targets"]["core_year_content"]["positive"] == 1
        assert summary(f.policy)["labels"]["core_year_content"]["positive"] == 2
        assert features(f.policy, n)["core_arm_support"] == 1
        assert f.db.execute("SELECT unit_key FROM discovery_learning_units").fetchone()[0] == "publisher:zenodo:record:3701455"


def test_later_core_member_replaces_observed_negative_without_extra_support(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        negative = source(f.policy, "modern", context="modern", url="https://zenodo.org/records/3701455/files/a.tar.gz")
        positive = source(f.policy, "core", context="historical", url="https://zenodo.org/records/3701455/files/b.tar.gz")
        outcome(f.policy, "first", negative, False)
        outcome(f.policy, "later", positive, True)
        outcome(f.policy, "another-negative", negative, False)
        totals = summary(f.policy)["learning"]["targets"]["core_year_content"]
        assert totals["positive"] == 1 and totals["negative"] == 0
        assert totals["positive_mass"] == pytest.approx(1)
        assert totals["negative_mass"] == pytest.approx(0, abs=1e-12)
        assert features(f.policy, positive)["core_arm_support"] == 1
        assert summary(f.policy)["labels"]["core_year_content"] == {"positive": 1, "negative": 2}
        old = list(map(tuple, f.db.execute("SELECT * FROM discovery_learning_units")))
        backfill(f.policy)
        assert list(map(tuple, f.db.execute("SELECT * FROM discovery_learning_units"))) == old


def test_original_reparse_and_review_versions_do_not_inflate_support(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for name in ("first", "mirror", "reparse"):
            n = source(f.policy, name)
            outcome(f.policy, name, n, True, original="a" * 64)
            outcome(f.policy, name + "-review", n, True, original="a" * 64, target="evidence_bearing")
        targets = summary(f.policy)["learning"]["targets"]
        assert targets["core_year_content"]["positive"] == 1
        assert targets["evidence_bearing"]["positive"] == 1


def test_frozen_bucket_record_binding_survives_legacy_replay(tmp_path):
    path = tmp_path / "f.sqlite"
    with closing(Frontier(path)) as f, f.db:
        for name in ("auk", "parquet"):
            n = source(f.policy, name, url=f"https://zenodo.org/api/files/bucket/{name}.tar.gz")
            outcome(f.policy, name, n, True, original=hashlib.sha256(name.encode()).hexdigest(),
                    learning_record={"provider": "zenodo", "record_id": "3701455", "key": "zenodo:record:3701455"})
        assert summary(f.policy)["learning"]["targets"]["core_year_content"]["positive"] == 1
        # Auxiliary model identity is not injected into old immutable receipts.
        assert "source_record" not in json.loads(f.db.execute("SELECT provenance FROM discovery_source_outcomes").fetchone()[0])
        backfill(f.policy)
        # Rebuild derived model tables; additive receipt metadata must suffice.
        for table in ("units", "subjects", "terms", "arms", "totals"):
            f.db.execute("DELETE FROM discovery_learning_" + table)
        f.db.execute("DELETE FROM discovery_feedback_meta WHERE key='source-learner:outcomes-v1'")
    with closing(Frontier(path)) as f:
        assert summary(f.policy)["learning"]["targets"]["core_year_content"]["positive"] == 1


def test_later_validated_record_identity_merges_fallback_without_extra_support(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        old = source(f.policy, "legacy-bucket", url="https://zenodo.org/api/files/bucket/auk.tar.gz")
        known = source(f.policy, "known-record", url="https://zenodo.org/records/3701455/files/parquet.tar.gz")
        outcome(f.policy, "old", old, True, original="a" * 64)
        outcome(f.policy, "known", known, False, original="b" * 64)
        assert sum(summary(f.policy)["learning"]["targets"]["core_year_content"][key]
                   for key in ("positive", "negative")) == 2
        # Same immutable outcome is replayed with a newly retained valid hint.
        assert not outcome(f.policy, "old", old, True, original="a" * 64,
            learning_record={"provider": "zenodo", "record_id": "3701455", "key": "zenodo:record:3701455"})
        totals = summary(f.policy)["learning"]["targets"]["core_year_content"]
        assert totals["positive"] == 1 and totals["negative"] == 0
        assert totals["positive_mass"] == pytest.approx(1)
        assert totals["negative_mass"] == pytest.approx(0)
        assert set(row[0] for row in f.db.execute("SELECT unit_key FROM discovery_learning_subjects")) == {
            "publisher:zenodo:record:3701455"}


def test_different_original_version_on_same_node_does_not_reuse_old_unit(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        node = source(f.policy, "reused-node")
        outcome(f.policy, "old-version", node, False, original="a" * 64)
        outcome(f.policy, "new-version", node, True, original="b" * 64)
        counts = summary(f.policy)["learning"]["targets"]["core_year_content"]
        assert counts["positive"] == counts["negative"] == 1
        assert f.db.execute("SELECT count(*) FROM discovery_learning_subjects").fetchone()[0] == 2


def test_receipt_and_replacement_rollback_together(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f:
        with f.db:
            first = source(f.policy, "first", url="https://zenodo.org/records/3701455/files/a.tar.gz")
            second = source(f.policy, "second", url="https://zenodo.org/records/3701455/files/b.tar.gz")
            outcome(f.policy, "old", first, False)
        before = summary(f.policy)["learning"]
        with pytest.raises(RuntimeError, match="rollback"):
            with f.db:
                outcome(f.policy, "new", second, True)
                raise RuntimeError("rollback")
        assert summary(f.policy)["learning"] == before
        assert f.db.execute("SELECT count(*) FROM discovery_source_outcomes WHERE event_id='fixture:new'").fetchone()[0] == 0


def test_explicit_record_identity_conflict_does_not_group_by_url_alone(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for index in range(2):
            n = source(f.policy, str(index), url=f"https://zenodo.org/records/3701455/files/{index}.tar.gz")
            outcome(f.policy, str(index), n, True, original=str(index) * 64, learning_record=None)
        keys = [row[0] for row in f.db.execute("SELECT unit_key FROM discovery_learning_units")]
        assert len(keys) == 2 and all(key.startswith("original:") for key in keys)


def test_class_normalization_does_not_reward_common_platform_word(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for index in range(100):
            n = source(f.policy, str(index), url="", context="platform")
            outcome(f.policy, str(index), n, index < 90)
        score = model_features(f.policy, [["platform"], ["unknown"]], ["cold", "cold"])
        # A word present in every positive AND every negative is uninformative.
        # Raw log-count ranking had log((1+90)/(1+10)) extra for 'platform'.
        assert score[0]["core_model_score"] == pytest.approx(score[1]["core_model_score"])
        assert score[0]["core_model_score"] == pytest.approx(math.log(91 / 11))
        old = f.db.execute("SELECT pos,neg FROM discovery_signal_terms WHERE target='core_year_content' AND term='platform'").fetchone()
        assert math.log((1 + old[0]) / (1 + old[1])) > 2


def test_longer_path_and_unknown_padding_do_not_multiply_signal(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for index in range(20):
            n = source(f.policy, str(index), url="", context="capture original" if index < 10 else "modern records")
            outcome(f.policy, str(index), n, index < 10)
        values = model_features(f.policy, [["capture"], ["capture", "original"],
                                           ["capture", "unseen", "padding"]], ["cold"] * 3)
        assert values[0]["core_model_score"] == pytest.approx(values[1]["core_model_score"])
        assert values[0]["core_model_score"] == pytest.approx(values[2]["core_model_score"])


def test_model_matches_sklearn_multinomial_nb_reference(tmp_path):
    np = pytest.importorskip("numpy")
    sklearn = pytest.importorskip("sklearn.naive_bayes")
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        for index, text in enumerate(("historical capture index", "capture directory", "modern reference", "capture modern")):
            n = source(f.policy, str(index), url="", context=text)
            outcome(f.policy, str(index), n, index < 2)
        units = f.db.execute("SELECT * FROM discovery_learning_units WHERE target='core_year_content'").fetchall()
        vocab = sorted({term for row in units for term in json.loads(row["terms"])})
        X = np.array([[json.loads(row["terms"]).get(term, 0) for term in vocab] for row in units])
        y = np.array([row["label"] for row in units])
        model = sklearn.MultinomialNB(alpha=1.0, class_prior=[.5, .5]).fit(X, y)
        ts = [["capture", "index"], ["modern"], ["unknown"]]
        query = np.array([[int(term in selected) for term in vocab] for selected in ts], dtype=float)
        query /= np.maximum(1, query.sum(axis=1, keepdims=True))
        oracle = model._joint_log_likelihood(query)
        actual = model_features(f.policy, ts, ["cold"] * len(ts))
        assert [row["core_model_score"] for row in actual] == pytest.approx((oracle[:, 1] - oracle[:, 0]).tolist())


def test_old_outcomes_backfill_in_bounded_restartable_batches(tmp_path):
    path = tmp_path / "f.sqlite"
    with closing(Frontier(path)) as f, f.db:
        for index in range(140):
            n = source(f.policy, str(index), context="fixture")
            outcome(f.policy, str(index), n, index % 2 == 0)
        for table in ("units", "subjects", "terms", "arms", "totals"):
            f.db.execute("DELETE FROM discovery_learning_" + table)
        f.db.execute("DELETE FROM discovery_feedback_meta WHERE key='source-learner:outcomes-v1'")
    with closing(Frontier(path)) as f:
        first = summary(f.policy)["learning"]
        assert first["backfill_pending"]
        assert sum(first["targets"]["core_year_content"][k] for k in ("positive", "negative")) == 128
        assert backfill(f.policy, 5) == {"scopes_replayed": 5, "model_updates": 5, "more": True}
    with closing(Frontier(path)) as f:
        later = summary(f.policy)["learning"]
        assert not later["backfill_pending"]
        assert later["targets"]["core_year_content"]["positive"] == 70
        assert later["targets"]["core_year_content"]["negative"] == 70
        assert backfill(f.policy) == {"scopes_replayed": 0, "model_updates": 0, "more": False}


def test_explicit_saved_policy_contract_is_preserved(tmp_path):
    explicit = {**DEFAULT, "order_by": [{"field": "static_priority", "direction": "desc"}]}
    with closing(Frontier(tmp_path / "f.sqlite", policy=explicit)) as f, f.db:
        configure_catalog(f, spec("ia", "search", "modern"), spec("ia", "search", "historical"))
        bad = f.enqueue(spec("ia", "search", "modern"), "bad", 0, 20, "seed", "fixture")
        good = f.enqueue(spec("ia", "search", "historical"), "good", 0, 10, "seed", "fixture")
        outcome(f.policy, "bad", source(f.policy, "bad", parent="catalog:" + bad), False)
        outcome(f.policy, "good", source(f.policy, "good", parent="catalog:" + good), True)
        assert f.choose(["ia"], None)["id"] == bad
        assert f.policy.config["order_by"] == explicit["order_by"]


def test_batched_node_resolution_preserves_order_and_handles_legacy_gap(tmp_path):
    with closing(Frontier(tmp_path / "f.sqlite")) as f, f.db:
        configure_catalog(f, *(spec("ia", "search", "synthetic " + str(index)) for index in range(128)))
        for index in range(128):
            f.enqueue(spec("ia", "search", "synthetic " + str(index)), "fixture", 0, 1, "seed", "fixture")
        rows = f.db.execute("SELECT * FROM tasks ORDER BY id").fetchall()
        trace = []
        f.db.set_trace_callback(trace.append)
        pairs = f.policy._register_rows("catalog", rows)
        f.db.set_trace_callback(None)
        assert len(trace) == 1
        assert [node["id"] for _, node in pairs] == ["catalog:" + row["id"] for row in rows]
        f.db.execute("DELETE FROM discovery_nodes WHERE id=?", (pairs[17][1]["id"],))
        repaired = f.policy._register_rows("catalog", rows)
        assert [node["id"] for _, node in repaired] == [node["id"] for _, node in pairs]
