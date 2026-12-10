"""A learned rule is part of the parser view of an exact original."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman import source_equivalence
from creeperman.core import canonical
from creeperman.parser_factory import tasks, text_qa, text_rules, workbench
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_queue import delivery


RAW = b"https://target.example/path\n"
URL = "https://source.example.org/original.txt"


def rule():
    return {"schema": "creeperman-text-rule-v1", "id": "equivalence-text-fixture", "version": 1,
        "input_kind": "decoded_text", "scope": {"origin_family": "text-equivalence-fixture"},
        "channel": {"mode": "line", "fields": {
            "url": {"type": "http_url", "required": True, "pattern": r"(https?://\S+)"}}}}


def task(version, **extra):
    return target_task({"source_id": "text-equivalence-fixture", "source_url": URL,
        "origin_family": "text-equivalence-fixture", "format": "text", "version": version,
        "expected_bytes": len(RAW), "checksums": {"sha1": hashlib.sha1(RAW).hexdigest()},
        "data_kind": "synthetic_fixture", **extra})


def claim(queue, worker):
    return queue.claim(worker, 1, ["text"], worker,
        parser_view=source_equivalence.parser_view(), parser_code=source_equivalence.parser_code())["items"]


def finish(queue, item, worker):
    manifest, original, _ = delivery(queue, item, worker, RAW)
    assert queue.complete(worker, item["token"], manifest, original)["status"] == "committed"


def test_old_generic_parser_cannot_suppress_a_new_text_rule(tmp_path):
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        donor, _ = queue.enqueue(task("generic"))
        item, = claim(queue, "donor")
        finish(queue, item, "donor")
        target, _ = queue.enqueue(task("learned", text_rule=rule()))
        assert target != donor
        item, = claim(queue, "rule-worker")
        assert item["id"] == target
        assert item["task"]["text_rule"] == rule()
        assert queue.db.execute("SELECT count(*) FROM source_reference_reuses WHERE job=?", (target,)).fetchone()[0] == 0


def test_identical_rule_and_execution_context_can_reuse_an_available_result(tmp_path):
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        donor, _ = queue.enqueue(task("first", text_rule=rule()))
        item, = claim(queue, "donor")
        finish(queue, item, "donor")
        target, _ = queue.enqueue(task("second", text_rule=rule()))
        assert target != donor
        assert claim(queue, "same-rule-worker") == []
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (target,)).fetchone()[0] == "reference_reused"
        assert queue.db.execute("SELECT donor FROM source_reference_reuses WHERE job=? AND active=1", (target,)).fetchone()[0] == donor


def release_receipt(tmp_path, parser_rule):
    """Real release evaluation; these synthetic labels test binding, not accuracy."""
    manifests = {}
    for split, hostname in (("train", "training.example"), ("holdout", "private.example")):
        raw = ("https://" + hostname + "/path\n").encode()
        original = tmp_path / (split + ".txt")
        label = tmp_path / (split + "-label.json")
        original.write_bytes(raw)
        context = {"source_url": URL, "origin_family": "text-equivalence-fixture", "record_locator": "document"}
        label.write_bytes(canonical(text_qa.oracle_result(text_qa.run_bytes(parser_rule, raw, context))))
        manifest = tmp_path / (split + ".json")
        manifest.write_text(json.dumps({"schema": workbench.CORPUS_SCHEMA,
            "corpus_kind": "synthetic_fixture", "labeler": "fixture-" + split,
            "cases": [{"id": split, "group": hostname, "split": split, "source_url": URL,
                "input": original.name, "expected": label.name}]}), encoding="utf-8")
        manifests[split] = manifest
    receipt = text_qa.evaluate_release(parser_rule, manifests["train"], manifests["holdout"])
    assert receipt["passed"]
    return receipt


def test_adoption_into_queued_job_invalidates_old_generic_membership(tmp_path):
    pytest.importorskip("re2")
    parser_rule = rule()
    receipt = release_receipt(tmp_path, parser_rule)
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.enqueue(task("generic"))
        item, = claim(queue, "donor")
        finish(queue, item, "donor")
        target, _ = queue.enqueue(task("queued"))
        assert queue.db.execute("SELECT count(*) FROM source_reference_members WHERE job=?", (target,)).fetchone()[0] > 0
        adopted = tasks.adopt_text(queue, target, parser_rule, receipt)
        assert adopted["adopted"] is True
        item, = claim(queue, "adopted-rule-worker")
        assert item["id"] == target
        assert item["task"]["text_rule"] == parser_rule
        assert queue.db.execute("SELECT count(*) FROM source_reference_reuses WHERE job=?", (target,)).fetchone()[0] == 0
