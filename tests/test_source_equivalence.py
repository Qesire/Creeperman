"""Synthetic content reuse is not a new acquisition, independent year, or EED."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman.core import canonical
from creeperman import source_equivalence
from creeperman.source_execution import parse_bytes
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_queue import delivery

RAW = b"http://fixture.example.org/page\n"


def task(name, raw=RAW, **fields):
    return target_task({"source_id": "synthetic:" + name, "source_url": "https://fixture.example.org/" + name,
        "origin_family": "synthetic-equivalence", "format": "urls", "expected_bytes": len(raw),
        "checksums": {"sha1": hashlib.sha1(raw).hexdigest()}, **fields})


def relation(tasks, view, *, observations=1):
    return {"id": "synthetic:equivalent-reference-view", "parser_view": view,
            "observations": observations, "basis": "user_reported", "members": tasks,
            "scope": "synthetic fixture comparison; no historical website evidence"}


def claim(queue, worker, *, view=None, code=True, pull="first", count=2):
    return queue.claim(worker, count, ["urls"], pull, parser_view=view,
                       parser_code=source_equivalence.parser_code() if code is True else code)


def finish(queue, item, worker, raw=RAW):
    manifest, original, _ = delivery(queue, item, worker, raw)
    assert queue.complete(worker, item["token"], manifest, original)["status"] == "committed"
    return manifest, original


def test_signature_is_a_multiset_and_keeps_literal_host_and_url_identity():
    rows = [{"hostname": "fixture.example.org", "original_url": "http://fixture.example.org/a", "raw_reference": "http://fixture.example.org/a"},
            {"hostname": "www.fixture.example.org", "original_url": "http://www.fixture.example.org/a", "raw_reference": "www.fixture.example.org/a"}]
    a, b, repeated = (source_equivalence.ReferenceSignature() for _ in range(3))
    for row in rows:
        a.add(row)
        repeated.add(row)
    for row in reversed(rows):
        b.add({**row, "observed_year": 1998, "member_path": "/OTHER/PATH", "position": [8, 9]})
    assert a.report() == b.report()
    repeated.add(rows[0])
    assert repeated.report() != a.report()
    changed = source_equivalence.ReferenceSignature()
    for row in rows:
        changed.add({**row, "raw_reference": str(row["raw_reference"]).upper()})
    assert changed.report()["multiset_sha256"] != a.report()["multiset_sha256"]


def test_full_parser_preserves_different_locators_and_dates_but_finds_equal_references():
    first = canonical({"hostname": "fixture.example.org", "original_url": "http://fixture.example.org/a", "observed_year": 1996,
                       "raw_reference": "http://fixture.example.org/a", "locator": {"member_path": "/A.HTM"}})
    second = canonical({"hostname": "fixture.example.org", "original_url": "http://fixture.example.org/a", "observed_year": 2001,
                        "raw_reference": "http://fixture.example.org/a", "locator": {"member_path": "/B.HTM"}})
    def parse(raw):
        bound = {"schema": "source-execution-v1", "source_id": "synthetic", "source_url": "https://fixture.example.org/input",
                 "origin_family": "synthetic", "format": "observations", "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}
        return parse_bytes(bound, raw)
    left, left_raw = parse(first)
    right, right_raw = parse(second)
    assert left["input"] != right["input"] and left["result"] != right["result"]
    assert left["reference_content"] == right["reference_content"]
    assert json.loads(left_raw)["record"]["observed_year"] == 1996
    assert json.loads(right_raw)["record"]["observed_year"] == 2001
    assert json.loads(left_raw)["record"]["locator"]["member_path"] == "/A.HTM"
    assert json.loads(right_raw)["record"]["locator"]["member_path"] == "/B.HTM"


def test_reuses_available_parser_after_original_deleted_without_new_completion(tmp_path):
    view = source_equivalence.parser_view()
    with closing(SourceQueue(tmp_path)) as queue:
        first_id, _ = queue.enqueue(task("same-file", version="catalog-v1"))
        item, = claim(queue, "first", view=view)["items"]
        manifest, original = finish(queue, item, "first")
        from pathlib import Path
        Path(original["path"]).unlink()
        # A metadata revision creates a different acquisition descriptor for
        # the same immutable file. The retained binding avoids another GET.
        second_id, _ = queue.enqueue(task("same-file", version="catalog-v2"))
        assert first_id != second_id
        assert claim(queue, "second", view=view)["items"] == []
        row = queue.db.execute("SELECT state,attempts,manifest,raw_cache FROM source_jobs WHERE id=?", (second_id,)).fetchone()
        assert tuple(row) == ("reference_reused", 0, None, None)
        receipt = json.loads(queue.db.execute("SELECT receipt FROM source_reference_reuses WHERE job=?", (second_id,)).fetchone()[0])
        assert receipt["parser_result"] == manifest["result"] and receipt["donor"] == first_id
        assert receipt["original_acquired"] is False and receipt["inherited_year_keys"] == 0
        assert receipt["independent_evidence_review_required"] is True
        status = queue.summary()
        assert status["states"] == {"parsed": 1, "reference_reused": 1}
        assert status["parsed_input_bytes"] == len(RAW) and status["observation_records"] == 1
        assert status["reference_content_reuse"]["declared_original_bytes_avoided"] == len(RAW)
        assert status["qualified_new_eed"] is None
        assert queue.db.execute("SELECT count(*) FROM source_reviews").fetchone()[0] == 0


def test_explicit_relation_avoids_parallel_alternatives_and_then_second_download(tmp_path, monkeypatch):
    view = source_equivalence.parser_view()
    a, b = task("carrier-a"), task("carrier-b", RAW + b"\n")
    monkeypatch.setattr(source_equivalence, "adopted_relations", lambda: (relation([a, b], view),))
    with closing(SourceQueue(tmp_path)) as queue:
        first_id, _ = queue.enqueue(a)
        second_id, _ = queue.enqueue(b)
        item, = claim(queue, "azure", view=view, count=5)["items"]
        assert item["id"] == first_id
        assert claim(queue, "aws", view=view)["items"] == []
        finish(queue, item, "azure")
        assert claim(queue, "aws", view=view, pull="after-completion")["items"] == []
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (second_id,)).fetchone()[0] == "reference_reused"
        assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 1


def test_failed_donor_allows_alternative_and_different_view_never_waits(tmp_path, monkeypatch):
    view = source_equivalence.parser_view()
    a, b = task("carrier-a"), task("carrier-b", RAW + b"\n")
    monkeypatch.setattr(source_equivalence, "adopted_relations", lambda: (relation([a, b], view),))
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(a)
        second_id, _ = queue.enqueue(b)
        item, = claim(queue, "azure", view=view)["items"]
        queue.fail("azure", item["token"], "synthetic transport failure", retry_after=300)
        other, = claim(queue, "aws", view=view)["items"]
        assert other["id"] == second_id


@pytest.mark.parametrize("worker_view", [None, "new-adapter-capability"])
def test_unknown_or_changed_capability_does_not_apply_known_relation(tmp_path, monkeypatch, worker_view):
    view = source_equivalence.parser_view()
    a, b = task("carrier-a"), task("carrier-b", RAW + b"\n")
    monkeypatch.setattr(source_equivalence, "adopted_relations", lambda: (relation([a, b], view),))
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(a)
        queue.enqueue(b)
        assert len(claim(queue, "new-worker", view=worker_view)["items"]) == 2


def test_changed_bytes_or_missing_donor_cannot_suppress_acquisition(tmp_path):
    view = source_equivalence.parser_view()
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task("same-file", version="first"))
        item, = claim(queue, "first", view=view)["items"]
        manifest, _ = finish(queue, item, "first")
        changed, _ = queue.enqueue(task("same-file", RAW + b"\n", version="changed"))
        current, = claim(queue, "second", view=view)["items"]
        assert current["id"] == changed
        queue.result_path(manifest["result"]["sha256"]).unlink()
        missing, _ = queue.enqueue(task("same-file", version="missing-donor"))
        current, = claim(queue, "third", view=view)["items"]
        assert current["id"] == missing


def test_equal_references_do_not_suppress_a_different_edition_year(tmp_path, monkeypatch):
    view = source_equivalence.parser_view()
    a, b = task("edition-1996"), task("edition-2001", RAW + b"\n")
    a.pop("source_semantics")
    b.pop("source_semantics")
    a, b = target_task(a, coverage="1996"), target_task(b, coverage="2001")
    monkeypatch.setattr(source_equivalence, "adopted_relations", lambda: (relation([a, b], view),))
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(a)
        second, _ = queue.enqueue(b)
        item, = claim(queue, "first", view=view)["items"]
        assert claim(queue, "second", view=view, pull="waiting")["items"] == []
        finish(queue, item, "first")
        item, = claim(queue, "second", view=view)["items"]
        assert item["id"] == second
        assert queue.db.execute("SELECT count(*) FROM source_reference_reuses").fetchone()[0] == 0


def test_capability_upgrade_reopens_only_unacquired_alias_and_keeps_receipt(tmp_path, monkeypatch):
    view = source_equivalence.parser_view()
    with closing(SourceQueue(tmp_path)) as queue:
        donor, _ = queue.enqueue(task("same-file", version="first"))
        item, = claim(queue, "first", view=view)["items"]
        finish(queue, item, "first")
        alias, _ = queue.enqueue(task("same-file", version="second"))
        assert claim(queue, "second", view=view)["items"] == []
    monkeypatch.setattr(source_equivalence, "parser_view", lambda: "new-capability")
    monkeypatch.setattr(source_equivalence, "parser_code", lambda: "new-code")
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (donor,)).fetchone()[0] == "parsed"
        item, = claim(queue, "new-worker", view="new-capability")["items"]
        assert item["id"] == alias
        retained = queue.db.execute("SELECT receipt,active FROM source_reference_reuses WHERE job=?", (alias,)).fetchone()
        assert retained["active"] == 0 and json.loads(retained["receipt"])["parser_view"] == view


def test_old_and_new_workers_cannot_reclose_restored_alias_under_the_old_view(tmp_path, monkeypatch):
    old_view, old_code = source_equivalence.parser_view(), source_equivalence.parser_code()
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task("same-file", version="first"))
        item, = claim(queue, "first", view=old_view)["items"]
        finish(queue, item, "first")
        alias, _ = queue.enqueue(task("same-file", version="second"))
        assert claim(queue, "second", view=old_view)["items"] == []
    monkeypatch.setattr(source_equivalence, "parser_view", lambda: "new-capability")
    monkeypatch.setattr(source_equivalence, "parser_code", lambda: "new-code")
    with closing(SourceQueue(tmp_path)) as queue:
        for index, (view, code) in enumerate(((old_view, old_code), (None, None), (old_view, old_code))):
            reply = claim(queue, "old-worker", view=view, code=code, pull=str(index))
            assert reply["items"] == [] and reply["claim_state"] == "parser_capability_wait"
            assert tuple(queue.db.execute("SELECT state,attempts FROM source_jobs WHERE id=?", (alias,)).fetchone()) == ("queued", 0)
        item, = claim(queue, "new-worker", view="new-capability")["items"]
        assert item["id"] == alias
        finish(queue, item, "new-worker")
        assert claim(queue, "old-worker", view=old_view, code=old_code, pull="after-new")["items"] == []
        assert queue.db.execute("SELECT count(*) FROM source_leases WHERE job=?", (alias,)).fetchone()[0] == 1


def test_later_different_period_witness_reopens_a_reference_alias(tmp_path, monkeypatch):
    view = source_equivalence.parser_view()
    a, b = task("carrier-a"), task("carrier-b", RAW + b"\n")
    for value in (a, b):
        value.pop("source_semantics")
    a, b = target_task(a, coverage="1996"), target_task(b, coverage="1996")
    monkeypatch.setattr(source_equivalence, "adopted_relations", lambda: (relation([a, b], view),))
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(a)
        item, = claim(queue, "first", view=view)["items"]
        finish(queue, item, "first")
        alias, _ = queue.enqueue(b)
        assert claim(queue, "second", view=view)["items"] == []
        b.pop("source_semantics")
        revised = target_task(b, coverage="2001")
        assert queue.enqueue(revised) == (alias, False)
        item, = claim(queue, "second", view=view, pull="new-evidence")["items"]
        assert item["id"] == alias
        assert queue.db.execute("SELECT active FROM source_reference_reuses WHERE job=?", (alias,)).fetchone()[0] == 0


def test_content_comparison_does_not_rewrite_two_already_completed_sources(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        a, _ = queue.enqueue(task("carrier-a"))
        b, _ = queue.enqueue(task("carrier-b", RAW + b"\n"))
        items = claim(queue, "worker", count=2)["items"]
        for item in items:
            finish(queue, item, "worker", RAW if item["id"] == a else RAW + b"\n")
        status = queue.summary()
        assert status["states"] == {"parsed": 2}
        assert status["reference_content_reuse"]["equal_reference_results"] == 1
        assert status["reference_content_reuse"]["declared_original_bytes_avoided"] == 0
        assert queue.db.execute("SELECT count(DISTINCT result_sha) FROM source_jobs").fetchone()[0] == 2


def test_reported_production_relations_are_historical_reference_views_only():
    groups = source_equivalence.adopted_relations()
    assert {group["observations"] for group in groups} == {7858, 27}
    for group in groups:
        assert group["basis"] == "user_reported" and group["local_comparison_executed"] is False
        assert group["parser_view"] == "reported:8639236"
        assert group["parser_view"] != source_equivalence.parser_view()
        assert len(group["members"]) == 2
        assert all(member["checksums"].get("sha1") and member["expected_bytes"] for member in group["members"])
