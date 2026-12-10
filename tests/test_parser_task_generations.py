"""Explicit parser work follows the rule being assessed, with durable old ACKs."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import threading

import pytest

from creeperman.core import canonical
from creeperman.parser_factory import store, tasks
from creeperman.parser_factory.workbench import evaluate
from creeperman.source_frontier import Frontier
from test_parser_factory_tasks import asking, imported, prepared


def stored_task(frontier, task_id):
    return frontier.db.execute("SELECT body FROM parser_factory_task_requests WHERE id=?", (task_id,)).fetchone()[0]


def test_same_question_after_rule_install_opens_current_work_without_rewriting_history(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        request = asking([document])
        old = tasks.request(frontier, request)
        original = stored_task(frontier, old["id"])
        store.install(frontier, spec, receipt)
        current = tasks.request(frontier, request)
        assert current["id"] != old["id"]
        assert current["state"] == "open"
        assert current["incumbent"]["revision"] == receipt["revision"]
        assert [task["id"] for task in tasks.list_tasks(frontier)] == [current["id"]]
        assert tasks.get_task(frontier, old["id"])["state"] == "superseded"
        assert stored_task(frontier, old["id"]) == original


def test_second_adoption_keeps_first_ack_replay_and_current_activation(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    newer = {**spec, "version": "2"}
    newer_receipt = evaluate(newer, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        request = asking([document])
        first = tasks.request(frontier, request)
        old_ack = tasks.adopt(frontier, first["id"], spec, receipt)
        old_receipt = frontier.db.execute("SELECT body FROM parser_factory_task_adoptions WHERE task_id=?",
                                          (first["id"],)).fetchone()[0]
        second = tasks.request(frontier, request)
        assert second["id"] != first["id"] and second["state"] == "open"
        new_ack = tasks.adopt(frontier, second["id"], newer, newer_receipt)
        assert new_ack["state"] == "adopted"
        assert tasks.adopt(frontier, first["id"], spec, receipt) == old_ack
        assert tasks.adopt(frontier, second["id"], newer, newer_receipt) == new_ack
        assert store.summary(frontier)["active_rules"][0]["revision"] == newer_receipt["revision"]
        assert frontier.db.execute("SELECT body FROM parser_factory_task_adoptions WHERE task_id=?",
                                   (first["id"],)).fetchone()[0] == old_receipt


def test_same_incumbent_merges_samples_into_one_bounded_question(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        store.install(frontier, spec, evaluate(spec, manifest))
        first = imported(frontier, (manifest.parent / "training.html").read_bytes())
        second = imported(frontier, b"<p>Another retained inventory sample</p>", "https://catalog.example.org/catalog/2")
        task = tasks.request(frontier, asking([first]))
        repeated = tasks.request(frontier, asking([second]))
        assert repeated["id"] == task["id"]
        assert {sample["document"] for sample in repeated["documents"]} == {first, second}
        assert tasks.summary(frontier)["explicit_requests"] == 1


def test_legacy_identity_is_reused_only_for_its_incumbent(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        request = asking([document])
        created = tasks.request(frontier, request)
        body = json.loads(stored_task(frontier, created["id"]))
        legacy_id = tasks._id("assess_rule_gap", {"scope": body["scope"], "goal": body["goal"],
                                                "evidence": body["trigger"]["evidence"]})
        body["id"] = legacy_id
        with frontier.db:
            frontier.db.execute("UPDATE parser_factory_task_requests SET id=?,body=? WHERE id=?",
                                (legacy_id, canonical(body).decode(), created["id"]))
        original = stored_task(frontier, legacy_id)
        repeated = tasks.request(frontier, request)
        assert repeated["id"] == legacy_id and tasks.summary(frontier)["explicit_requests"] == 1
        store.install(frontier, spec, evaluate(spec, manifest))
        current = tasks.request(frontier, request)
        assert current["id"] != legacy_id and current["state"] == "open"
        assert stored_task(frontier, legacy_id) == original


def contended_request(frontier, request, mutation):
    """Use two real WAL connections; release the writer after request waits."""
    ready, start, writing = threading.Event(), threading.Event(), threading.Event()
    path = frontier.db.execute("PRAGMA database_list").fetchone()[2]

    def work():
        with closing(Frontier(path)) as other:
            other.db.set_trace_callback(lambda sql: writing.set() if sql == "BEGIN IMMEDIATE" else None)
            ready.set()
            assert start.wait(5), "request was not started"
            return tasks.request(other, request)

    with ThreadPoolExecutor(max_workers=1) as workers:
        pending = workers.submit(work)
        assert ready.wait(5), "request connection was not ready"
        with frontier.db:
            frontier.db.execute("BEGIN IMMEDIATE")
            mutation()
            start.set()
            assert writing.wait(5), "request did not reach its write transaction"
            assert not pending.done(), "request did not wait for the writer"
        return pending.result(timeout=5)


def test_request_uses_incumbent_activated_while_waiting_for_writer(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    newer = {**spec, "version": "2"}
    newer_receipt = evaluate(newer, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        # Register both immutable rule revisions, then pause on the first.
        store.install(frontier, spec, receipt)
        store.install(frontier, newer, newer_receipt)
        store.rollback(frontier, spec["id"], receipt["revision"])
        tasks.request(frontier, asking([document], purpose="Initialize task schema"))

        def activate():
            frontier.db.execute("UPDATE parser_factory_active SET revision=? WHERE rule_id=?",
                                (newer_receipt["revision"], spec["id"]))

        current = contended_request(frontier, asking([document]), activate)
        assert current["state"] == "open"
        assert current["incumbent"]["revision"] == newer_receipt["revision"]
        assert tasks.request(frontier, asking([document]))["id"] == current["id"]


@pytest.mark.parametrize("change", ["body_released", "parse_incomplete"])
def test_sample_revalidated_after_waiting_for_writer(tmp_path, change):
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, b"<p>Retained source inventory</p>")
        tasks.request(frontier, asking([document], purpose="Initialize task schema"))

        def invalidate():
            if change == "body_released":
                frontier.db.execute("DELETE FROM bodies")
            else:
                frontier.db.execute("DELETE FROM source_document_parses WHERE document_id=?", (document,))

        with pytest.raises(ValueError, match="retained|completely imported"):
            contended_request(frontier, asking([document]), invalidate)
        assert tasks.summary(frontier)["explicit_requests"] == 1
