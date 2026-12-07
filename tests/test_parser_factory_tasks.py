"""Agent handoff facts, exact task coverage and local adoption; synthetic data."""
from contextlib import closing
from copy import deepcopy
import json
import socket
import urllib.request

import pytest

from creeperman.parser_factory import runtime, store, tasks
from creeperman.parser_factory.workbench import evaluate
from creeperman.source_frontier import Frontier
from test_parser_factory_workbench import URL, case, corpus, dump, rule


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Agent task handoff and adoption must not contact any service")
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)


def imported(frontier, raw, url=URL):
    with frontier.db:
        return frontier.import_document_bytes(raw, "html", url, "fixture-historical-catalog")


def asking(documents, *, purpose="Extract the explicitly requested capture inventory", **scope):
    return {"schema": tasks.REQUEST_SCHEMA,
        "scope": {"host": "catalog.example.org", "page_type": "captures", "path_prefix": "/catalog", **scope},
        "goal": {"purpose": purpose, "requested_fields": ["url", "title", "temporalCoverage"]},
        "documents": documents, "evidence": {"reason": "Explicit retained source-inventory request"}}


def prepared(root, *, second=False):
    root.mkdir()
    manifest = corpus(root)
    if second:
        data = json.loads(manifest.read_text())
        data["cases"].append(case(root, "second", "train", coverage="2000"))
        dump(manifest, data)
    return rule(), manifest


def test_ordinary_pages_and_summary_create_no_task_tables_or_body_reads(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, b"<p>No source records in this valid ordinary page</p>")
        statements = []
        frontier.db.set_trace_callback(statements.append)
        assert tasks.note_document(frontier, document, URL) == 0
        assert tasks.list_tasks(frontier) == []
        assert tasks.summary(frontier)["explicit_requests"] == 0
        assert not frontier.db.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'parser_factory_%'").fetchone()
        assert not any("FROM bodies" in sql for sql in statements)


def test_explicit_request_identity_merges_samples_and_exposes_existing_extraction(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        first = imported(frontier, b'<a href="/catalog/next">Next inventory page</a>')
        second = imported(frontier, b"<p>Another retained source page</p>", URL + "/2")
        task = tasks.request(frontier, asking([first]))
        assert task["kind"] == "assess_rule_gap" and task["incumbent"] is None
        assert task["existing_extraction"]["documents"][0]["record_counts"]["ordinary"] == 1
        merged = tasks.request(frontier, asking([second]))
        assert merged["id"] == task["id"]
        assert {item["document"] for item in merged["documents"]} == {first, second}
        assert tasks.summary(frontier)["explicit_requests"] == 1
        assert merged["trigger"]["kind"] == "explicit_request"
        assert "missing_parser" not in json.dumps(merged)


def test_declared_scope_only_collects_bounded_document_references(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        first = imported(frontier, b"<p>First authoring sample</p>")
        task = tasks.request(frontier, asking([first]))
        for number in range(8):
            doc = imported(frontier, f"<p>Sample {number}</p>".encode(), URL + f"/{number}")
            with frontier.db:
                tasks.note_document(frontier, doc, URL + f"/{number}")
        other = imported(frontier, b"<p>Outside the declared page route</p>", "https://catalog.example.org/elsewhere")
        assert tasks.note_document(frontier, other, "https://catalog.example.org/elsewhere") == 0
        found = tasks.get_task(frontier, task["id"])
        assert len(found["documents"]) == tasks.MAX_DOCUMENTS == 5
        assert other not in {sample["document"] for sample in found["documents"]}
        assert not any("raw" in sample or "body" in sample for sample in found["documents"])


@pytest.mark.parametrize("invalid", ["missing", "released", "outside", "unfinished", "no_goal"])
def test_requests_require_complete_retained_samples_and_a_specific_goal(tmp_path, invalid):
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, b"<p>Retained sample</p>")
        request = asking([document])
        if invalid == "missing":
            request["documents"] = ["unknown"]
        elif invalid == "released":
            frontier.db.execute("DELETE FROM bodies")
        elif invalid == "outside":
            request["scope"]["path_prefix"] = "/different"
        elif invalid == "unfinished":
            frontier.db.execute("DELETE FROM source_document_parses WHERE document_id=?", (document,))
        else:
            request["goal"]["purpose"] = ""
        frontier.db.commit()
        with pytest.raises(ValueError):
            tasks.request(frontier, request)
        assert not frontier.db.execute("SELECT 1 FROM sqlite_schema WHERE name='parser_factory_task_requests'").fetchone()


def test_failure_is_a_derived_diagnostic_and_empty_is_not_a_repair(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    spec["empty_xpath"] = '//*[@data-empty="true"]'
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        store.install(frontier, spec, evaluate(spec, manifest))
        good = imported(frontier, (manifest.parent / "training.html").read_bytes())
        bad = imported(frontier, b'<a href="/catalog/followup">Ordinary link</a><p>Verify this input</p>')
        imported(frontier, b'<p data-empty="true">No records</p>', URL + "/empty")
        task, = tasks.list_tasks(frontier)
        assert task["kind"] == "triage_rule_input"
        assert task["trigger"]["template_change_confirmed"] is False
        assert {sample["document"] for sample in task["documents"]} == {good, bad}
        assert {sample["role"] for sample in task["documents"]} == {"failure", "previous_success"}
        assert tasks.get_task(frontier, task["id"])["trigger"]["error"] == "no_items_and_no_declared_empty_state"
        assert not frontier.db.execute("SELECT 1 FROM sqlite_schema WHERE name='parser_factory_task_requests'").fetchone()
        assert frontier.db.execute("SELECT count(*) FROM observations WHERE parent=? AND locator='0'", (bad,)).fetchone()[0] == 1


def test_engine_revalidation_is_derived_without_fetching_or_creating_requests(tmp_path, monkeypatch):
    spec, manifest = prepared(tmp_path / "labels")
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        store.install(frontier, spec, evaluate(spec, manifest))
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        monkeypatch.setattr(runtime, "ENGINE_VERSION", "next-engine")
        task, = tasks.list_tasks(frontier)
        assert task["kind"] == "revalidate_rule" and task["documents"][0]["document"] == document
        assert tasks.summary(frontier)["revalidation_required"] == 1
        assert tasks.summary(frontier)["explicit_requests"] == 0


def test_exact_task_qa_adopts_and_counts_only_its_rule_documents(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        imported(frontier, b'<a href="https://other.example.org/unrelated.cdx">Web archive CDX index</a>', URL + "/other")
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        task = tasks.request(frontier, asking([document]))
        result = tasks.adopt(frontier, task["id"], spec, receipt)
        assert result["state"] == "adopted" and result["validation"]["status_counts"] == {"ok": 1}
        assert result["projection"]["records"] == 1
        assert result["projection"]["witnessed_candidates"] == 1
        assert result["projection"]["consumer_intake_or_claims"] == "not_measured"
        assert result["network_requests"] == 0
        assert tasks.adopt(frontier, task["id"], spec, receipt) == result
        assert task["id"] not in {item["id"] for item in tasks.list_tasks(frontier)}
        assert tasks.get_task(frontier, task["id"])["state"] == "adopted"
        assert tasks.summary(frontier)["adopted"] == 1


def test_every_available_task_sample_requires_exact_training_coverage(tmp_path):
    spec, manifest = prepared(tmp_path / "labels", second=True)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        first = imported(frontier, (manifest.parent / "training.html").read_bytes())
        second = imported(frontier, (manifest.parent / "second.html").read_bytes())
        task = tasks.request(frontier, asking([first, second]))
        incomplete = json.loads(manifest.read_text())
        incomplete["cases"] = [case for case in incomplete["cases"] if case["id"] != "second"]
        dump(manifest.parent / "incomplete.json", incomplete)
        with pytest.raises(ValueError, match="every retained task sample"):
            tasks.adopt(frontier, task["id"], spec, evaluate(spec, manifest.parent / "incomplete.json"))
        assert store.summary(frontier)["active_rules"] == []
        adopted = tasks.adopt(frontier, task["id"], spec, evaluate(spec, manifest))
        assert adopted["validation"]["status_counts"] == {"ok": 2}


def test_authoring_sample_cannot_be_holdout_even_at_a_different_url(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    data = json.loads(manifest.read_text())
    hidden = data["cases"][1]
    hidden["source_url"] = URL + "/alternate"
    expected_path = manifest.parent / hidden["expected"]
    expected = json.loads(expected_path.read_text())
    expected["records"][0]["metadata_source_url"] = hidden["source_url"]
    expected["records"][0]["parser_source_url"] = hidden["source_url"]
    dump(expected_path, expected)
    dump(manifest, data)
    receipt = evaluate(spec, manifest)
    assert receipt["passed"]
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "hidden.html").read_bytes())
        task = tasks.request(frontier, asking([document]))
        with pytest.raises(ValueError, match="cannot be release holdout"):
            tasks.adopt(frontier, task["id"], spec, receipt)


def test_released_samples_are_unverified_and_no_available_sample_cannot_adopt(tmp_path):
    spec, manifest = prepared(tmp_path / "labels", second=True)
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        first = imported(frontier, (manifest.parent / "training.html").read_bytes())
        second = imported(frontier, (manifest.parent / "second.html").read_bytes())
        task = tasks.request(frontier, asking([first, second]))
        with frontier.db:
            frontier.db.execute("DELETE FROM bodies WHERE sha=(SELECT sha FROM documents WHERE id=?)", (second,))
        result = tasks.adopt(frontier, task["id"], spec, receipt)
        assert result["resolution"] == "unavailable_samples_unverified"
        assert result["validation"]["unverified_documents"] == [second]
        assert not result["validation"]["all_task_samples_verified"]
    with closing(Frontier(tmp_path / "empty.db")) as frontier:
        first = imported(frontier, (manifest.parent / "training.html").read_bytes())
        task = tasks.request(frontier, asking([first]))
        with frontier.db:
            frontier.db.execute("DELETE FROM bodies")
        with pytest.raises(ValueError, match="at least one available"):
            tasks.adopt(frontier, task["id"], spec, receipt)
        assert store.summary(frontier)["active_rules"] == []


def test_stale_task_never_overwrites_a_new_incumbent(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        old_task = tasks.request(frontier, asking([document]))
        old_result = tasks.adopt(frontier, old_task["id"], spec, receipt)
        pending = tasks.request(frontier, asking([document], purpose="Assess another explicitly requested field"))
        newer = {**spec, "version": "2"}
        newer_receipt = evaluate(newer, manifest)
        store.install(frontier, newer, newer_receipt)
        assert tasks.get_task(frontier, pending["id"])["state"] == "superseded"
        with pytest.raises(ValueError, match="incumbent changed"):
            tasks.adopt(frontier, pending["id"], {**spec, "version": "3"}, evaluate({**spec, "version": "3"}, manifest))
        assert tasks.adopt(frontier, old_task["id"], spec, receipt) == old_result
        assert store.summary(frontier)["active_rules"][0]["revision"] == newer_receipt["revision"]


def test_interrupted_adoption_resumes_once_without_reinstalling(tmp_path, monkeypatch):
    spec, manifest = prepared(tmp_path / "labels")
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        task = tasks.request(frontier, asking([document]))
        original = store.project_changes
        def interrupted(*args, **kwargs):
            raise RuntimeError("synthetic interruption after atomic installation")
        monkeypatch.setattr(store, "project_changes", interrupted)
        with pytest.raises(RuntimeError, match="synthetic interruption"):
            tasks.adopt(frontier, task["id"], spec, receipt)
        assert tasks.get_task(frontier, task["id"])["state"] == "adopting"
        assert store.summary(frontier)["active_rules"][0]["revision"] == receipt["revision"]
        monkeypatch.setattr(store, "project_changes", original)
        result = tasks.adopt(frontier, task["id"], spec, receipt)
        assert result["state"] == "adopted" and result["projection"]["new_observations"] == 1
        assert tasks.adopt(frontier, task["id"], spec, receipt) == result


def test_accepted_empty_sample_remains_empty_without_a_supply_claim(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    spec["empty_xpath"] = '//*[@data-empty="true"]'
    raw = b'<p data-empty="true">No capture files listed</p>'
    (manifest.parent / "empty.html").write_bytes(raw)
    dump(manifest.parent / "empty.expected.json", {"status": "empty", "records": []})
    data = json.loads(manifest.read_text())
    data["cases"].append({"id": "empty", "group": "empty-state", "split": "train", "input": "empty.html",
        "source_url": URL, "expected": "empty.expected.json"})
    dump(manifest, data)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        task = tasks.request(frontier, asking([imported(frontier, raw)]))
        result = tasks.adopt(frontier, task["id"], spec, evaluate(spec, manifest))
        assert result["validation"]["status_counts"] == {"empty": 1}
        assert result["projection"]["records"] == result["projection"]["witnessed_candidates"] == 0


def test_repair_uses_old_and_failed_task_samples_as_training_not_self_labels(tmp_path):
    spec, manifest = prepared(tmp_path / "labels")
    initial_receipt = evaluate(spec, manifest)
    changed_case = case(manifest.parent, "changed", "train")
    changed_path = manifest.parent / changed_case["input"]
    changed_path.write_text(changed_path.read_text().replace('"entries":', '"updated":'))
    # Independent fixture contract: the publisher renamed its item-array key.
    expected = manifest.parent / changed_case["expected"]
    expected.write_text(expected.read_text().replace("json:script:0/entries/", "json:script:0/updated/"))
    data = json.loads(manifest.read_text())
    data["cases"].append(changed_case)
    dump(manifest, data)
    candidate = deepcopy(spec)
    candidate["version"] = "2"
    candidate["channels"].insert(0, {**deepcopy(spec["channels"][0]), "id": "updated-data", "items": "/updated/*"})
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        store.install(frontier, spec, initial_receipt)
        imported(frontier, (manifest.parent / "training.html").read_bytes())
        imported(frontier, changed_path.read_bytes())
        task, = tasks.list_tasks(frontier)
        assert task["kind"] == "triage_rule_input"
        receipt = evaluate(candidate, manifest)
        result = tasks.adopt(frontier, task["id"], candidate, receipt)
        assert result["state"] == "adopted" and result["validation"]["status_counts"] == {"ok": 2}
        assert result["projection"]["records"] == 2
        assert store.repairs(frontier)[0]["state"] == "superseded"
        assert tasks.list_tasks(frontier) == []
        assert store.summary(frontier)["status_counts"]["failed_contract"] == 1  # history survives


def test_adoption_replay_does_not_consume_another_rules_pending_documents(tmp_path):
    from test_parser_factory_store import evaluated
    spec, manifest = prepared(tmp_path / "labels")
    other = {**rule(), "id": "other-capture", "host": "other.example.org"}
    other, other_receipt, other_raw = evaluated(tmp_path / "other-labels", other)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        other_document = imported(frontier, other_raw, "https://other.example.org/catalog/captures")
        store.install(frontier, other, other_receipt)
        document = imported(frontier, (manifest.parent / "training.html").read_bytes())
        task = tasks.request(frontier, asking([document]))
        result = tasks.adopt(frontier, task["id"], spec, evaluate(spec, manifest), limit=1)
        assert result["state"] == "adopted"
        assert frontier.db.execute("SELECT document FROM parser_factory_changes WHERE rule_id=?", (other["id"],)).fetchone()[0] == other_document
        assert not frontier.db.execute("SELECT 1 FROM parser_factory_document_runs WHERE rule_id=?", (other["id"],)).fetchone()


def test_bounded_adoption_stays_pending_until_its_sample_projections_finish(tmp_path):
    spec, manifest = prepared(tmp_path / "labels", second=True)
    receipt = evaluate(spec, manifest)
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        documents = [imported(frontier, (manifest.parent / (name + ".html")).read_bytes()) for name in ("training", "second")]
        task = tasks.request(frontier, asking(documents))
        partial = tasks.adopt(frontier, task["id"], spec, receipt, limit=1)
        assert partial["state"] == "adopting" and partial["resolution"] == "pending_projection"
        assert len(partial["projection"]["pending_documents"]) == 1
        finished = tasks.adopt(frontier, task["id"], spec, receipt, limit=1)
        assert finished["state"] == "adopted" and finished["projection"]["new_observations"] == 2
        assert tasks.adopt(frontier, task["id"], spec, receipt, limit=1) == finished


def test_projection_failure_never_claims_task_resolution(tmp_path, monkeypatch):
    spec, manifest = prepared(tmp_path / "labels")
    with closing(Frontier(tmp_path / "source.db")) as frontier:
        task = tasks.request(frontier, asking([imported(frontier, (manifest.parent / "training.html").read_bytes())]))
        def failed(*args, **kwargs):
            raise TypeError("synthetic projection integration failure")
        monkeypatch.setattr(frontier, "observe_many", failed)
        result = tasks.adopt(frontier, task["id"], spec, evaluate(spec, manifest))
        assert result["state"] == "adopting" and result["resolution"] == "projection_failed"
        assert result["projection"]["records"] == result["projection"]["witnessed_candidates"] == 0
