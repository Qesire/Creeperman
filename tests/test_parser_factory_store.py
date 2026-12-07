"""Adopted rules in the actual Pages/Frontier path; all samples are synthetic."""
from contextlib import closing
from copy import deepcopy
import json
import socket
import urllib.request
from types import SimpleNamespace

import pytest

from creeperman.parser_factory import runtime, store
from creeperman.parser_factory.workbench import evaluate
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA as PAGE_SCHEMA, follow
from creeperman.source_queue import SourceQueue
from test_parser_factory_workbench import URL, corpus, rule


def evaluated(root, spec=None):
    """Use independently written fixtures, then obtain a real evaluator receipt."""
    spec = rule() if spec is None else spec
    root.mkdir(parents=True, exist_ok=True)
    manifest = corpus(root)
    data = json.loads(manifest.read_text())
    for case in data["cases"]:
        case["source_url"] = "https://" + spec["host"] + spec["path_prefix"].rstrip("/") + "/captures"
        expected_path = root / case["expected"]
        expected = json.loads(expected_path.read_text())
        expected["records"][0]["metadata_source_url"] = case["source_url"]
        expected["records"][0]["parser_source_url"] = case["source_url"]
        lookup = spec["channels"][0]["fields"]["title"].get("lookup")
        if lookup:
            # The intended normalization is specified independently of runtime.
            expected["records"][0]["title"] = lookup[expected["records"][0]["title"]]
        expected_path.write_text(json.dumps(expected))
    manifest.write_text(json.dumps(data))
    receipt = evaluate(spec, manifest)
    assert receipt["passed"] is True
    return spec, receipt, (root / "training.html").read_bytes()


def observed(frontier, *, rules_only=False):
    where = " WHERE locator LIKE 'parser-rule:%'" if rules_only else ""
    return {(row["parent"], row["resource_id"], row["locator"]): row["body"] for row in frontier.db.execute(
        "SELECT parent,resource_id,locator,body FROM observations" + where)}


@pytest.fixture
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("parser factory must not fetch a page or contact a model")
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(urllib.request, "urlopen", forbidden)


def test_no_active_rules_add_no_state_or_observations(tmp_path, offline):
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier, frontier.db:
        frontier.import_document_bytes(b'<a href="/ordinary.cdx">Web archive CDX index</a>', "html", URL, "fixture")
        assert not frontier.db.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'parser_factory_%'").fetchone()
        assert store.summary(frontier)["active_rules"] == []
        assert store.repairs(frontier) == []
        assert not observed(frontier, rules_only=True)
        assert len(observed(frontier)) >= 1


def test_evaluated_rule_reaches_existing_source_intake_with_date_roles(tmp_path, offline):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    path = tmp_path / "sources.sqlite"
    with closing(Frontier(path)) as frontier:
        result = store.install(frontier, spec, receipt)
        assert result["activated"] and result["queued_documents"] == 0
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", URL, "fixture-historical-catalog")
        rows = [json.loads(body) for body in observed(frontier, rules_only=True).values()]
        assert len(rows) == 1
        record = rows[0]
        assert record["metadata_date"] == "2026-12-07"
        assert record["temporalCoverage"] == "1998"
        assert record["parser_source_document"] == document
        assert record["parser_rule_revision"] == receipt["revision"]
        assert record["historical_year_verified"] is False and record["qualification"] == "not_evaluated"
        before = observed(frontier)
        with frontier.db:
            assert frontier.import_document_bytes(raw, "html", URL, "fixture-historical-catalog") == document
        assert observed(frontier) == before
        assert store.summary(frontier)["status_counts"] == {"ok": 1}
        assert store.install(frontier, spec, receipt)["activated"] is False
        with closing(SourceQueue(tmp_path / "queue", path)) as queue:
            queue.intake()
            tasks = [json.loads(row[0]) for row in queue.db.execute("SELECT task FROM source_jobs")]
            task, = [task for task in tasks if task["source_url"] == "https://archive.example.org/training.cdx"]
            assert task["source_semantics"]["core_years"] == [1998]
            assert task["source_semantics"]["historical_year_verified"] is False
            assert task["source_semantics"]["qualification"] == "not_evaluated"
            assert task["metadata_witness"]["source_sha256"]
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_rule_failure_does_not_rollback_normal_pages_and_repairs_are_bounded(tmp_path, offline):
    spec = rule()
    spec["empty_xpath"] = '//*[@data-empty="true"]'
    spec, receipt, _ = evaluated(tmp_path / "labels", spec)
    bad = (b'<a href="/ordinary.cdx">Web archive CDX index</a>'
           b'<script id="__NEXT_DATA__">{"entries":[{"url":"/broken.cdx","coverage":"1998",'
           b'"published":"2026-12-07"}]}</script>')
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        scope = {"host": spec["host"], "paths": ["/catalog"], "seeds": [URL], "family": "fixture"}
        pages.init({"schema": PAGE_SCHEMA, "scopes": [scope], "discover_sources": False})
        store.install(frontier, spec, receipt)
        row = frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (URL,)).fetchone()
        with frontier.db:
            state = pages._finish_page(row, scope, "received", 200, {"content-type": "text/html"}, bad, 20)
        assert state == "parsed"
        assert any(json.loads(body)["url"] == "https://catalog.example.org/ordinary.cdx"
                   for body in observed(frontier).values())
        assert not observed(frontier, rules_only=True)
        with frontier.db:
            # Same immutable page does not repeatedly increment the drift count.
            frontier.import_document_bytes(bad, "html", URL, "fixture")
            for index in range(4):
                frontier.import_document_bytes(bad, "html", URL + "/" + str(index), "fixture")
            frontier.import_document_bytes(b'<p data-empty="true">No records</p>', "html", URL + "/empty", "fixture")
        repair, = store.repairs(frontier)
        assert repair["occurrences"] == 5
        assert len(repair["samples"]) == store.SAMPLE_LIMIT == 3
        assert repair["error"] == "missing required field: title"
        assert all(set(sample) == {"document", "source_url"} for sample in repair["samples"])
        assert "<script" not in json.dumps(repair)
        assert store.summary(frontier)["status_counts"] == {"empty": 1, "failed_contract": 5}
        assert store.summary(frontier)["open_repairs"] == 1


def test_partial_projection_exception_rolls_back_only_rule_rows(tmp_path, monkeypatch, offline):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        store.install(frontier, spec, receipt)
        original = frontier.observe_many

        def interrupted(parent, provider, records, **kwargs):
            rows = list(records)
            if rows and str(rows[0][0]).startswith("parser-rule:"):
                original(parent, provider, rows[:1], **kwargs)
                raise TypeError("simulated integration failure after first write")
            return original(parent, provider, rows, **kwargs)

        monkeypatch.setattr(frontier, "observe_many", interrupted)
        with frontier.db:
            frontier.import_document_bytes(b'<a href="/ordinary.cdx">Web archive index</a>' + raw, "html", URL, "fixture")
        assert not observed(frontier, rules_only=True)
        assert any(json.loads(body)["url"].endswith("/ordinary.cdx") for body in observed(frontier).values())
        assert not frontier.db.execute("SELECT 1 FROM source_candidates WHERE url='https://archive.example.org/training.cdx'").fetchone()
        assert store.repairs(frontier)[0]["error"] == "projection_exception:TypeError"


def test_activation_replays_only_matching_retained_documents_then_update_and_rollback(tmp_path, offline):
    first, first_receipt, raw = evaluated(tmp_path / "v1")
    second = deepcopy(first)
    second["version"] = "2"
    second["channels"][0]["fields"]["title"]["lookup"] = {
        "Web capture index training": "Historical captures training", "Web capture index hidden": "Historical captures hidden"}
    second, second_receipt, _ = evaluated(tmp_path / "v2", second)
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", URL, "fixture")
            other = frontier.import_document_bytes(raw, "html", "https://other.example.org/catalog/captures", "fixture")
            outside = frontier.import_document_bytes(raw, "html", "https://catalog.example.org/unrelated/page", "fixture")
        while frontier.refresh_document_metadata(limit=2)["more"]:
            pass
        anchors = observed(frontier)
        assert store.install(frontier, first, first_receipt)["queued_documents"] == 1
        report = frontier.refresh_document_metadata(limit=1)
        assert report["parser_factory"]["projected"] == 1
        assert not report["more"]
        assert frontier.db.execute("SELECT document FROM parser_factory_document_runs").fetchone()[0] == document
        assert all(frontier.db.execute("SELECT 1 FROM parser_factory_document_runs WHERE document=?", (doc,)).fetchone() is None
                   for doc in (other, outside))
        v1_observations = observed(frontier)
        assert all(v1_observations[key] == value for key, value in anchors.items())
        assert store.install(frontier, second, second_receipt)["queued_documents"] == 1
        report = frontier.refresh_document_metadata(limit=1)
        assert report["parser_factory"]["projected"] == 1
        v2_observations = observed(frontier)
        assert all(v2_observations[key] == value for key, value in v1_observations.items())
        assert len(observed(frontier, rules_only=True)) == 2
        assert {json.loads(value)["title"] for value in observed(frontier, rules_only=True).values()} == {
            "Web capture index training", "Historical captures training"}
        assert store.project_changes(frontier)["considered"] == 0
        rolled = store.rollback(frontier, first["id"], first_receipt["revision"])
        assert rolled["activated"] is True and rolled["queued_documents"] == 0
        assert observed(frontier) == v2_observations  # Historical rows are never silently invalidated.
        with frontier.db:
            newer = frontier.import_document_bytes(raw, "html", URL + "/after-rollback", "fixture")
        record, = [json.loads(value) for key, value in observed(frontier, rules_only=True).items() if key[0] == newer]
        assert record["parser_rule_revision"] == first_receipt["revision"]
        assert store.summary(frontier)["active_rules"][0]["version"] == "1"


def test_missing_retained_body_is_reported_without_fetch_or_hot_retry(tmp_path, offline):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", URL, "fixture")
            frontier.db.execute("DELETE FROM bodies WHERE sha=(SELECT sha FROM documents WHERE id=?)", (document,))
        assert store.install(frontier, spec, receipt)["queued_documents"] == 1
        result = store.project_changes(frontier)
        assert result["unavailable"] == 1 and result["projected"] == 0 and not result["more"]
        assert store.project_changes(frontier)["considered"] == 0
        assert store.summary(frontier)["status_counts"] == {"unavailable": 1}
        assert store.repairs(frontier) == []  # Missing storage is not evidence of template drift.
        with frontier.db:
            assert frontier.import_document_bytes(raw, "html", URL, "fixture") == document
        assert store.summary(frontier)["status_counts"] == {"ok": 1}
        assert len(observed(frontier, rules_only=True)) == 1


@pytest.mark.parametrize("bad", ["failed", "revision", "groups", "duplicates", "comparisons", "engine", "no_positive"])
def test_bad_qa_receipt_cannot_activate_rule(tmp_path, bad):
    spec, receipt, _ = evaluated(tmp_path / "labels")
    if bad == "failed":
        receipt["passed"] = False
    elif bad == "revision":
        receipt["revision"] = "0" * 64
    elif bad == "groups":
        receipt["case_groups"]["holdout"] = receipt["case_groups"]["train"]
    elif bad == "duplicates":
        receipt["duplicate_inputs"] = 1
    elif bad == "engine":
        receipt["engine_version"] = "unknown-engine"
    elif bad == "no_positive":
        receipt["positive_counts"]["holdout"] = 0
    else:
        receipt["comparisons"].pop()
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        with pytest.raises(ValueError):
            store.install(frontier, spec, receipt)
        assert store.summary(frontier)["active_rules"] == []


@pytest.mark.parametrize("field,value", [("host", "other.example.org"), ("path_prefix", "/other"), ("page_type", "other")])
def test_update_cannot_silently_expand_scope(tmp_path, field, value):
    first, first_receipt, _ = evaluated(tmp_path / "v1")
    changed = deepcopy(first)
    changed["version"] = "2"
    changed[field] = value
    changed, changed_receipt, _ = evaluated(tmp_path / "v2", changed)
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        store.install(frontier, first, first_receipt)
        with pytest.raises(ValueError, match="scope"):
            store.install(frontier, changed, changed_receipt)
        assert store.summary(frontier)["active_rules"][0]["revision"] == first_receipt["revision"]
        with pytest.raises(ValueError, match="unknown"):
            store.rollback(frontier, first["id"], "0" * 64)


def test_engine_upgrade_requires_revalidation_before_running_or_reusing_old_projection(tmp_path, monkeypatch, offline):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        store.install(frontier, spec, receipt)
        with frontier.db:
            frontier.import_document_bytes(raw, "html", URL, "fixture")
        before = observed(frontier)
        monkeypatch.setattr(runtime, "ENGINE_VERSION", "incompatible-next-engine")
        with frontier.db:
            frontier.import_document_bytes(raw, "html", URL, "fixture")
            frontier.import_document_bytes(b'<a href="/ordinary.cdx">Web archive index</a>' + raw,
                                           "html", URL + "/new", "fixture")
        assert len(observed(frontier, rules_only=True)) == 1
        assert all(observed(frontier)[key] == value for key, value in before.items())
        report = store.summary(frontier)
        assert report["revalidation_required"] == [spec["id"]]
        assert report["active_rules"][0]["state"] == "requires_revalidation"
        assert report["status_counts"] == {"ok": 1}
        with pytest.raises(ValueError, match="receipt"):
            store.install(frontier, spec, receipt)


@pytest.mark.parametrize("operation", ["reuse_local", "run"])
def test_pages_only_service_replays_adopted_rules_without_catalog_tick(tmp_path, offline, operation):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    path = tmp_path / "sources.sqlite"
    with closing(Frontier(path)) as frontier:
        pages = PageFrontier(frontier)
        urls = [URL + "/" + str(index) for index in range(3)]
        scope = {"host": spec["host"], "paths": ["/catalog"], "seeds": urls, "family": "fixture"}
        pages.init({"schema": PAGE_SCHEMA, "scopes": [scope], "discover_sources": True})
        with frontier.db:
            for url in urls:
                row = frontier.db.execute("SELECT * FROM page_tasks WHERE url=?", (url,)).fetchone()
                assert pages._finish_page(row, scope, "received", 200, {"content-type": "text/html"}, raw, 20) == "parsed"
        pages.reuse_local(max_local_pages=10)
        assert store.install(frontier, spec, receipt)["queued_documents"] == 3

        def forbidden(url):
            raise AssertionError("adopting a parser must reuse the retained pages")

        for index in range(3):
            if operation == "reuse_local":
                report = pages.reuse_local(max_local_pages=1)
            else:
                report = pages.run(1, 0, None, None, "synthetic parser test", forbidden, max_local_pages=1)
            assert report["parser_factory"]["considered"] == 1
            assert report["parser_factory"]["projected"] == 1
            assert report["parser_factory"]["more"] is (index < 2)
            assert report["attempted_this_run"] == 0
        assert store.summary(frontier)["pending_replays"] == 0
        assert store.summary(frontier)["status_counts"] == {"ok": 3}
        assert len(observed(frontier, rules_only=True)) == 3
        with closing(SourceQueue(tmp_path / "queue", path)) as queue:
            assert queue.intake()["enqueued"] >= 1
            tasks = [json.loads(row[0]) for row in queue.db.execute("SELECT task FROM source_jobs")]
            assert any(task["source_url"] == "https://archive.example.org/training.cdx" for task in tasks)


def test_pages_follow_drains_parser_replays_without_idle_waits(tmp_path, offline):
    spec, receipt, raw = evaluated(tmp_path / "labels")
    path = tmp_path / "sources.sqlite"

    class NoIdleWhileQueued:
        done = False

        def is_set(self):
            return self.done

        def wait(self, seconds):
            raise AssertionError("follow slept while bounded parser replays were still queued")

    with closing(Frontier(path)) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema": PAGE_SCHEMA, "scopes": [], "discover_sources": False})
        # Retained snapshots can predate this independent Pages service. There
        # are no page tasks, network work, or Catalog ticks to keep follow busy.
        with frontier.db:
            for index in range(3):
                frontier.import_document_bytes(raw, "html", URL + "/" + str(index), "fixture")
        assert store.install(frontier, spec, receipt)["queued_documents"] == 3
        stop, reports = NoIdleWhileQueued(), []

        def report(value):
            reports.append(value)
            if len(reports) == 3:
                stop.done = True

        options = SimpleNamespace(db=path, scopes=None, heartbeat=None, stop_file=None, daily_budget=0,
                                  interval=0, max_depth=None, max_children=None, max_local_pages=1,
                                  user_agent="synthetic parser test", idle_seconds=60)
        follow(pages, options, None, stop=stop, report=report)
        assert [value["parser_factory"]["more"] for value in reports] == [True, True, False]
        assert all(value["parser_factory"]["projected"] == 1 for value in reports)
        assert all(value["attempted_this_run"] == 0 and value["work_state"] == "active" for value in reports)
        assert store.summary(frontier)["pending_replays"] == 0
