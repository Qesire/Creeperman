"""The Agent handoff reconnects to the real discovery and source lease paths."""
from contextlib import closing
from datetime import timedelta
import json
import socket

from creeperman.parser_factory import store, tasks, workbench
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA as PAGE_SCHEMA, watch_tick
from creeperman.source_queue import SourceQueue
from creeperman.source_watch import ServiceHeartbeat, tick
from test_parser_factory_store import evaluated
from test_parser_factory_workbench import URL


def request(spec, document):
    return {"schema": tasks.REQUEST_SCHEMA,
        "scope": {key: spec[key] for key in ("host", "page_type", "path_prefix")},
        "goal": {"purpose": "Extract this declared historical capture inventory",
                 "requested_fields": ["url", "title", "temporalCoverage"]},
        "documents": [document], "evidence": {"reason": "Explicit synthetic source-object extraction goal"}}


def forbidden(*args, **kwargs):
    raise AssertionError("Agent handoff and retained projection must not request network work")


def test_declared_scope_collects_after_projection_and_surfaces_in_both_heartbeats(tmp_path, monkeypatch):
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    spec, _, raw = evaluated(tmp_path / "labels")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        with frontier.db:
            first = frontier.import_document_bytes(raw, "html", URL, "synthetic-source")
        assert tasks.list_tasks(frontier) == []  # Absence of a custom rule is not a fault.
        task = tasks.request(frontier, request(spec, first))
        changed = raw + b'<a href="/catalog/new.cdx">Historical web capture index</a>'
        with frontier.db:
            second = frontier.import_document_bytes(changed, "html", URL + "/new", "synthetic-source")
            frontier.import_document_bytes(changed, "html", "https://other.example.org/catalog/new", "synthetic-source")
            frontier.import_document_bytes(changed, "html", URL + "/new", "synthetic-source")
        current = tasks.get_task(frontier, task["id"])
        assert {item["document"] for item in current["documents"]} == {first, second}
        existing = current["existing_extraction"]["documents"]
        assert next(item for item in existing if item["document"] == second)["record_counts"]["ordinary"] >= 1
        pages = PageFrontier(frontier)
        pages.init({"schema": PAGE_SCHEMA, "scopes": [], "discover_sources": False})
        page_report = watch_tick(pages, daily_budget=0, interval=0, max_depth=None,
            max_children=None, user_agent="synthetic-agent-handoff", fetch=forbidden)
        catalog_report = tick(frontier, {}, [], daily_budget=0, interval=0,
            refresh=timedelta(days=1), scan_limit=128, fetch=forbidden)
        for report in (page_report, catalog_report):
            assert report["parser_agent_tasks"]["explicit_requests"] == 1
            heartbeat = ServiceHeartbeat(None, "source_discovery")
            heartbeat.report(report)
            assert heartbeat.state["last_tick"]["parser_agent_tasks"] == report["parser_agent_tasks"]
            assert heartbeat.state["http_in_flight"] is False
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0


def test_task_adoption_reaches_existing_intake_and_claim_without_a_second_queue(tmp_path, monkeypatch):
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    spec, receipt, raw = evaluated(tmp_path / "labels")
    database = tmp_path / "sources.sqlite"
    with closing(Frontier(database)) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", URL, "synthetic-source")
        task = tasks.request(frontier, request(spec, document))
        adopted = tasks.adopt(frontier, task["id"], spec, receipt, limit=1)
        assert adopted["state"] == "adopted"
        assert adopted["projection"]["records"] == 1
        assert adopted["projection"]["witnessed_candidates"] >= 1
        assert adopted["projection"]["consumer_intake_or_claims"] == "not_measured"
        with closing(SourceQueue(tmp_path / "consumer", database)) as queue:
            intake = queue.intake()
            assert intake["enqueued"] == 1
            item, = queue.claim("synthetic-worker", 1, ["cdx"], "parser-agent-handoff")["items"]
            assert item["task"]["source_url"] == "https://archive.example.org/training.cdx"
            assert item["admission"]["allowed"] is True
            assert item["admission"]["action"] == "consume"
            assert item["admission"]["target_years"] == [1998]
            assert item["task"]["source_semantics"]["historical_year_verified"] is False
            assert tasks.adopt(frontier, task["id"], spec, receipt, limit=1) == adopted
            assert queue.intake()["enqueued"] == 0
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert not tasks.list_tasks(frontier)


def test_missing_document_metadata_remains_an_unavailable_diagnostic_packet(tmp_path, monkeypatch):
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    spec, receipt, raw = evaluated(tmp_path / "labels")
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        store.install(frontier, spec, receipt)
        with frontier.db:
            document = frontier.import_document_bytes(raw.replace(b'"title":', b'"renamed_title":'),
                "html", URL, "synthetic-source")
            frontier.db.execute("DELETE FROM documents WHERE id=?", (document,))
        task, = tasks.list_tasks(frontier)
        assert task["documents"][0]["availability"] == "unavailable"
        packet = workbench.prepare_task(frontier, task, tmp_path / "task.json")
        assert packet["material_status"]["authoring"] == "needs_samples"
        data = json.loads((tmp_path / "task.json").read_text())
        assert data["snapshots"][0]["reason"] == "retained_body_unavailable"
        assert data["source_documents"][0]["document"] == document
