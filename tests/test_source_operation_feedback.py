"""A completed capture review changes the next inventory operation."""
from contextlib import closing
from decimal import Decimal
import json
import sqlite3

from creeperman.cdx import FIELDS
from creeperman.core import canonical, sha
from creeperman.source_capture_evidence import export
from creeperman.source_execution import parse_to_file
from creeperman.source_frontier import Frontier
from creeperman.source_review import review_to_file
from creeperman.source_settlement import Coordinator
from creeperman.source_supply_planner import refill
from creeperman.source_watch import tick

from relevance_fixtures import target_task
from test_source_capture_evidence import lane
from test_source_settlement import configured  # noqa: F401
from test_source_supply_planner import config as catalog_config, initialized


def test_settled_capture_feedback_changes_first_refill(configured, tmp_path):
    config, _, _ = configured
    family = "historical-directory"

    def catalog_history(frontier):
        initialized(frontier)
        seeds = catalog_config()
        seeds["seeds"].append({"provider": "datacite", "family": family, "key": "historical web archives 1997"})
        frontier.init(seeds)
        def fetch(url):
            assert url.startswith("https://api.datacite.org/dois?")
            return 200, {}, canonical({"data": [], "links": {"next": None}})
        frontier.run(providers=["datacite"], limit=1, interval=0, fetch=fetch, summarize=False)
        plan = refill(frontier, ["datacite"])
        frontier.run(providers=["datacite"], limit=1, interval=0, fetch=fetch, summarize=False)
        return plan

    def choose_from_watch(frontier):
        return tick(frontier, {}, ["ia"], daily_budget=None, interval=0, refresh=86400,
                    scan_limit=128, fetch=lambda url: (200, {}, canonical(
                        {"response": {"numFound": 0, "docs": []}})), detail_providers=[])["supply_planning"]

    with closing(Frontier(tmp_path / "control.sqlite")) as control:
        catalog_history(control)
        first = choose_from_watch(control)
        assert first["provider"] == "ia" and first["operator"] == "discover_collection"
        assert (first["recipe"]["year"], first["recipe"]["carrier"]) == (1996, "software")

    class Index:
        calls = 0

        def fetch(self, endpoint, params):
            self.calls += 1
            assert endpoint == "https://web.archive.org/cdx/search/cdx"
            assert params["url"] == "http://new.com/page"
            assert params["from"] == "19970101000000"
            return {"state": "received", "requests": 1, "http_status": 200}, canonical(
                [FIELDS, ["19970101000000", params["url"], "200", "text/html", "A" * 32, "21"]])

    index = Index()
    with closing(Coordinator(config)) as coordinator:
        frontier = coordinator.f
        past = catalog_history(frontier)
        past_plan_id, discovery_receipt = frontier.db.execute(
            "SELECT plan_id,body FROM source_supply_results").fetchone()
        original = tmp_path / "original.html"
        original.write_text('<a href="http://new.com/page">An undated reference</a>', encoding="utf-8")
        queue = coordinator.queue
        queue.enqueue(target_task({"source_id": "fixture-editorial", "origin_family": family,
            "source_url": "https://archive.example.org/issue-1997.html", "format": "html"},
            coverage="1997"))
        item, = queue.claim("fixture", 1, ["html"], "operation-feedback")["items"]
        bound = {**item["task"], "input": {"sha256": sha(original), "bytes": original.stat().st_size}}
        parsed, reviewed = tmp_path / "parsed.jsonl", tmp_path / "review.jsonl"
        manifest = parse_to_file(bound, original, parsed)
        review = review_to_file(bound, manifest, parsed, original, reviewed,
            worker="fixture", config=config, cache=tmp_path / "review-cache")
        for ref, path in ((manifest["result"], parsed), (review["result"], reviewed)):
            queue.upload_path(item["token"], ref["sha256"], "fixture").write_bytes(path.read_bytes())
        assert queue.complete("fixture", item["token"], manifest,
            {**bound["input"], "worker": "fixture", "path": str(original)}, review=review)["status"] == "committed"
        assert coordinator.tick()["receipts"][0]["state"] == "review_pending"

        # Bind the fixture's consumed source to the matching search ancestry.
        ancestor = "catalog:" + past["task_id"]
        with frontier.db:
            frontier.policy.link(ancestor, "source-result:" + item["id"])

        with closing(lane(tmp_path, config, index)) as capture:
            assert capture.tick()["screen"]["enqueued"] == 1
            assert capture.tick()["targets"] == {"index_ready_for_review": 1}
            exported = tmp_path / "capture.jsonl"
            export(capture.state, exported)
            candidate = json.loads(exported.read_bytes())
            assert candidate["validation_status"] == "pending_review"
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 0
            decision = {key: candidate[key] for key in ("authority", "candidate_sha256", "hostname", "year")}
            decision.update(validation_status="verified_web_year", rule_version=coordinator.rule_version,
                            reviewer="fixture reviewer", reason="checked retained index record")
            settlement = coordinator.consume_capture_review(capture.state, decision)
            repeated = coordinator.consume_capture_review(capture.state, decision)

        assert index.calls == 1
        assert settlement["new_count"] == 1 and Decimal(settlement["net_eed"]) > 0
        assert repeated["idempotent"] and repeated["batch_id"] == settlement["batch_id"]
        credit = frontier.db.execute("SELECT credit FROM discovery_training WHERE node_id=? AND batch_id=?",
                                     (ancestor, settlement["batch_id"])).fetchone()[0]
        assert 0 < credit < 1

        selected = choose_from_watch(frontier)
        assert selected["provider"] == "ia" and selected["operator"] == "discover_collection"
        assert past["provider"] == "datacite" and selected["query"] != first["query"]
        assert (selected["recipe"]["year"], selected["recipe"]["carrier"]) == (1997, "software")
        saved = frontier.db.execute("""SELECT family,year,body FROM source_supply_choices
            WHERE json_extract(body,'$.chosen')=?""", (selected["operation_id"],)).fetchone()
        assert (saved["family"], saved["year"]) == (family, 1997)
        receipt = json.loads(saved["body"])
        assert receipt["chosen"] == selected["operation_id"] != first["operation_id"]
        compared = {item["operation_id"]: item["settled_signal"] for item in receipt["compared"]}
        assert first["operation_id"] in compared and compared[first["operation_id"]] is None
        assert compared[selected["operation_id"]] == {
            "settled_batches": 1, "credited_eed": float(settlement["net_eed"]) * credit,
        }
        scores = {item["operation_id"]: item["value_score"] for item in receipt["compared"]}
        assert scores[selected["operation_id"]] > scores[first["operation_id"]]
        ledger = tmp_path / "exported"
        frontier.export(ledger)
        after = next(r for r in map(json.loads, (ledger / "source_supply_results.jsonl").read_bytes().splitlines())
                     if r["plan_id"] == past_plan_id)
        feedback = json.loads((ledger / "source_supply_settlements.jsonl").read_bytes())
        assert after["body"] == json.loads(discovery_receipt)
        assert feedback["operation_id"] == past["operation_id"] and feedback["plan_id"] == after["plan_id"]
        assert feedback["batch_id"] == settlement["batch_id"] and feedback["scope_complete"] == 1


def test_watch_reports_durable_native_inventory(tmp_path):
    queue_db = tmp_path / "queue.sqlite3"
    capture_db = tmp_path / "capture-evidence.sqlite"
    with closing(sqlite3.connect(queue_db)) as db, db:
        db.executescript("""
            CREATE TABLE source_queue_totals(state TEXT,tasks INTEGER);
            CREATE TABLE source_review_totals(state TEXT,tasks INTEGER);
            INSERT INTO source_queue_totals VALUES('queued',3),('leased',2);
            INSERT INTO source_review_totals VALUES('pending',2);
        """)
    with closing(sqlite3.connect(capture_db)) as db, db:
        db.executescript("""
            CREATE TABLE targets(state TEXT);
            INSERT INTO targets VALUES('queued'),('index_ready_for_review'),('settled');
        """)
    with closing(Frontier(tmp_path / "inventory.sqlite")) as frontier:
        observed = tick(frontier, {}, ["ia"], daily_budget=0, interval=0, refresh=86400,
                        scan_limit=128, fetch=lambda url: None, detail_providers=[],
                        source_queue_db=queue_db, capture_evidence_db=capture_db)
    inventory = observed["source_operation_inventory"]
    assert inventory["remaining_catalog_requests"] == 0
    assert set(inventory["actions"]) == {"discover_collection", "enumerate_editions", "refresh_inventory",
        "bind_original", "consume_remaining_scope", "recover_and_corroborate"}
    assert inventory["actions"]["consume_remaining_scope"]["queued_jobs"] == 3
    assert inventory["actions"]["recover_and_corroborate"]["pending_source_reviews"] == 2
    assert inventory["actions"]["recover_and_corroborate"]["open_capture_targets"] == 2
