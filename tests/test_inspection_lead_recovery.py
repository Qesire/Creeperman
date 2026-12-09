"""Paused inspections are discovery assets, independently verified at settlement."""
from contextlib import closing
import io
import json
import hashlib

from creeperman.core import canonical, YEARS
from creeperman.cdx import FIELDS
from creeperman.source_native_trial import inspect
from creeperman.source_capture_evidence import _suggest
from creeperman.source_settlement import Coordinator
from creeperman import source_probe_leads
from test_source_capture_evidence import Capture, lane, pending_result
from test_source_settlement import configured  # noqa: F401


def test_unknown_year_reference_expands_search_only():
    row = {"record_type": "observation", "record": {"kind": "text_url",
        "observed_year": None, "hostname": "new.com", "original_url": "http://new.com/page",
        "locator": "text:1"}}
    assert _suggest(row, (), {"com"}) == (YEARS, "new.com", "http://new.com/page")


def test_probe_keeps_compact_located_leads():
    profile = inspect(io.BytesIO(b"Historical references http://new.com/page www.other.org\n"),
        {"format": "text", "source_url": "https://archive.example.org/original.txt"})["content_probe"]
    leads = source_probe_leads.validate(profile)
    assert {row["hostname"] for row in leads} == {"new.com", "www.other.org"}
    assert all(row["year_mask"] == 63 and row["locator"] for row in leads)
    assert profile["qualified_new_eed"] is None


def test_paused_receipt_enqueues_and_settles_independent_capture(configured, tmp_path):
    config, _, _ = configured

    class Index(Capture):
        def fetch(self, endpoint, params):
            self.calls.append((endpoint, params))
            return {"state": "received", "requests": 1, "http_status": 200}, canonical(
                [FIELDS, ["19960101000000", "http://new.com/page", "200", "text/html", "A" * 32, "21"]])

    capture = Index()
    with closing(Coordinator(config)) as coordinator:
        db = coordinator.queue.db
        job = "paused-inspection-fixture"
        task = {"source_url": "https://archive.example.org/original.iso", "format": "iso9660",
                "source_id": "probe-fixture", "origin_family": "fixture",
                "acquisition": "retained", "acquisition_key": "fixture-original"}
        lead = source_probe_leads.make("http://new.com/page", locator="directory:1")
        receipt = {"acquisition_key": "fixture-original", "version": {"etag": '"fixture"', "size": 65536,
                    "validator_url": task["source_url"]}, "content_probe": {
                    "lead_schema": source_probe_leads.SCHEMA, "leads": [lead], "qualified_new_eed": None}}
        sha = hashlib.sha256(canonical(receipt)).hexdigest()
        with db:
            db.execute("""INSERT INTO source_jobs(id,task,state,priority,created,available)
                       VALUES(?,?,'inspection_paused',10,0,0)""", (job, canonical(task).decode()))
            db.execute("INSERT INTO source_inspection_receipts VALUES(?,?,?,?,?,?)",
                       (job, "fixture-token", sha, canonical(receipt).decode(),
                        canonical({"status": "committed", "action": "pause"}).decode(), 0))
        with closing(lane(tmp_path, config, capture)) as evidence:
            first = evidence.tick()
            assert first["inspection_screen"]["received_leads"] == 1
            assert first["inspection_screen"]["enqueued"] == 6
            assert not capture.calls
            second = evidence.tick()
            assert second["inspection_screen"] is None
            assert second["probe"]["requests"] == 1
            assert len(capture.calls) == 1
            review = coordinator.tick_capture_reviews(evidence.state)
            assert review["reviewed"] == 1 and not review["errors"]
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen WHERE hostname='new.com' AND year=1996").fetchone()[0] == 1
            assert db.execute("SELECT state FROM source_jobs WHERE id=?", (job,)).fetchone()[0] == "inspection_paused"
            assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0


def test_existing_parser_screen_reopens_for_unknown_years(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        job = pending_result(coordinator, ["new.com"], years=())
        manifest = json.loads(coordinator.queue.db.execute("SELECT manifest FROM source_jobs WHERE id=?", (job,)).fetchone()[0])
        with evidence.db:
            evidence.db.execute("INSERT INTO screens VALUES(?,?,'screened',0,'{}')",
                                (job, manifest["result"]["sha256"]))
        result = evidence.tick()
        assert result["screen"]["reference_year_hypotheses"] == 6
        assert result["screen"]["enqueued"] == 6
        assert evidence.tick()["screen"] is None


def test_bulk_bootstrap_activates_historical_catalog_and_preserves_scope(tmp_path):
    from creeperman.source_bulk_inventory import bootstrap_config, scope
    from creeperman.source_frontier import Frontier, SCHEMA
    cfg = {"schema": SCHEMA, "seeds": [{"provider": "ia", "family": "directory",
                                        "key": "web directory 1996 2001"}]}
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        expanded, receipt = bootstrap_config(frontier.db, cfg, ["ia"])
        assert receipt["source"] == "persisted_bootstrap" and receipt["scopes"]
        assert any(scope(s["key"])[2] == "texts" for s in expanded["seeds"] if scope(s["key"]))
        assert bootstrap_config(frontier.db, cfg, ["ia"])[0] == expanded
        assert bootstrap_config(frontier.db, {**cfg, "bulk_inventory": False}, ["ia"])[0]["seeds"] == cfg["seeds"]
        frontier.init(expanded)
        rows = frontier.db.execute("SELECT count(*) FROM tasks WHERE provider='ia' AND action='search' AND json_extract(spec,'$.key') LIKE 'ia-bulk-v1:%'").fetchone()
        assert rows[0] == len(receipt["scopes"])
