"""Source-scope reporting from isolated retained receipts."""
from contextlib import closing
import json
import sqlite3

from creeperman.discovery_policy import DDL as LEDGER_DDL, fingerprint
from creeperman.source_cohorts import report
from creeperman.source_queue import DDL as QUEUE_DDL
from creeperman.source_inspection import DDL as INSPECTION_DDL
from creeperman.source_research_assets import DDL as RESEARCH_DDL


def test_source_cohorts_keep_awards_and_unknown_scope_separate(tmp_path):
    state = tmp_path / "hub"
    state.mkdir()
    source = tmp_path / "source.sqlite"
    task = {"origin_family": "fixture", "source_id": "fixture:edition", "media_member": "/PART1"}
    manifest = {"input": {"sha256": "original"}, "stats": {"observations": 5, "rejected": 0}}
    review = {
        "policy_sha256": "policy", "input": manifest["input"], "result": {"sha256": "sidecar"},
        "baseline_snapshot": {"authority": "fixture"},
        "stats": {"unique_host_years": 2, "source_reviewable_keys": 1, "pending_keys": 1, "baseline_keys": 0},
    }
    scope = "adjudicated:original:" + fingerprint({"policy_sha256": "policy", "result_sha256": "sidecar"})
    with closing(sqlite3.connect(state / "queue.sqlite3")) as db, db:
        db.executescript(QUEUE_DDL)
        db.executemany("""INSERT INTO source_jobs(id,task,priority,state,created,available,manifest)
                          VALUES(?,?,1,?,1,1,?)""",
                       [("settled", json.dumps(task), "parsed", json.dumps(manifest)),
                        ("waiting", json.dumps(task), "queued", None)])
        db.execute("""INSERT INTO source_review_versions(job,review_id,manifest,worker,created)
                      VALUES('settled','rv',?,'fixture',1)""", (json.dumps(review),))
    with closing(sqlite3.connect(source)) as db, db:
        db.executescript(LEDGER_DDL)
        db.executemany("INSERT INTO discovery_batches VALUES(?,?,0,'receipt',0,0,0,?,1,?,?,1)",
                       [("known", "source-result:settled", "0", 0, scope),
                        ("unseen", "source-result:unseen", "0.7000", 1, "other"),
                        ("non-source", "manual", "1.0000", 1, "manual")])

    out = report(source, state, jobs=("waiting", "settled"))
    waiting, settled = out["cohorts"]
    assert waiting["capacity_state"] == "bound"
    assert waiting["candidate_keys"] is None and waiting["net_eed"] is None
    assert settled["capacity_state"] == "reviewable"
    assert settled["requested_members"] == {"media_member": "/PART1"}
    assert settled["settlement"]["submitted_keys_already_in_global_a"] == 1
    assert settled["net_keys"] == 0 and settled["net_eed"] == "0"
    assert out["reconciliation"] == {
        "all_source_awards": {"net_keys": 1, "net_eed": "0.7000", "batches": 2},
        "outside_rows_or_unmatched": {"net_keys": 1, "net_eed": "0.7000", "batches": 1},
    }


def test_paused_and_historically_closed_scopes_retain_provenance(tmp_path):
    state = tmp_path / "hub"
    state.mkdir()
    source = tmp_path / "source.sqlite"
    url = "https://example.org/source.iso"
    task = {"source_url": url, "input": {"sha256": "known"}, "media_member": "/PART1"}
    inventory_gap = "Retained member inventory needed for unconsumed members."
    binding = {"scope": "whole-object-acquisition", "disposition": "resume_retained_inventory",
               "checksums": {"sha256": "known"}, "source_url": url,
               "completed_scope": {"members": ["/PART0"]}, "inventory_gap": inventory_gap}
    operation = {"scope": "dispatched members", "operator": "fixture:v1", "acquisition_bindings": [binding]}
    inspection = {"status": "exhausted", "inspection_complete": False}
    with closing(sqlite3.connect(state / "queue.sqlite3")) as db, db:
        db.executescript(QUEUE_DDL + INSPECTION_DDL)
        db.execute("""INSERT INTO source_jobs(id,task,priority,state,created,available,error)
                      VALUES('paused',?,1,'inspection_paused',1,1,'inspection_budget_exhausted')""", (json.dumps(task),))
        db.execute("""INSERT INTO source_inspections(job,state,policy_revision,prior_sha,budget_bytes,cursor,receipt,updated)
                      VALUES('paused','paused','fixture:v1','prior',100,?,?,1)""",
                   (json.dumps({"next": 12}), json.dumps(inspection)))
    with closing(sqlite3.connect(source)) as db, db:
        db.executescript(LEDGER_DDL + RESEARCH_DDL)
        db.execute("INSERT INTO source_research_operations VALUES('op','asset','retained_inventory','closed',?,?,0)",
                   (url, json.dumps(operation)))

    out = report(source, state, jobs=["paused"])
    row, = out["cohorts"]
    assert row["parse_coverage"]["budget_interrupted"]
    assert row["parse_coverage"]["inspection_complete"] is False
    assert row["remaining_scope"] == {
        "inspection_cursor": None, "paused_cursor": {"next": 12}, "retained_inventory_requirement": inventory_gap,
    }
    basis = row["historical_scope"]["basis"]
    assert basis["completed_scope"] == {"members": ["/PART0"]}
    assert basis["operation_id"] == "op" and basis["identity_match"] == "checksum"
    scope, = out["research_operation_sample"]
    assert scope["declared_status"] == "closed" and scope["capacity_state"] is None
    assert scope["source_bindings"] == [binding]
