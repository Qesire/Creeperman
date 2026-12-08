"""Source-scope reporting from isolated retained receipts."""
from contextlib import closing
import json
import sqlite3

from creeperman.discovery_policy import DDL as LEDGER_DDL, fingerprint
from creeperman.source_cohorts import report
from creeperman.source_queue import DDL as QUEUE_DDL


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
