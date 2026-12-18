"""Restore from actual Hub result bytes and SQLite delivery + ingest receipts."""
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from creeperman import source_result_retention as policy
from creeperman.source_worker import Journal
from creeperman.locking import collector_lock

@pytest.fixture
def pair(tmp_path):
    journal = Journal(tmp_path.resolve()/"worker", "http://localhost:8790", "producer")
    token = "a"*64
    directory = journal.directory(token)
    directory.mkdir()
    data = b"hello, archive!" * 50000
    ref = dict(sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))
    parser = directory / "result.jsonl"
    parser.write_bytes(data)
    manifest = dict(result=ref, source_url="https://example.org/source")
    job = dict(phase="finished", id="j", token=token, acknowledgement=dict(status="committed", id="j"),
               outbox=dict(route="complete", result_path=str(parser), body=dict(
                   worker=journal.worker, token=token, manifest=manifest, result_delivery="full",
                   parser_cache=dict(path=str(parser), worker=journal.worker, **ref))))
    journal.save(job)
    state = tmp_path.resolve()/"source-hub"
    (state/"results").mkdir(parents=True)
    retained = state/"results"/(ref["sha256"]+".jsonl")
    retained.write_bytes(data)
    row = dict(token=token, id="j", state="parsed", lease_status="committed",
               manifest=json.dumps(manifest), result_sha=ref["sha256"])
    def lease(t, w, require_active):
        assert not require_active and t == token and w == journal.worker
        return row
    db = sqlite3.connect(":memory:")
    db.executescript("create table source_deliveries(job,result_delivery);insert into source_deliveries values('j','full');")
    ledger = tmp_path.resolve()/"recall"/"recall.sqlite3"
    ledger.parent.mkdir()
    recall = sqlite3.connect(ledger)
    recall.execute("create table batches(digest primary key)")
    recall.execute("insert into batches values(?)", (ref["sha256"],))
    recall.commit()
    queue = SimpleNamespace(state=state, db=db, lease=lease, result_path=lambda sha: state/"results"/(sha+".jsonl"))
    def call(route, body):
        assert route == "result-cache"
        return policy.hub_read(queue, body)
    client = SimpleNamespace(call=call)
    def run():
        return policy.sweep(journal, client, threading.Event())
    yield SimpleNamespace(**locals())
    db.close()
    recall.close()

@pytest.mark.parametrize("status", ["committed","duplicate"])
def test_verified_release_and_multiframe_rereview(pair, status):
    p = pair
    p.job["acknowledgement"]["status"] = status
    p.journal.save(p.job)
    assert p.run()["bytes"] == len(p.data)
    assert not p.parser.exists() and p.retained.read_bytes() == p.data
    assert p.run()["bytes"] == 0
    policy.restore(p.journal, p.job, p.client, lambda: None)
    assert p.parser.read_bytes() == p.data
    assert json.loads((p.directory / "job.json").read_bytes()) == p.job
    assert p.run()["released"] == 1
    p.retained.write_bytes(b"x"*len(p.data))
    with pytest.raises(ValueError):
        policy.restore(p.journal, p.job, p.client, lambda: None)
    assert not p.parser.exists() and not list(p.directory.glob("*.tmp"))

@pytest.mark.parametrize("scenario", [
    "compact", "compact_hub", "local_bad", "hub_bad", "lost", "token", "pending",
    "nlink", "wrong_path", "stale", "no_ingest", "wrong_manifest", "in_review"])
def test_protected(pair, scenario):
    p = pair
    if scenario == "compact":
        p.job["outbox"]["body"]["result_delivery"] = "review_only"
    if scenario == "compact_hub":
        p.db.execute("update source_deliveries set result_delivery='review_only'")
    if scenario == "local_bad":
        p.parser.write_bytes(b"x"*len(p.data))
    if scenario == "hub_bad":
        p.retained.write_bytes(b"x"*len(p.data))
    if scenario == "lost":
        p.retained.unlink()
    if scenario == "token":
        p.row["token"]="newer"
    if scenario == "pending":
        path=p.directory/"reviews/rev/review-update.json"
        path.parent.mkdir(parents=True)
        path.write_text("{}")
    if scenario == "nlink":
        (p.directory/"alias").hardlink_to(p.parser)
    if scenario == "wrong_path":
        p.job["outbox"]["result_path"]=str(p.retained)
    if scenario == "stale":
        p.job["acknowledgement"]["status"]="stale"
    if scenario == "no_ingest":
        p.recall.execute("delete from batches")
        p.recall.commit()
    if scenario == "wrong_manifest":
        p.manifest["source_url"]+="x"
    p.journal.save(p.job)
    if scenario == "in_review":
        with collector_lock(p.journal.root/"rereview"):
            assert p.run()["released"] == 0
    else:
        assert p.run()["released"] == 0
    assert p.parser.is_file() and not (p.directory/policy.MARK).exists()
