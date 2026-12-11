"""Broader discovery plans cannot inherit a narrow query's checkpoint."""
import json
import sqlite3

import pytest

from creeperman.cdx import Collector, FIELDS, LEGACY_QUERY_SCOPE, QUERY_SCOPE
from creeperman.core import bit, canonical, sha
from creeperman.execute import execute
from creeperman.jobs import job_id, verification_jobs
from creeperman.online import ArchiveCollector
from creeperman.online_plans import online_jobs, publish
from creeperman.store import Store


TARGET = {"hostname": "history.example.org", "target_mask": bit(1999),
          "original_url": "http://history.example.org/"}
META = {"state": "received", "http_status": 200, "requests": 1, "truncated": False}


def build_job(tmp_path, store, operation, provider):
    if operation == "online":
        return next(online_jobs(store, [TARGET], provider, "lookup", "scope-fixture", "same-round", 1, 1))
    census = tmp_path / "census"
    census.mkdir(exist_ok=True)
    opportunities = census / "opportunities.jsonl"
    opportunities.write_bytes(canonical({
        "hostname": TARGET["hostname"], "hinted_missing_mask": bit(1999),
        "missing_mask": bit(1999), "baseline_mask": 0,
        "sources": [{"sample_url": TARGET["original_url"]}]}))
    (census / "report.json").write_bytes(canonical({
        "schema": "census-v1", "authority": {"id": "scope-fixture"},
        "output_sha256": {"opportunities.jsonl": sha(opportunities)}}))
    return next(verification_jobs(store, census, limit=1, batch_size=1, round_id="same-round"))


def change_job(store, envelope, **changes):
    job = store.get_json(envelope["job_ref"])
    for key, value in changes.items():
        if value is None:
            job.pop(key, None)
        else:
            job[key] = value
    return {**envelope, "job_id": job_id(job), "job_ref": store.put_json(job)}


def fixture_response(provider):
    rows = [
        ["19990101000000", TARGET["original_url"], "200", "text/html", "-", "99"],
        ["19990201000000", TARGET["original_url"], "301", "text/html", "-", "99"],
        ["19990301000000", TARGET["original_url"], "200", "image/gif", "-", "99"],
    ]
    if provider == "arquivo":
        return b"".join(canonical(dict(zip(
            ("timestamp", "url", "status", "mime", "digest", "length"), row))) for row in rows)
    return canonical([FIELDS, *rows])


@pytest.mark.parametrize("operation,provider", [
    ("online", "ia"), ("online", "arquivo"), ("verify", "ia"),
])
def test_new_scope_has_its_own_identity_and_legacy_checkpoint_stays_immutable(
        tmp_path, monkeypatch, operation, provider):
    store = Store(str(tmp_path / "objects"))
    modern = build_job(tmp_path, store, operation, provider)
    modern_job = store.get_json(modern["job_ref"])
    assert modern_job["query_scope"] == QUERY_SCOPE
    legacy = change_job(store, modern, query_scope=None)
    assert modern["job_id"] != legacy["job_id"]
    assert store.get_json(legacy["job_ref"])["input"] == modern_job["input"]
    state = tmp_path / "collector.sqlite"
    collector = (ArchiveCollector(state, 3, "OfflineFixture", provider) if operation == "online"
                 else Collector(state, 3, "OfflineFixture"))
    calls = []

    def fetch(*args):
        calls.append(args[-1])
        return META, fixture_response(provider)

    monkeypatch.setattr(collector, "fetch" if operation == "online" else "request", fetch)
    old_manifest = store.get_json(execute(store, legacy, provider, collector))
    old_record = store.get_json(old_manifest["result"])
    assert old_manifest["query_scope"] == old_record["query_scope"] == LEGACY_QUERY_SCOPE
    assert len(old_record["potential_witnesses"]) == 1
    assert any("status" in value for value in calls[0]["filter"])
    assert any("mime" in value for value in calls[0]["filter"])

    # Model an actual old completion, which predates the query_scope field.
    old_record.pop("query_scope")
    if operation == "online":
        old_record.pop("query", None)
    preserved = json.dumps(old_record, sort_keys=True)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE checkpoint SET record=? WHERE job_id=?", (preserved, legacy["job_id"]))
    repeated = store.get_json(execute(store, legacy, provider, collector))
    assert repeated["query_scope"] == LEGACY_QUERY_SCOPE
    assert repeated["stats"]["reused_checkpoint_records"] == 1
    assert store.get_json(repeated["result"]) == old_record
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT record FROM checkpoint WHERE job_id=?",
                          (legacy["job_id"],)).fetchone()[0] == preserved
    assert len(calls) == 1

    fresh = store.get_json(execute(store, modern, provider, collector))
    fresh_record = store.get_json(fresh["result"])
    assert len(calls) == 2
    assert fresh["query_scope"] == fresh_record["query_scope"] == QUERY_SCOPE
    assert len(fresh_record["potential_witnesses"]) == 3
    assert not any("status" in value or "mime" in value for value in calls[1]["filter"])
    assert fresh_record["query_scope_complete"] is False
    assert fresh["qualified_new_eed"] is None


@pytest.mark.parametrize("operation,provider", [
    ("online", "ia"), ("online", "arquivo"), ("verify", "ia"),
])
def test_unknown_query_scope_is_rejected_before_checkpoint_or_network(
        tmp_path, operation, provider):
    store = Store(str(tmp_path / "objects"))
    envelope = change_job(store, build_job(tmp_path, store, operation, provider), query_scope="unknown-scope")

    class UnusedCollector:
        def __getattr__(self, name):
            raise AssertionError("unknown query scope must fail before touching the collector")

    with pytest.raises(ValueError, match="query scope"):
        execute(store, envelope, provider, UnusedCollector())


def test_non_lookup_online_jobs_keep_their_existing_identity(tmp_path):
    store = Store(str(tmp_path / "objects"))
    envelope = publish(store, "ia", "metadata", [{"item": "fixture", "files": ["capture.warc.gz"]}],
                       "scope-fixture", "same-round")
    job = store.get_json(envelope["job_ref"])
    assert "query_scope" not in job
    assert envelope["job_id"] == job_id(job)
