"""Recover legacy replay links from retained bytes without changing old work."""
import base64
import hashlib
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from creeperman.catalog import export_observations, ingest
from creeperman.core import canonical, jsonl
from creeperman.execute import execute
from creeperman.online import ArchiveCollector
from creeperman.online_plans import publish
from creeperman.store import Store


BODY = (b'<title>404 Not Found</title><base href="assets/"><body>'
        b'<a href="doc.html">Local document</a>'
        b'<a href="http://found.example.net/guide">External reference</a></body>')


def legacy_replay(tmp_path, monkeypatch, *, change=None, references=False, digest=None):
    store = Store(str(tmp_path / "objects"))
    state = tmp_path / "provider.sqlite"
    collector = ArchiveCollector(state, 3, "Local-test", "ia")
    target = {"hostname": "origin.example.org", "original": "http://origin.example.org/old/index.html",
              "timestamp": "19990101000000", "digest": digest or
              base64.b32encode(hashlib.sha1(BODY).digest()).decode()}
    calls = []

    def fetch(url, params):
        calls.append(url)
        return {"state": "received", "requests": 1, "http_status": 200, "truncated": False,
                "headers": {"memento-datetime": "Fri, 01 Jan 1999 00:00:00 GMT",
                            "link": f'<{target["original"]}>; rel="original"',
                            "content-type": "text/html"}}, BODY

    monkeypatch.setattr(collector, "fetch", fetch)
    finish = collector.finish_target

    def preserve_old_checkpoint(job_id, ordinal, record):
        if not references:
            record.pop("references_ref", None)
            record.pop("reference_count", None)
        if change:
            change(record, store)
        finish(job_id, ordinal, record)

    monkeypatch.setattr(collector, "finish_target", preserve_old_checkpoint)
    job = publish(store, "ia", "replay", [target], "test-authority", "old-content-filter")
    manifest_ref = execute(store, job, "ia", collector)
    manifest = store.get_json(manifest_ref)
    record = store.get_json(manifest["result"])
    catalog = tmp_path / "catalog.sqlite"
    ingest(store, catalog, [manifest_ref])

    def unexpected_fetch(*args):
        raise AssertionError("retained replay tried to refetch the archive")

    monkeypatch.setattr(collector, "fetch", unexpected_fetch)
    return store, catalog, state, collector, job, manifest_ref, manifest, record, calls


def dump(path):
    with sqlite3.connect(path) as db:
        return list(db.iterdump())


def test_old_checkpoint_recovers_references_locally_and_preserves_original_receipts(tmp_path, monkeypatch):
    store, catalog, state, collector, job, manifest_ref, manifest, record, calls = legacy_replay(
        tmp_path, monkeypatch)
    assert "references_ref" not in record and record["quality_flags"] == ["soft_http_error"]
    catalog_before, checkpoint_before = dump(catalog), dump(state)
    result_before = store.get_json(manifest["result"])

    out = tmp_path / "references.jsonl"
    export_observations(store, catalog, out)
    clues = [row for _, row in jsonl(out)]
    assert {row["original_url"] for row in clues} == {
        "http://origin.example.org/old/assets/doc.html", "http://found.example.net/guide"}
    for row in clues:
        assert row["year_evidence_for_target"] is False
        assert row["source_original_url"] == record["actual_original"]
        assert row["source_observed_year"] == 1999
        assert row["source_date_semantics"] == "returned_capture_context"
        assert row["source_response_ref"] == record["response_ref"]
        assert row["reference_projection"] == "retained-replay-references-v1"
        assert row["catalog_manifest"] == manifest_ref["sha256"]
        assert row["catalog_ordinal"] == 1

    repeated = tmp_path / "references-again.jsonl"
    export_observations(store, catalog, repeated)
    assert repeated.read_bytes() == out.read_bytes()
    assert dump(catalog) == catalog_before and dump(state) == checkpoint_before
    assert store.get_json(manifest["result"]) == result_before
    assert len(calls) == 1 and manifest["qualified_new_eed"] is None
    resumed = store.get_json(execute(store, job, "ia", collector))
    assert resumed["result"] == manifest["result"]
    assert resumed["stats"]["reused_checkpoint_records"] == 1


@pytest.mark.parametrize("field,value", [
    ("hostname", "different.example.org"),
    ("year", 2000),
    ("actual_original", "http://origin.example.org/other.html"),
    ("actual_timestamp", "20000101000000"),
    ("body_sha256", "0" * 64),
    ("http_status", 503),
    ("truncated", True),
])
def test_retained_replay_does_not_project_conflicting_identity_date_or_bytes(
        tmp_path, monkeypatch, field, value):
    store, catalog, *_ = legacy_replay(tmp_path, monkeypatch,
        change=lambda record, _: record.update({field: value}))
    with pytest.raises(ValueError, match="identity/date/bytes verification failed"):
        export_observations(store, catalog, tmp_path / "rejected.jsonl")


def test_retained_replay_rechecks_archive_digest(tmp_path, monkeypatch):
    store, catalog, *_ = legacy_replay(tmp_path, monkeypatch, digest="A" * 32)
    with pytest.raises(ValueError, match="identity/date/bytes verification failed"):
        export_observations(store, catalog, tmp_path / "wrong-digest.jsonl")


def test_missing_original_is_explicit_instead_of_fabricating_references(tmp_path, monkeypatch):
    store, catalog, _, _, _, _, _, record, _ = legacy_replay(tmp_path, monkeypatch)
    (store.path / store.key(record["response_ref"])).unlink()
    with pytest.raises(ValueError, match="response object unavailable"):
        export_observations(store, catalog, tmp_path / "missing.jsonl")


@pytest.mark.parametrize("references", [False, True])
def test_cached_payload_context_never_becomes_direct_target_year_evidence(
        tmp_path, monkeypatch, references):
    def old_cache(record, store):
        record["state"] = "cached_payload_discovery"
        if references:
            # Some legacy sidecars predate the explicit reference-only marker.
            with TemporaryDirectory() as tmp:
                path = store.materialize(record["references_ref"], Path(tmp) / "refs.jsonl")
                clues = [{**row, "year_evidence_for_target": True} for _, row in jsonl(path)]
            record["references_ref"] = store.put_bytes(b"".join(canonical(row) for row in clues))

    store, catalog, *_ = legacy_replay(tmp_path, monkeypatch, change=old_cache, references=references)
    out = tmp_path / "cached.jsonl"
    export_observations(store, catalog, out)
    clues = [row for _, row in jsonl(out)]
    assert len(clues) == (2 if references else 0)
    assert all(row["year_evidence_for_target"] is False and
               row["source_date_semantics"] == "requested_capture_context_with_reused_payload" for row in clues)
    assert all("reference_projection" not in row for row in clues)


def test_existing_reference_sidecar_does_not_duplicate_or_require_response_again(tmp_path, monkeypatch):
    store, catalog, _, _, _, _, _, record, _ = legacy_replay(tmp_path, monkeypatch, references=True)
    (store.path / store.key(record["response_ref"])).unlink()
    out = tmp_path / "existing.jsonl"
    export_observations(store, catalog, out)
    clues = [row for _, row in jsonl(out)]
    assert len(clues) == 2
    assert all(row["year_evidence_for_target"] is False and "reference_projection" not in row for row in clues)
