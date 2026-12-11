"""Catalog imports cannot relabel the query contract of an immutable job."""
import sqlite3

import pytest

from creeperman.catalog import ingest
from creeperman.cdx import Collector, LEGACY_QUERY_SCOPE, QUERY_SCOPE
from creeperman.core import canonical
from creeperman.execute import execute
from creeperman.online import ArchiveCollector
from creeperman.online_plans import publish
from creeperman.store import Store
from test_query_scope_jobs import META, build_job, change_job, fixture_response


def executed_lookup(tmp_path, monkeypatch, operation, provider, *, legacy=False):
    store = Store(str(tmp_path / "objects"))
    envelope = build_job(tmp_path, store, operation, provider)
    if legacy:
        envelope = change_job(store, envelope, query_scope=None)
    state = tmp_path / "collector.sqlite"
    collector = (ArchiveCollector(state, 3, "OfflineFixture", provider) if operation == "online"
                 else Collector(state, 3, "OfflineFixture"))
    monkeypatch.setattr(collector, "fetch" if operation == "online" else "request",
                        lambda *args: (META, fixture_response(provider)))
    manifest_ref = execute(store, envelope, provider, collector)
    return store, manifest_ref


def edited_scope(store, manifest_ref, level, value):
    manifest = store.get_json(manifest_ref)
    edited = manifest if level == "manifest" else store.get_json(manifest["result"])
    if value == "absent":
        edited.pop("query_scope", None)
    else:
        edited["query_scope"] = value
    if level == "record":
        manifest["result"] = store.put_json(edited)
    return store.put_json(manifest)


@pytest.mark.parametrize("operation,provider", [("online", "ia"), ("online", "arquivo"), ("verify", "ia")])
def test_actual_new_execution_imports_with_the_same_scope(tmp_path, monkeypatch, operation, provider):
    store, ref = executed_lookup(tmp_path, monkeypatch, operation, provider)
    manifest = store.get_json(ref)
    assert manifest["query_scope"] == store.get_json(manifest["result"])["query_scope"] == QUERY_SCOPE
    result = ingest(store, tmp_path / "catalog.sqlite", [ref, ref])
    assert result["potential_witness_records"] == 3
    assert result["qualified_new_eed"] is None


@pytest.mark.parametrize("operation,provider", [("online", "ia"), ("online", "arquivo"), ("verify", "ia")])
@pytest.mark.parametrize("level", ["manifest", "record"])
@pytest.mark.parametrize("value", ["absent", "unknown-query-contract", LEGACY_QUERY_SCOPE, None])
def test_new_lookup_rejects_missing_unknown_or_conflicting_declared_scope(
        tmp_path, monkeypatch, operation, provider, level, value):
    store, ref = executed_lookup(tmp_path, monkeypatch, operation, provider)
    changed = edited_scope(store, ref, level, value)
    catalog = tmp_path / "catalog.sqlite"
    with pytest.raises(ValueError, match=level + " query scope"):
        ingest(store, catalog, [changed])
    with sqlite3.connect(catalog) as db:
        assert db.execute("SELECT count(*) FROM manifests").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM results").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM witnesses").fetchone()[0] == 0


@pytest.mark.parametrize("operation,provider", [("online", "ia"), ("online", "arquivo"), ("verify", "ia")])
@pytest.mark.parametrize("manifest_scope,record_scope", [(False, False), (True, False), (False, True), (True, True)])
def test_legacy_missing_scope_is_accepted_without_rewriting_old_receipts(
        tmp_path, monkeypatch, operation, provider, manifest_scope, record_scope):
    store, ref = executed_lookup(tmp_path, monkeypatch, operation, provider, legacy=True)
    if not manifest_scope:
        ref = edited_scope(store, ref, "manifest", "absent")
    if not record_scope:
        ref = edited_scope(store, ref, "record", "absent")
    manifest = store.get_json(ref)
    record = store.get_json(manifest["result"])
    before = canonical(manifest), canonical(record)
    result = ingest(store, tmp_path / "catalog.sqlite", [ref])
    assert result["potential_witness_records"] == 1
    assert (canonical(store.get_json(ref)), canonical(store.get_json(manifest["result"]))) == before
    assert ("query_scope" in manifest) is manifest_scope
    assert ("query_scope" in record) is record_scope


@pytest.mark.parametrize("level", ["manifest", "record"])
@pytest.mark.parametrize("value", [QUERY_SCOPE, "unknown-query-contract", None])
def test_explicit_legacy_scope_must_still_match_its_job(tmp_path, monkeypatch, level, value):
    store, ref = executed_lookup(tmp_path, monkeypatch, "online", "ia", legacy=True)
    with pytest.raises(ValueError, match=level + " query scope"):
        ingest(store, tmp_path / "catalog.sqlite", [edited_scope(store, ref, level, value)])


@pytest.mark.parametrize("level", ["manifest", "record"])
@pytest.mark.parametrize("value", [QUERY_SCOPE, LEGACY_QUERY_SCOPE, "unknown-query-contract", None])
def test_non_lookup_result_cannot_claim_a_query_scope(tmp_path, monkeypatch, level, value):
    store = Store(str(tmp_path / "objects"))
    envelope = publish(store, "ia", "metadata", [{"item": "fixture", "files": ["capture.warc.gz"]}],
                       "scope-fixture", "same-round")
    collector = ArchiveCollector(tmp_path / "collector.sqlite", 3, "OfflineFixture", "ia")
    monkeypatch.setattr(collector, "fetch", lambda *args: (META, canonical({
        "metadata": {"identifier": "fixture"}, "files": [{"name": "capture.warc.gz", "size": "123"}]})))
    original = execute(store, envelope, "ia", collector)
    assert "query_scope" not in store.get_json(original)
    with pytest.raises(ValueError, match=level + " query scope"):
        ingest(store, tmp_path / "catalog.sqlite", [edited_scope(store, original, level, value)])
