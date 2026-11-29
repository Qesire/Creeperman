"""Acquired archive metadata reaches review without requesting a replay."""
import json
import importlib.util
import hashlib
from io import BytesIO
from pathlib import Path
import tarfile

import pytest

from creeperman.catalog import export_observations, ingest, review_export
from creeperman.core import bit, canonical, jsonl, sha
from creeperman.execute import execute
from creeperman.jobs import discovery_job
from creeperman.online import ArchiveCollector
from creeperman.online_plans import publish
from creeperman.sources import records
from creeperman.store import Store


def test_cdxj_keeps_capture_metadata_across_observation_transport(tmp_path):
    payload = {
        "url": "http://www.example.org/a", "status": "200", "mime": "text/html",
        "digest": "ARCHIVE-DIGEST", "filename": "original.arc.gz", "offset": "413",
        "length": "200", "source-coll": "publisher-edition", "custom": {"record": 7},
    }
    original = tmp_path / "source.cdxj"
    original.write_text('org,example)/a 19990102030405 ' + json.dumps(payload) + '\n')
    first = list(records(original, "cdxj"))
    assert first[0][2] is None
    row = first[0][1]
    assert row["hostname"] == "www.example.org"
    assert row["capture_timestamp"] == "19990102030405"
    assert row["observed_year"] == 1999
    assert row["capture_status"] == "200" and row["capture_mimetype"] == "text/html"
    assert row["index_payload"] == payload
    assert row["locator"] == "line:1"
    assert row["date_semantics"] == "archive_capture_timestamp"
    observations = tmp_path / "observations.jsonl"
    observations.write_bytes(canonical(row))
    restored = list(records(observations, "observations"))
    assert restored[0][2] is None and restored[0][1] == row
    assert "validation_status" not in row and "evidence_type" not in row


def test_index_witness_export_does_not_require_a_replay(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "store"))
    db = tmp_path / "catalog.sqlite"
    collector = ArchiveCollector(tmp_path / "provider.sqlite", 2.5, "Synthetic/1", "ia")
    from creeperman.cdx import FIELDS
    response = json.dumps([FIELDS, ["19990102030405", "http://www.example.org/a",
                                   "200", "text/html", "DIGEST", "123"]]).encode()
    meta = {"state": "received", "requests": 1, "http_status": 200, "truncated": False}
    monkeypatch.setattr(collector, "fetch", lambda url, params: (meta, response))
    target = {"hostname": "www.example.org", "target_mask": bit(1999),
              "original_url": "http://www.example.org/a"}
    job = publish(store, "ia", "lookup", [target], "fixture-authority", "index-round")
    ingest(store, db, [execute(store, job, "ia", collector)])
    out = tmp_path / "review.jsonl"
    review_export(db, out, "fixture-authority", include="all", store=store)
    rows = [row for _, row in jsonl(out)]
    assert len(rows) == 1
    row = rows[0]
    assert row["review_evidence_type"] == "original_archive_record"
    assert row["validation_status"] == "pending_review"
    assert row["hostname"] == "www.example.org" and row["year"] == 1999
    assert row["timestamp"] == "19990102030405"
    assert row["capture_status"] == "200" and row["capture_mimetype"] == "text/html"
    assert row["query_scope_complete"] is False
    assert row["record_locator"]["original"] == target["original_url"]
    carrier = store.materialize(row["source_ref"], tmp_path / "carrier")
    assert carrier.read_bytes() == response
    assert sha(carrier) == row["source_sha256"]


def test_offline_materials_reach_review_with_bound_inputs(tmp_path):
    store = Store(str(tmp_path / "store"))
    db = tmp_path / "catalog.sqlite"
    graph = tmp_path / "graph.tsv"
    graph.write_text("1999|source.example.org|www.target.example.org\t2\n")
    directory = tmp_path / "directory.rdf"
    directory.write_text('<RDF xmlns:r="urn:r"><ExternalPage r:about="http://directory.example.org/"/></RDF>')
    pages = tmp_path / "pages.jsonl"
    pages.write_bytes(canonical({
        "source_original_url": "http://page.example.org/", "observed_year": 1999,
        "html": '<a href="http://reference.example.org/">Reference</a>',
        "date_semantics": "publisher_claim_needs_review", "locator": "member:page.html",
    }))
    inputs = [("graph", graph, "jisc"), ("directory", directory, "dmoz-rdf"),
              ("pages", pages, "pages-jsonl")]
    for source_id, path, fmt in inputs:
        job = discovery_job(store, path, source_id=source_id, origin_family="synthetic", fmt=fmt)
        ingest(store, db, [execute(store, job, "compute")])
    out = tmp_path / "review.jsonl"
    review_export(db, out, "fixture-authority", include="offline", store=store)
    rows = [row for _, row in jsonl(out)]
    assert len(rows) == 4
    assert {row["hostname"] for row in rows} == {
        "source.example.org", "www.target.example.org", "directory.example.org", "page.example.org",
    }
    for row in rows:
        assert row["validation_status"] == "pending_review"
        assert row["source_binding"] == "content_addressed_job_input"
        assert row["source_sha256"] == row["source_ref"]["sha256"]
        path = next(path for source_id, path, _ in inputs if source_id == row["source_id"])
        assert row["source_sha256"] == sha(path)
    graph_rows = [row for row in rows if row["review_evidence_type"] == "historical_graph"]
    assert {row["graph_role"] for row in graph_rows} == {"source", "target"}
    assert all(row["record_locator"] == "line:1" for row in graph_rows)
    undated = next(row for row in rows if row["kind"] == "directory_url_undated")
    assert undated["year"] is None
    assert "exact_hostname_and_supported_target_year" in undated["review_requirements"]


def test_derived_carrier_and_original_archive_locator_are_distinct(tmp_path):
    store = Store(str(tmp_path / "store"))
    db = tmp_path / "catalog.sqlite"
    graph = tmp_path / "graph.tsv"
    graph.write_text("1999|source.example.org|www.target.example.org\t2\n")
    original_job = discovery_job(store, graph, source_id="graph", origin_family="synthetic", fmt="jisc")
    ingest(store, db, [execute(store, original_job, "compute")])
    observations = tmp_path / "observations.jsonl"
    export_observations(store, db, observations)
    next_db = tmp_path / "reimport.sqlite"
    derived_job = discovery_job(store, observations, source_id="derived-graph",
                                origin_family="synthetic", fmt="observations")
    ingest(store, next_db, [execute(store, derived_job, "compute")])
    out = tmp_path / "review.jsonl"
    review_export(next_db, out, "fixture-authority", include="offline", store=store)
    rows = [row for _, row in jsonl(out)]
    assert [row["record_locator"] for row in rows] == ["line:1", "line:2"]
    assert [row["original_record_locator"] for row in rows] == ["line:1", "line:1"]
    assert all(row["source_sha256"] == sha(observations) for row in rows)
    assert all(row["catalog_manifest"] for row in rows)


def make_temporal_index(tmp_path):
    from creeperman.temporal_index import build_index
    source = tmp_path / "webkb.tar.gz"
    entries = [
        ("http:^^www.indexed-example.org^", b"Date: Tue, 26 Nov 1996 12:00:00 GMT\nContent-Type: text/html\n\nfixture"),
        ("http:^^undated-example.org^", b"Content-Type: text/html\n\nfixture"),
        ("no-original-URL", b"Content-Type: text/html\n\nfixture"),
    ]
    with tarfile.open(source, "w:gz") as archive:
        for name, body in entries:
            member = tarfile.TarInfo(name)
            member.size = len(body)
            archive.addfile(member, BytesIO(body))
    index = tmp_path / "index"
    build_index(source, index, "webkb-tar")
    return source, index


def test_completed_temporal_index_exports_without_rereading_original(tmp_path):
    from creeperman.temporal_index import export_observations as export_index
    source, index = make_temporal_index(tmp_path)
    original_sha = sha(source)
    source.unlink()  # The completed index is the available reusable asset.
    out = tmp_path / "export"
    report = export_index(index, out)
    assert report["original_source_reread"] is False
    assert report["statistics"]["index_records"] == 3
    assert report["records"]["count"] == 2 and report["rejected"]["count"] == 1
    observations = [row for _, row in jsonl(out / "observations.jsonl")]
    assert [row["observed_year"] for row in observations] == [1996, None]
    assert observations[1]["temporal"]["clue_year"] == 1997
    assert observations[1]["date_semantics"] == "unresolved_observation_time"
    assert all(row["temporal_index_provenance"]["original_source"]["sha256"] == original_sha for row in observations)
    assert all(row["temporal_index_provenance"]["original_source_ref"] == "manifest.json#/source" for row in observations)
    assert sha(out / "index-manifest.json") == report["input_manifest_sha256"]
    transported = list(records(out / "observations.jsonl", "observations"))
    assert all(error is None for _, _, error in transported)
    assert [row for _, row, _ in transported] == observations
    assert all("validation_status" not in row for row in observations)


def test_temporal_export_rejects_changed_records_atomically(tmp_path):
    from creeperman.temporal_index import export_observations as export_index
    _, index = make_temporal_index(tmp_path)
    data = index / "records.jsonl"
    data.write_bytes(data.read_bytes() + b"\n")
    out = tmp_path / "export"
    with pytest.raises(ValueError, match="fingerprint/count mismatch"):
        export_index(index, out)
    assert not out.exists()
    assert not list(tmp_path.glob(".index-observations-*"))


def test_temporal_export_shards_bound_bytes_without_losing_locators(tmp_path):
    from creeperman.temporal_index import export_observations as export_index
    from creeperman.store import MAX_OBJECT
    _, index = make_temporal_index(tmp_path)
    whole = tmp_path / "whole"
    export_index(index, whole)
    lines = (whole / "observations.jsonl").read_bytes().splitlines(keepends=True)
    limit = max(map(len, lines))
    sharded = tmp_path / "sharded"
    report = export_index(index, sharded, max_shard_bytes=limit)
    parts = report["records"]["shards"]
    assert [part["path"] for part in parts] == ["observations.jsonl", "observations-000002.jsonl"]
    combined = b""
    locators = []
    for part in parts:
        data = (sharded / part["path"]).read_bytes()
        assert part["bytes"] == len(data) <= limit <= MAX_OBJECT
        assert part["sha256"] == hashlib.sha256(data).hexdigest()
        assert part["count"] == 1
        combined += data
        locators.extend(row["locator"] for _, row in jsonl(sharded / part["path"]))
    assert combined == b"".join(lines)
    assert report["records"]["count"] == 2
    assert report["records"]["concatenated_sha256"] == hashlib.sha256(combined).hexdigest()
    assert locators == [json.loads(line)["locator"] for line in lines]
    with pytest.raises(ValueError, match="exceeds max_shard_bytes"):
        export_index(index, tmp_path / "too-small", max_shard_bytes=10)
    assert not (tmp_path / "too-small").exists()
    with pytest.raises(ValueError, match="Store.MAX_OBJECT"):
        export_index(index, tmp_path / "too-large", max_shard_bytes=MAX_OBJECT+1)


def test_index_to_discovery_review_and_explicit_settlement(tmp_path):
    from creeperman.core import audit_binding
    from creeperman.settle import settle
    from creeperman.temporal_index import export_observations as export_index
    spec = importlib.util.spec_from_file_location("sample", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    baseline, audit, model, _ = sample.make(tmp_path / "sample")
    authority = audit_binding(audit, model)[0]["id"]
    _, index = make_temporal_index(tmp_path)
    export_dir = tmp_path / "export"
    export_index(index, export_dir)
    store = Store(str(tmp_path / "store"))
    db = tmp_path / "catalog.sqlite"
    job = discovery_job(store, export_dir / "observations.jsonl", source_id="indexed-fixture",
                        origin_family="synthetic", fmt="observations")
    ingest(store, db, [execute(store, job, "compute")])
    review = tmp_path / "review.jsonl"
    review_export(db, review, authority, include="all", store=store)
    rows = [row for _, row in jsonl(review)]
    assert len(rows) == 2 and all(row["validation_status"] == "pending_review" for row in rows)
    decided = next(row for row in rows if row["year"] == 1996)
    assert decided["record_locator"] == "line:1"
    assert decided["original_record_locator"]["kind"] == "tar_member"
    # This is an explicit synthetic adjudication, not automatic promotion by
    # the export or time interpreter. The undated record stays pending.
    decisions = tmp_path / "decisions.jsonl"
    decisions.write_bytes(canonical({
        **decided, "evidence_type": decided["review_evidence_type"], "reviewer": "synthetic-reviewer",
        "reason": "fixed synthetic original and Date contract", "evidence_id": "synthetic-index:1",
        "rule_version": "fixture-rule", "validation_status": "verified_web_year",
    }))
    prior = tmp_path / "prior.jsonl"
    prior.write_bytes(b"")
    report = settle(baseline, audit, model, decisions, tmp_path / "settled", reviewed=prior,
                    rule_version="fixture-rule", store=store)
    assert report["new_by_year"]["1996"] == 1
    assert sum(report["new_by_year"].values()) == 1
