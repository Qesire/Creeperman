"""Synthetic publisher descriptors; no production sources or requests."""
import hashlib
import json

import pytest

from creeperman.core import canonical
from creeperman.source_identity import (
    acquisition_identity, record_identity, record_identity_details, task_record,
)
from creeperman.source_precheck import write_precheck
from creeperman.source_frontier import Frontier
from creeperman.source_intake import pending_sources


def file_url(record="901", name="fixture-auk.tar.gz"):
    return f"https://zenodo.org/api/records/{record}/files/{name}/content"


@pytest.mark.parametrize("path", [
    "/api/records/901/files/fixture-auk.tar.gz/content",
    "/records/901/files/fixture-auk.tar.gz",
    "/record/901/files/fixture-auk.tar.gz?download=1",
])
def test_record_identity_keeps_files_separate_from_record(path):
    identity = record_identity({"record_id": 901}, "https://zenodo.org" + path)
    assert identity == {"key": "zenodo:record:901", "record_id": "901", "provider": "zenodo", "flavor": "auk"}
    parquet = record_identity({"record_id": "901", "file_name": "fixture-parquet.tar.gz"}, file_url(name="fixture-parquet.tar.gz"))
    assert parquet["key"] == identity["key"] and parquet["flavor"] == "parquet"
    assert record_identity({}, file_url("902"))["key"] != identity["key"]


@pytest.mark.parametrize("fields", [
    {"record_id": "902"}, {"doi": "10.5281/zenodo.902"},
    {"record_id": True}, {"record_id": "invalid"},
])
def test_inconsistent_descriptor_stays_ungrouped(fields):
    report = record_identity_details(fields, file_url())
    assert report["status"] == "conflicting" and report["identity"] is None
    assert "zenodo:record:901" in report["record_keys"]


def test_legacy_bucket_needs_retained_record_not_collection_filename():
    url = "https://zenodo.org/api/files/bucket/ivy-42-parquet.tar.gz"
    assert record_identity({}, url) is None
    assert record_identity({"record_id": "901"}, url)["key"] == "zenodo:record:901"
    assert record_identity({"doi": "https://doi.org/10.5281/zenodo.901"}, url)["record_id"] == "901"
    assert record_identity({"conceptdoi": "10.5281/zenodo.901"}, url) is None


@pytest.mark.parametrize("url", [
    "https://example.org/api/records/901/files/fixture-auk.tar.gz/content",
    "https://zenodo.org.example.org/records/901/files/fixture-auk.tar.gz",
    "https://zenodo.org:444/records/901/files/fixture-auk.tar.gz",
    "https://user@zenodo.org/records/901/files/fixture-auk.tar.gz",
    "https://zenodo.org/records/901", "https://zenodo.org/records/not-an-id/files/file",
    "https://zenodo.org/api/records/901/files/fixture-auk.tar.gz/unknown",
])
def test_other_locations_cannot_claim_a_zenodo_file_group(url):
    assert record_identity({"record_id": "901"}, url) is None


def test_concept_doi_does_not_collapse_versions_and_conflict_survives_task_handoff():
    first = record_identity({"record_id": "901", "conceptdoi": "10.5281/zenodo.900"}, file_url())
    second = record_identity({"record_id": "902", "conceptdoi": "10.5281/zenodo.900"}, file_url("902"))
    assert first["key"] != second["key"]
    assert task_record({"source_url": file_url()}) == first
    assert task_record({"source_url": file_url(), "source_record": None}) is None
    assert task_record({"source_url": file_url(), "doi": "10.5281/zenodo.902"}) is None
    assert task_record({"source_url": file_url(), "source_record": second}) is None
    assert task_record({"source_url": file_url(), "source_record": first, "record_id": "902"}) is None
    assert task_record({"source_url": file_url(), "source_record": first, "record_id": "901"}) == first


def test_license_hints_are_not_new_file_versions_with_a_checksum():
    checksum = {"md5": "a" * 32}
    key = acquisition_identity(file_url(), 42, checksum, {})
    assert acquisition_identity(file_url(), 42, checksum, {"license_hint": {"id": "cc-by"}, "access_hint": "open"}) == key
    for changes in ({"version": "v2"}, {"metadata_mtime": "later"}):
        assert acquisition_identity(file_url(), 42, checksum, changes) != key
    assert acquisition_identity(file_url(), 43, checksum, {}) != key
    assert acquisition_identity(file_url(), 42, {"md5": "b" * 32}, {}) != key
    assert acquisition_identity(file_url(name="other-auk.tar.gz"), 42, checksum, {}) != key


def test_unknown_content_retains_legacy_conservative_identity():
    qualifiers = {"access_hint": "open", "license_hint": "cc-by"}
    key = acquisition_identity(file_url(), None, {}, qualifiers)
    assert key == hashlib.sha256(canonical([file_url(), None, {}, qualifiers])).hexdigest()
    assert acquisition_identity(file_url(), None, {}, {}) != key
    with pytest.raises(ValueError, match="checksums"):
        acquisition_identity(file_url(), None, {"md5": "not-a-digest"}, qualifiers)


def test_intake_precheck_share_identity_and_keep_both_metadata_witnesses(tmp_path):
    records = [
        {"url": file_url(), "record_id": "901", "file_name": "fixture-auk.tar.gz", "size": 42,
         "declared_md5": "a" * 32, "version": "v1", "license_hint": license_value,
         "description": "Synthetic web archive derivative fixture", "temporalCoverage": "1996/2001"}
        for license_value in ("old label", "new label")
    ]
    frontier = Frontier(tmp_path / "frontier.sqlite")
    try:
        with frontier.db:
            for number, record in enumerate(records):
                frontier.import_document_bytes(canonical(record), "file-descriptors",
                    f"https://catalog.example.org/fixture/{number}", "synthetic-fixture")
        task, = pending_sources(frontier)["tasks"]
        assert task["source_record"]["key"] == "zenodo:record:901"
        assert task["record_id"] == "901" and task["acquisition_qualifiers"]["version"] == "v1"
        assert task["acquisition_qualifiers"]["license_hint"] in ("old label", "new label")
        assert frontier.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 2
        write_precheck(frontier.db, records, tmp_path / "precheck")
        audit = [json.loads(line) for line in (tmp_path / "precheck/precheck.jsonl").read_text().splitlines()]
        assert [row["decision"] for row in audit] == ["needs_review", "duplicate_in_batch"]
        assert {row["acquisition_key"] for row in audit} == {task["acquisition_key"]}
        assert [row["file"] for row in audit] == records
    finally:
        frontier.close()


def test_manifest_import_retains_doi_conflict_through_intake(tmp_path):
    record = {"url": file_url(), "record_id": "901", "doi": "10.5281/zenodo.902",
              "file_name": "fixture-auk.tar.gz", "size": 42, "declared_md5": "a" * 32,
              "description": "Synthetic web archive derivative fixture", "temporalCoverage": "1996/2001"}
    frontier = Frontier(tmp_path / "frontier.sqlite")
    try:
        with frontier.db:
            frontier.import_document_bytes(canonical(record), "file-descriptors",
                "https://catalog.example.org/fixture", "synthetic-fixture")
        task, = pending_sources(frontier)["tasks"]
        assert task["doi"] == "10.5281/zenodo.902"
        assert task["source_record"] is None and task_record(task) is None
        assert task["source_record_conflict"] is True
        # Locator acquisition is still possible; contradictory metadata is not
        # silently assigned to a publisher group or made into a source decision.
        assert task["url"] == file_url() and task["format"] == "archive-tar"
    finally:
        frontier.close()


def test_intake_inspects_all_identity_witnesses_even_after_a_parser_binding(tmp_path):
    record = {"url": file_url(), "record_id": "901", "file_name": "fixture-auk.tar.gz",
              "declared_md5": "a" * 32, "description": "Synthetic web archive derivative fixture",
              "temporalCoverage": "1996/2001"}
    frontier = Frontier(tmp_path / "frontier.sqlite")
    try:
        with frontier.db:
            frontier.import_document_bytes(canonical(record), "file-descriptors",
                "https://catalog.example.org/fixture/first", "synthetic-fixture")
        first, = pending_sources(frontier)["tasks"]
        assert first["source_record"]["key"] == "zenodo:record:901"
        with frontier.db:
            frontier.import_document_bytes(canonical({**record, "record_id": "902"}), "file-descriptors",
                "https://catalog.example.org/fixture/second", "synthetic-fixture")
        current, = pending_sources(frontier)["tasks"]
        assert current["source_record"] is None and current["source_record_conflict"] is True
        assert task_record(current) is None
        assert frontier.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 2
    finally:
        frontier.close()
