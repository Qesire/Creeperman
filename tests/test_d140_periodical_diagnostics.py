import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition

from creeperman.d140 import native
from creeperman.d140.common import MIB, database, decode, wire
from creeperman.d140.periodical_diagnostics import reason


BODY = b"An issue with http://www.example.org/" + b" " * 2100


@pytest.mark.parametrize("section,key,value,code", [
    ("metadata", "identifier", "wrong", "identifier_mismatch"),
    ("metadata", "collection", ["inlibrary"], "collection_excluded"),
    ("metadata", "access-restricted-item", "true", "restricted"),
    ("metadata", "is_dark", True, "dark"),
    ("doc", "is_dark", True, "dark"),
    ("doc", "is_unavailable", True, "unavailable"),
    ("metadata", "date", None, "publication_date_missing"),
    ("metadata", "date", "1999-02-31", "publication_date_invalid"),
    ("metadata", "date", "1998-06-01", "publication_year_mismatch"),
    ("metadata", "date", "1999-06-02", "publication_date_inconsistent"),
    ("file", "private", "true", "ocr_private"),
    ("doc", "files", [], "ocr_missing"),
    ("file", "name", "../bad_djvu.txt", "ocr_unsafe_path"),
    ("file", "size", "0", "ocr_empty_or_unknown_size"),
    ("file", "size", str(6 * MIB), "ocr_too_large"),
    ("file", "sha1", "", "ocr_sha1_missing"),
    ("file", "size", "raw-untrusted-content", "metadata_invalid"),
])
def test_failure_is_classified_without_another_get_or_raw_fields(tmp_path, section, key, value, code):
    fleet = Documents(tmp_path)
    hit, metadata = edition(tmp_path, BODY)
    doc = decode(metadata)
    doc["metadata"]["title"] = "do-not-retain"
    {"metadata": doc["metadata"], "doc": doc, "file": doc["files"][0]}[section][key] = value
    payload = wire(doc)
    fleet.submit(hit)
    event = fleet.collect(payload)
    assert event["state"] == "blocked"
    assert event["reason"] == "periodical_" + code
    assert event["cost"]["requests"] == 2
    assert event["cost"]["bytes"] == len(payload)
    assert not fleet.pending()
    with database(fleet.central.path) as db:
        attempt, = db.execute("SELECT reason, details FROM attempts")
        assert attempt["reason"] == event["reason"]
        assert "do-not-retain" not in str(attempt["details"])


def test_body_failure_is_not_reported_as_access_refusal(tmp_path):
    fleet = Documents(tmp_path)
    hit, metadata = edition(tmp_path, BODY)
    fleet.submit(hit)
    result = fleet.collect(metadata, BODY[::-1])
    assert result["reason"] == "periodical_ocr_checksum_mismatch"
    assert result["cost"]["requests"] == 3
    assert not fleet.pending()


def test_unknown_cause_and_bad_metadata_do_not_escape_the_worker():
    task = {"edition": {"id": "fixture", "year": 1999}, "parser_version": native.version("periodical")}
    for failure in (ValueError("sensitive"), AttributeError("sensitive"), ValueError("no public OCR"), None):
        assert reason(task, failure, b"{...") == "periodical_metadata_invalid"
