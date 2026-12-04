"""Byte-preserving parser optimizations; these fixtures have no production yield."""
from copy import deepcopy
import hashlib

import pytest

from creeperman.core import canonical
from creeperman import source_execution as execution, source_packages as packages


@pytest.mark.parametrize("bindings", [{}, {
    "source_document_id": "document-目录",
    "source_locator": {"collection": "a\\b", "position": [3, 8]},
    "record_locator": 'member:"quoted"\nrow',
}])
@pytest.mark.parametrize("progress_enabled", [False, True])
def test_compiled_envelopes_preserve_complete_canonical_parser_output(tmp_path, monkeypatch, bindings, progress_enabled):
    original = b"synthetic parser envelope fixture"
    path, destination = tmp_path / "original", tmp_path / "parsed.jsonl"
    path.write_bytes(original)
    task = {"schema": "source-execution-v1", "source_id": "synthetic-parser",
            "origin_family": "synthetic-fixture", "format": "urls",
            "source_url": "https://source.example.org/fixture?collection=original",
            "input": {"sha256": hashlib.sha256(original).hexdigest(), "bytes": len(original)}, **bindings}
    records = [
        ("observation", {"hostname": "www.example.org", "observed_year": 1999,
                         "original_url": "http://www.example.org/目录", "source_id": "overridden",
                         "metadata": {"negative": -0.0, "exp": 1e-07, "integer": 2**80,
                                      "nan": float("nan"), "positive_inf": float("inf"), "negative_inf": -float("inf"),
                                      "text": '\n"\\\t目录', "booleans": [True, False, None]},
                         "year_evidence_for_target": True}),
        ("source_link", {"url": "https://source.example.org/second", "position": [1, 2],
                         "raw_url": '\\"\n', "observed_year": None}),
        ("rejection", {"reason": "synthetic_invalid_record", "detail": {"b": [2, 1], "a": "é"}}),
    ]
    monkeypatch.setattr(execution, "_parsed", lambda *a, **k: iter(deepcopy(records)))
    expected = []
    for ordinal, (kind, record) in enumerate(deepcopy(records), 1):
        if kind == "observation":
            record.update(source_id=task["source_id"], origin_family=task["origin_family"])
        expected.append(canonical({"record_type": kind, "record_line": ordinal, "record": record,
                                   "input": task["input"], "source_url": task["source_url"], **bindings}))
    expected = b"".join(expected)
    events = []
    manifest = execution.parse_to_file(task, path, destination,
        progress=(lambda phase, stats: events.append((phase, stats))) if progress_enabled else None)
    assert destination.read_bytes() == expected
    assert manifest["result"] == {"sha256": hashlib.sha256(expected).hexdigest(), "bytes": len(expected)}
    assert manifest["stats"] == {"records": 3, "observations": 1, "source_links": 1, "rejected": 1}
    if progress_enabled:
        assert "input_verified" in [phase for phase, _ in events] and events[-1][0] == "output_ready"
        assert events[-1][1]["result_bytes"] == len(expected)


def test_auk_reuses_only_locally_validated_url_without_changing_quarantine(tmp_path, monkeypatch):
    rows = [
        "19990228,example.org,http://www.example.org/a,valid",
        "20000229,example.org,http://example.org/b,leap day",
        "19990229,example.org,http://example.org/c,invalid day",
        "19990102,other.example.org,http://example.org/d,domain mismatch",
        "19990102,example.org,http://example.org:bad/e,invalid port",
        "19990102,commoncrawl.org,https://commoncrawl.org/f,excluded corpus",
    ]
    path = tmp_path / "fulltext.txt"
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    original, seen = packages.url_host, []

    def counted(url):
        seen.append(url)
        return original(url)

    monkeypatch.setattr(packages, "url_host", counted)
    result = list(packages.records(path, {"format": "archive-auk", "origin_family": "synthetic-fixture",
        "source_url": "https://source.example.org/fixture-fulltext.txt"}))
    assert len(seen) == len(rows)  # One validation per input row, never a second parse after AUK matching.
    assert [kind for kind, _ in result] == ["observation", "observation", *["rejection"] * 4]
    assert [record["hostname"] for kind, record in result if kind == "observation"] == ["www.example.org", "example.org"]
    assert result[2][1]["reason"] == "archive_derivative_invalid_capture"
    assert result[2][1]["detail"] == "day is out of range for month"
    assert [record["reason"] for _, record in result[3:]] == [
        "archive_derivative_invalid_auk_domain", "archive_derivative_invalid_auk_domain",
        "archive_derivative_invalid_capture"]
    assert result[5][1]["detail"] == "Common Crawl source URL excluded"
    assert [record["locator"] for _, record in result] == [f"file:csv-record:{i}" for i in range(1, 7)]

