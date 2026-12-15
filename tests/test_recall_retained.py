"""Fixture-only checks of local retained-result projection and corruption handling."""
import hashlib
import json
from pathlib import Path

import pytest

from creeperman.core import canonical
from creeperman.recall_retained import iter_payload, iter_retained, read_manifest
from creeperman.source_execution import parse_bytes


def _ref(payload):
    return {"sha256": hashlib.sha256(payload).hexdigest(), "bytes": len(payload)}


def _sample(tmp_path):
    raw = (b'org,example)/ 19990101000000 {"url":"http://example.org/","status":"200"}\n'
           b'broken index row\n'
           b'org,example)/ 20010601002000 {"url":"http://www.example.org/a","status":"302"}\n')
    task = {"schema": "source-execution-v1", "format": "cdxj", "source_id": "fixture",
            "origin_family": "test", "source_document_id": "source-doc", "input": _ref(raw),
            "source_url": "https://source.example.org/fixture"}
    m, payload = parse_bytes(task, raw)
    (tmp_path / "result.manifest.json").write_bytes(canonical({"manifest": m, "verification": {}}))
    path = tmp_path / "result.jsonl"
    path.write_bytes(payload)
    return path, m, [json.loads(line) for line in payload.splitlines()]


def _rewrite(path, manifest, rows):
    payload = b"".join(canonical(r) for r in rows)
    path.write_bytes(payload)
    manifest["result"] = _ref(payload)


def test_hub_and_worker_projection_match(tmp_path):
    path, bare, _ = _sample(tmp_path)
    checkpoint = read_manifest(tmp_path)
    assert checkpoint["result_sha256"] == bare["result"]["sha256"]
    assert checkpoint["result_bytes"] == path.stat().st_size
    rows = list(iter_retained(tmp_path))
    assert rows == list(iter_payload(path, bare)) == list(iter_payload(path, checkpoint))
    assert [(r["record_line"], r["hostname"], r["year"]) for r in rows] == [
        (1, "example.org", 1999), (3, "www.example.org", 2001)]
    assert rows[1]["url"] == "http://www.example.org/a"
    assert rows[1]["locator"] == "line:3"
    assert all(r["status"] == "unreviewed" and r["sha256"] == bare["input"]["sha256"]
               and r["result_sha256"] == bare["result"]["sha256"] for r in rows)


@pytest.mark.parametrize(("year", "evidence", "expected"),
                         [(1998, False, None), (None, True, None), (False, True, None),
                          ("2000", True, None), (1997, None, None), (2009, True, 2009)])
def test_date_never_inferred_from_carrier(tmp_path, year, evidence, expected):
    path, m, rows = _sample(tmp_path)
    rows[0]["record"].update(observed_year=year, source_observed_year=1996, year_evidence_for_target=evidence)
    rows[0]["record"].pop("locator")
    _rewrite(path, m, rows)
    r = list(iter_payload(path, m))[0]
    assert r["observed_year"] == year and r["source_observed_year"] == 1996
    assert r["year"] == expected and r["locator"] == "record:1"


def test_payload_streamed_once_hash_failure_detected_at_end(tmp_path, monkeypatch):
    path, m, rows = _sample(tmp_path)
    # Corrupt a skipped rejection envelope without changing its byte count.
    reason = rows[1]["record"]["reason"]
    rows[1]["record"]["reason"] = "x" * len(reason)
    payload = b"".join(canonical(r) for r in rows)
    assert len(payload) == m["result"]["bytes"] and _ref(payload) != m["result"]
    path.write_bytes(payload)
    opened = []
    original = Path.open

    def count_opens(self, *args, **kwargs):
        opened.append(self)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", count_opens)
    it = iter_payload(path, m)
    assert next(it)["record_line"] == 1
    assert next(it)["record_line"] == 3
    with pytest.raises(ValueError, match="SHA-256"):
        next(it)
    assert opened == [path]


@pytest.mark.parametrize("field", ["source_document_id", "record_line", "source_url", "input", "source_id"])
def test_recomputed_digest_does_not_override_binding(tmp_path, field):
    path, m, rows = _sample(tmp_path)
    if field == "source_id":
        rows[2]["record"][field] = "wrong"
    else:
        rows[2][field] = "wrong"
    _rewrite(path, m, rows)
    with pytest.raises(ValueError, match="line 3"):
        list(iter_payload(path, m))


def test_size_and_counters_checked_even_for_zero_observations(tmp_path):
    path, m, _ = _sample(tmp_path)
    path.write_bytes(b"")
    with pytest.raises(ValueError, match="byte size"):
        list(iter_payload(path, m))
    m["result"] = _ref(b"")
    with pytest.raises(ValueError, match="counters"):
        list(iter_payload(path, m))
    m["stats"] = dict.fromkeys(m["stats"], 0)
    assert list(iter_payload(path, m)) == []
    m["stats"]["observations"] = False
    with pytest.raises(ValueError, match="counters"):
        list(iter_payload(path, m))

