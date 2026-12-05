"""Saved-response salvage fixtures; no upstream HTTP or competition evidence."""
import hashlib
import http.client
import io
import json
import socket
import sqlite3

import pytest

from creeperman import source_recovery
from creeperman.source_frontier import Frontier, SCHEMA, digest, spec


def legacy_body(payload, cuts=()):
    """Model the old _read_chunked(-1) branch, even on patched CPython builds.

    The standard response parser consumes the actual first size line. The old
    branch then used _safe_read(-1), returning all remaining bytes until EOF.
    This deliberately does not claim native read(-1) still fails on every build.
    """
    stops = [0, *cuts, len(payload)]
    parts = [payload[a:b] for a, b in zip(stops, stops[1:]) if b > a]
    wire = b"".join(f"{len(part):x}\r\n".encode() + part + b"\r\n" for part in parts) + b"0\r\n\r\n"
    framed = (b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
              b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n") + wire

    class WireSocket:
        def makefile(self, *_args):
            return io.BytesIO(framed)

    normal = http.client.HTTPResponse(WireSocket())
    normal.begin()
    assert normal.read() == payload
    old = http.client.HTTPResponse(WireSocket())
    old.begin()
    assert old._get_chunk_left() == len(parts[0])
    return old._safe_read(-1)


def configured_metadata_task(frontier, task):
    """Authorize each exact synthetic HTTP operation while retaining earlier seeds."""
    operations = [json.loads(row[0]) for row in frontier.db.execute("SELECT spec FROM source_catalog_seeds")]
    operations.append(task)
    seeds = [{"family": "recovery-fixture", **{key: operation[key] for key in ("provider", "action", "key")}}
             for operation in operations]
    frontier.init({"schema": SCHEMA, "seeds": seeds})


def failed_response(frontier, task, data, *, headers=None, raw=None, cuts=(), expected_error="JSONDecodeError"):
    payload = json.dumps(data, ensure_ascii=False).encode() if raw is None else raw
    poison = legacy_body(payload, cuts) if raw is None else raw
    configured_metadata_task(frontier, task)
    result = frontier.run(providers=[task["provider"]], limit=1, interval=0, fetch=lambda _:
        (200, {"content-type": "application/json"} if headers is None else headers, poison))
    assert result["attempted_this_run"] == 1
    row = frontier.db.execute("SELECT * FROM attempts WHERE task_id=?", (digest(task),)).fetchone()
    assert row["status"] == "invalid_response" and row["error"] == expected_error
    return poison


def snapshot(db):
    tables = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    return {name: [tuple(row) for row in db.execute('SELECT * FROM "' + name + '" ORDER BY rowid')]
            if "WITHOUT ROWID" not in db.execute("SELECT sql FROM sqlite_schema WHERE name=?", (name,)).fetchone()[0]
            else sorted(tuple(row) for row in db.execute('SELECT * FROM "' + name + '"')) for name in tables}


def no_network(*_args, **_kwargs):
    raise AssertionError("offline recovery must never open a network connection")


@pytest.mark.parametrize("cuts", [(), (1,), (1, 5, 12), tuple(range(1, 20))])
def test_exact_wire_reconstruction_single_multi_and_utf8(cuts):
    payload = '[{"DOI":"10.1234/测试","RA":"Crossref","note":"\\r\\n10\\r\\n"}]'.encode()
    raw = legacy_body(payload, cuts)
    assert raw != payload
    repair, reason = source_recovery.decode_legacy_chunks(raw)
    assert reason is None and repair.body == payload and repair.data == json.loads(payload)
    assert repair.proof["removed_framing_bytes"] == len(raw) - len(payload)
    assert repair.proof["following_data_chunks"] == len(cuts)
    # Specifically split a multibyte UTF-8 codepoint across chunk boundaries.
    split = payload.index("测".encode()) + 1
    repair, reason = source_recovery.decode_legacy_chunks(legacy_body(payload, (split, split + 1)))
    assert reason is None and repair.body == payload


def test_ambiguous_framing_is_not_guessed():
    # Both [1] and [] are valid reconstructions: the first size line is gone,
    # so the genuine JSON CRLF/number can also be interpreted as a chunk header.
    raw = b"[\r\n1\r\n]\r\n0\r\n\r\n"
    assert source_recovery.decode_legacy_chunks(raw) == (None, "ambiguous_chunk_reconstruction")


@pytest.mark.parametrize("cuts", [(), (4, 8)])
def test_bom_and_crlf_whitespace_are_preserved(cuts):
    payload = b'\xef\xbb\xbf{\r\n "message": {"DOI":"10.1234/test",\r\n "reference": []}\r\n}'
    repair, reason = source_recovery.decode_legacy_chunks(legacy_body(payload, cuts))
    assert reason is None and repair.body == payload
    assert repair.data["message"]["DOI"] == "10.1234/test"


def test_utf8_boundary_failure_is_selected_from_actual_attempt_receipt(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    data = [{"DOI": task["key"], "RA": "Crossref", "note": "跨块字符"}]
    payload = json.dumps(data, ensure_ascii=False).encode()
    split = payload.index("跨".encode()) + 1
    raw = failed_response(f, task, data, cuts=(split,), expected_error="UnicodeDecodeError")
    with pytest.raises(UnicodeDecodeError):
        json.loads(raw)
    original_attempt = tuple(f.db.execute("SELECT * FROM attempts").fetchone())
    monkeypatch.setattr(socket, "create_connection", no_network)
    scan = source_recovery.recover(path)
    assert scan["states"] == {"recoverable": 1}
    assert "JSONDecodeError or UnicodeDecodeError" in scan["selection"]
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"recovered": 1} and report["http_requests"] == 0
    assert report["entries"][0]["attempt_status_preserved"] == "invalid_response"
    assert tuple(f.db.execute("SELECT * FROM attempts").fetchone()) == original_attempt
    recovery = f.db.execute("SELECT raw_sha,derived_sha FROM source_catalog_recoveries").fetchone()
    assert recovery[0] == hashlib.sha256(raw).hexdigest()
    assert f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (recovery[1],)).fetchone()[0] == payload
    assert f.db.execute("SELECT provider FROM doi_registry WHERE doi=?", (task["key"],)).fetchone()[0] == "crossref"
    assert source_recovery.recover(path, apply=True)["states"] == {"already_recovered": 1}
    f.close()


def test_unicode_failure_without_valid_reconstruction_stays_failed(tmp_path):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    failed_response(f, task, None, raw=b'{"bad":"\xff"}\r\n0\r\n\r\n', expected_error="UnicodeDecodeError")
    original_attempt = tuple(f.db.execute("SELECT * FROM attempts").fetchone())
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"unrecoverable": 1}
    assert report["reasons"] == {"chunk_structure_or_json_invalid": 1}
    assert tuple(f.db.execute("SELECT * FROM attempts").fetchone()) == original_attempt
    assert f.db.execute("SELECT count(*) FROM source_catalog_recoveries").fetchone()[0] == 0
    f.close()


@pytest.mark.parametrize("raw", [
    b'{"message": {}}\n0\r\n\r\n',  # not the retained CRLF delimiter
    b'{"message": {}}\r\n0\r\n\r\ntrailing',
    b'{"message": {}',
    b'{"message": {}garbage\r\n0\r\n\r\n',
    b'{"message":\r\n20\r\n{}}\r\n0\r\n\r\n',  # wrong length
    b'{"message":\r\n3;ext=x\r\n{}}\r\n0\r\n\r\n',
    b'{"message": {}}\r\n0\r\nX-Trailer: value\r\n\r\n',
])
def test_does_not_strip_arbitrary_extra_data_or_unsupported_framing(raw):
    repair, reason = source_recovery.decode_legacy_chunks(raw)
    assert repair is None and reason


def test_read_only_scan_has_no_business_database_changes(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    failed_response(f, task, [{"DOI": task["key"], "RA": "Crossref"}])
    before = snapshot(f.db)
    monkeypatch.setattr(socket, "create_connection", no_network)
    report = source_recovery.recover(path)
    assert report["mode"] == "read_only" and report["states"] == {"recoverable": 1}
    assert report["http_requests"] == 0 and report["qualification_performed"] is False
    assert report["entries"][0]["proof"]["original_transfer_encoding"] is None
    assert snapshot(f.db) == before
    assert f.db.execute("SELECT count(*) FROM sqlite_schema WHERE name='source_catalog_recoveries'").fetchone()[0] == 0
    f.close()


def test_apply_restores_routing_and_preserves_receipts_and_replay(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    raw = failed_response(f, task, [{"DOI": task["key"], "RA": "Crossref"}], cuts=(4, 13))
    original_attempt = tuple(f.db.execute("SELECT * FROM attempts").fetchone())
    raw_sha = hashlib.sha256(raw).hexdigest()
    original_metrics = [tuple(row) for row in f.db.execute("SELECT * FROM pipeline_metric_events ORDER BY event_id")]
    monkeypatch.setattr(socket, "create_connection", no_network)
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"recovered": 1} and report["http_requests"] == 0
    assert tuple(f.db.execute("SELECT * FROM attempts").fetchone()) == original_attempt
    assert f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (raw_sha,)).fetchone()[0] == raw
    assert f.db.execute("SELECT state FROM tasks WHERE id=?", (digest(task),)).fetchone()[0] == "parsed"
    assert f.db.execute("SELECT provider FROM doi_registry WHERE doi=?", (task["key"],)).fetchone()[0] == "crossref"
    queued = [json.loads(row[0]) for row in f.db.execute("SELECT spec FROM tasks WHERE state='queued'")]
    assert queued == [spec("crossref", "detail", task["key"])]
    record = f.db.execute("SELECT * FROM source_catalog_recoveries").fetchone()
    assert record["raw_sha"] == raw_sha and record["derived_sha"] != raw_sha
    derived = f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (record["derived_sha"],)).fetchone()[0]
    assert json.loads(derived) == [{"DOI": task["key"], "RA": "Crossref"}]
    assert [tuple(row) for row in f.db.execute("SELECT * FROM pipeline_metric_events WHERE stage='discover' ORDER BY event_id")] == original_metrics
    metric = f.db.execute("SELECT counters,stage FROM pipeline_metric_events WHERE stage='recover'").fetchone()
    assert json.loads(metric[0]) == {"input_bytes": len(raw), "observation_records": 1,
                                  "recovered_responses": 1, "sources_discovered": 0}
    before_replay = snapshot(f.db)
    again = source_recovery.recover(path, apply=True)
    assert again["states"] == {"already_recovered": 1} and again["new_observations"] == 0
    assert snapshot(f.db) == before_replay
    exported = tmp_path / "catalog-export"
    f.export(exported)
    receipt, = [json.loads(line) for line in (exported / "catalog_recoveries.jsonl").read_bytes().splitlines()]
    assert receipt["raw_sha"] == raw_sha and receipt["derived_sha"] == record["derived_sha"]
    assert receipt["receipt"]["proof"] == report["entries"][0]["proof"]
    attempt, = [json.loads(line) for line in (exported / "attempts.jsonl").read_bytes().splitlines()]
    assert attempt["status"] == "invalid_response" and attempt["sha"] == raw_sha
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        f.db.execute("UPDATE source_catalog_recoveries SET raw_sha='bad'")
    f.db.rollback()
    f.close()


def test_recovered_crossref_continuation_and_file_candidates(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    search = spec("crossref", "search", "fixture web archive 1999")
    data = {"message": {"items": [{"DOI": f"10.1234/{n}", "title": ["Web archive 1999"], "type": "dataset",
                                  "reference": []} for n in range(20)], "next-cursor": "retained-next-cursor"}}
    failed_response(f, search, data)
    ia = spec("ia", "detail", "fixture-archive")
    failed_response(f, ia, {"metadata": {"identifier": ia["key"], "title": "2000 web archive"},
                           "files": [{"name": "history.cdxj.gz", "size": "100"}, {"name": "cover.jpg"}]})
    datacite = spec("datacite", "detail", "10.2345/fixture")
    failed_response(f, datacite, {"data": {"id": datacite["key"], "attributes": {
        "doi": datacite["key"], "titles": [{"title": "Historical web graph 2001"}],
        "types": {"resourceTypeGeneral": "Dataset"}, "contentUrl": ["https://data.example.org/graph.jsonl"]}}})
    monkeypatch.setattr(socket, "create_connection", no_network)
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"recovered": 3} and report["new_candidates"] >= 2
    assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 3
    assert f.db.execute("SELECT count(*) FROM doi_registry WHERE provider='crossref'").fetchone()[0] == 20
    next_task = spec("crossref", "search", search["key"], 2, cursor="retained-next-cursor")
    assert f.db.execute("SELECT state FROM tasks WHERE id=?", (digest(next_task),)).fetchone()[0] == "queued"
    assert f.db.execute("SELECT count(*) FROM tasks WHERE provider='crossref' AND action='detail'").fetchone()[0] == 0
    observations = [json.loads(row[0]) for row in f.db.execute("SELECT body FROM observations")]
    assert any(row["kind"] == "file_descriptor" and row["file_name"] == "history.cdxj.gz" for row in observations)
    assert any(row["kind"] == "file_descriptor" and row["file_name"] == "cover.jpg" for row in observations)
    assert all(row["historical_year_verified"] is False for row in observations)
    f.close()


@pytest.mark.parametrize("change,reason", [
    ("missing", "retained_body_missing"),
    ("corrupt", "retained_body_hash_mismatch"),
    ("length", "content_length_without_chunked_header"),
    ("encoding", "incompatible_transfer_encoding"),
    ("media", "json_content_type_not_retained"),
    ("contract", "provider_contract_invalid"),
])
def test_unverified_responses_stay_unchanged(tmp_path, change, reason):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    data = [{"DOI": "10.1234/wrong" if change == "contract" else task["key"], "RA": "Crossref"}]
    headers = {"content-type": "application/json"}
    if change == "length": headers["content-length"] = "100"
    if change == "encoding": headers["transfer-encoding"] = "identity"
    if change == "media": headers["content-type"] = "text/html"
    raw = failed_response(f, task, data, headers=headers)
    with f.db:
        if change == "missing": f.db.execute("DELETE FROM bodies")
        if change == "corrupt": f.db.execute("UPDATE bodies SET bytes=?", (raw + b"!",))
    original = tuple(f.db.execute("SELECT * FROM attempts").fetchone())
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"unrecoverable": 1} and report["reasons"] == {reason: 1}
    assert tuple(f.db.execute("SELECT * FROM attempts").fetchone()) == original
    assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM source_catalog_recoveries").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM pipeline_metric_events WHERE stage='recover'").fetchone()[0] == 0
    f.close()


def test_explicit_chunked_header_overrides_content_length(tmp_path):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    failed_response(f, task, [{"DOI": task["key"], "RA": "DataCite"}], headers={
        "content-type": "application/vnd.api+json; charset=utf-8", "transfer-encoding": "chunked", "content-length": "100"})
    report = source_recovery.recover(path, apply=True)
    assert report["states"] == {"recovered": 1}
    assert report["entries"][0]["proof"]["original_transfer_encoding"] == "chunked"
    assert f.db.execute("SELECT provider FROM doi_registry").fetchone()[0] == "datacite"
    f.close()


def test_atomic_rollback_then_restart(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    failed_response(f, task, [{"DOI": task["key"], "RA": "Crossref"}])
    original = tuple(f.db.execute("SELECT * FROM attempts").fetchone())
    method = Frontier.materialize

    def fail_after_projection(self, *args, **kwargs):
        method(self, *args, **kwargs)
        raise RuntimeError("fixture crash after observations and routes")

    monkeypatch.setattr(Frontier, "materialize", fail_after_projection)
    with pytest.raises(RuntimeError, match="fixture crash"):
        source_recovery.recover(path, apply=True)
    assert tuple(f.db.execute("SELECT * FROM attempts").fetchone()) == original
    assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM doi_registry").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
    assert f.db.execute("SELECT count(*) FROM source_catalog_recoveries").fetchone()[0] == 0
    monkeypatch.setattr(Frontier, "materialize", method)
    assert source_recovery.recover(path, apply=True)["states"] == {"recovered": 1}
    assert source_recovery.recover(path, apply=True)["states"] == {"already_recovered": 1}
    f.close()


def test_derived_blob_conflict_rolls_back_all_projections(tmp_path):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    data = [{"DOI": task["key"], "RA": "Crossref"}]
    failed_response(f, task, data)
    derived_sha = hashlib.sha256(json.dumps(data).encode()).hexdigest()
    with f.db:
        f.db.execute("INSERT INTO bodies VALUES(?,?)", (derived_sha, b"corrupt old derived body"))
    with pytest.raises(ValueError, match="derived body digest conflict"):
        source_recovery.recover(path, apply=True)
    assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM doi_registry").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
    assert f.db.execute("SELECT count(*) FROM source_catalog_recoveries").fetchone()[0] == 0
    assert f.db.execute("SELECT count(*) FROM pipeline_metric_events WHERE stage='recover'").fetchone()[0] == 0
    f.close()


def test_recovered_catalog_backfill_uses_verified_projection_and_original_witness(tmp_path):
    from creeperman import source_candidates
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("zenodo", "detail", "123")
    data = {"id": 123, "metadata": {"title": "1999 web archive", "resource_type": {"type": "dataset"},
            "keywords": ["Web crawling"]}, "files": [{"key": "sites.cdxj",
            "links": {"self": "https://zenodo.org/api/files/fixture/sites.cdxj"}}]}
    raw = failed_response(f, task, data)
    assert source_recovery.recover(path, apply=True)["states"] == {"recovered": 1}
    assert source_candidates.retained_catalog_fields(f.db, digest(task), "zenodo") == {
        "123": {"resource_type": {"type": "dataset"}, "subjects": ["Web crawling"]}}
    pending = source_candidates.pending(f, 50)
    assert pending and all(row["witness"]["source_sha256"] == hashlib.sha256(raw).hexdigest() for row in pending)
    row = f.db.execute("SELECT raw_sha,derived_sha FROM source_catalog_recoveries").fetchone()
    assert f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (row[0],)).fetchone()[0] == raw
    with f.db:
        f.db.execute("UPDATE bodies SET bytes=? WHERE sha=?", (b"{}", row[1]))
    with pytest.raises(ValueError, match="recovery body missing or corrupt"):
        source_candidates.retained_catalog_fields(f.db, digest(task), "zenodo")
    f.close()


def test_catalog_backfill_without_recovery_schema_stays_compatible(tmp_path):
    from creeperman import source_candidates
    f = Frontier(tmp_path / "source.sqlite")
    task = spec("datacite", "detail", "10.1234/fixture")
    data = {"data": {"id": task["key"], "attributes": {"doi": task["key"],
            "subjects": [{"subject": "Historical websites"}]}}}
    configured_metadata_task(f, task)
    f.run(providers=["datacite"], limit=1, interval=0, fetch=lambda _:
          (200, {"content-type": "application/json"}, json.dumps(data).encode()))
    assert f.db.execute("SELECT count(*) FROM sqlite_schema WHERE name='source_catalog_recoveries'").fetchone()[0] == 0
    assert source_candidates.retained_catalog_fields(f.db, digest(task), "datacite") == {
        task["key"]: {"subjects": ["Historical websites"]}}
    f.close()


def test_catalog_lock_blocks_apply_but_not_read_only_scan(tmp_path):
    from creeperman.locking import CollectorBusy
    from creeperman.source_frontier import catalog_lock
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    task = spec("doi", "detail", "10.1234/fixture")
    failed_response(f, task, [{"DOI": task["key"], "RA": "Crossref"}])
    with catalog_lock(path):
        assert source_recovery.recover(path)["states"] == {"recoverable": 1}
        with pytest.raises(CollectorBusy):
            source_recovery.recover(path, apply=True)
    f.close()


def test_cli_report_and_missing_database_do_not_create_input(tmp_path, capsys):
    path = tmp_path / "missing.sqlite"
    with pytest.raises(FileNotFoundError):
        source_recovery.recover(path, apply=True)
    assert not path.exists()
    f = Frontier(path)
    out = tmp_path / "report.json"
    source_recovery.main(["--db", str(path), "--out", str(out)])
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["mode"] == "read_only" and report["selected_failed_responses"] == 0
    assert json.loads(capsys.readouterr().out) == report
    with pytest.raises(FileExistsError):
        source_recovery.main(["--db", str(path), "--out", str(out), "--apply"])
    assert f.db.execute("SELECT count(*) FROM sqlite_schema WHERE name='source_catalog_recoveries'").fetchone()[0] == 0
    f.close()
