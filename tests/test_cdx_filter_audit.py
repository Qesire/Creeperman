"""Offline calibration reads original bytes, never already-filtered witnesses."""
from contextlib import closing
from datetime import datetime
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
from urllib.parse import urlencode

import pytest

from creeperman import cdx_filter_audit
from creeperman.annual import Requests
from creeperman.cdx import Collector, ENDPOINT, FIELDS, annual_params
from creeperman.core import canonical, sha
from creeperman.source_capture_evidence import DDL
from creeperman.store import Store


START = datetime.fromisoformat("2026-12-11T00:00:00+00:00").timestamp()
HOST = "new.example.com"


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("offline filter audit attempted network collection")
    monkeypatch.setattr(socket, "create_connection", fail)
    monkeypatch.setattr(Collector, "__init__", fail)


def request(*, narrow=False, count=False):
    params = annual_params(HOST, 1999)
    if narrow:
        # Model the historical query explicitly; the live collector no longer
        # filters away these source facts before retaining the response.
        params["filter"].extend(["statuscode:200", "mimetype:text/html"])
    if count:
        params["showNumPages"] = "true"
    return ENDPOINT + "?" + urlencode(params, doseq=True)


def capture(status="200", mime="text/html", hostname=HOST, year=1999):
    return [f"{year}0101000000", f"http://{hostname}/entry", status, mime, "A" * 32, "512"]


@pytest.fixture
def ledger(tmp_path):
    state = tmp_path / "capture-state"
    state.mkdir()
    store = Store(str(state / "store"))
    with closing(sqlite3.connect(state / "capture-evidence.sqlite")) as db:
        db.executescript(DDL)

    def add(attempt, body, *, status=200, narrow=False, receipt=None, url=None, packed=False):
        metadata = {"state": "unresolved_no_match", "http_status": status, "requests": 1, "truncated": False}
        if body is not None:
            if packed:
                with store.pack_writes():
                    ref = store.put_bytes(body)
            else:
                ref = store.put_bytes(body)
            metadata["response_ref"] = ref
        metadata.update(receipt or {})
        with closing(sqlite3.connect(state / "capture-evidence.sqlite")) as db:
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?)",
                       (attempt, 1999, HOST, 0, "ia", url or request(narrow=narrow), START + attempt,
                        metadata["state"], canonical(metadata).decode()))
            db.commit()
        return metadata.get("response_ref")
    return state, add


def frequencies(groups):
    return {(row["status"], row["mimetype"]): row["rows"] for row in groups}


def tree_hashes(root):
    return {path.relative_to(root).as_posix(): sha(path) for path in root.rglob("*") if path.is_file()}


def test_capture_original_statuses_are_distinct_from_api_status_and_target_scope(ledger):
    state, add = ledger
    add(1, canonical([FIELDS, capture(), capture("301"), capture("302"), capture("401"), capture("403"),
                      capture(mime="application/pdf"), capture(hostname="www.new.example.com"), capture(year=1998)]),
        receipt={"potential_witnesses": []})
    # This is a present-day API 403, even if its body happens to resemble CDX.
    add(2, canonical([FIELDS, capture("599")]), status=403,
        receipt={"potential_witnesses": [dict(zip(FIELDS, capture()))]})
    before = tree_hashes(state)
    report = cdx_filter_audit.audit(state, attempt_ids=[1, 2])
    assert tree_hashes(state) == before
    first, second = report["attempts"]
    assert first["retained_rows"] == 8
    assert frequencies(first["origin_status_mime"]) == {
        ("200", "text/html"): 3, ("200", "application/pdf"): 1,
        ("301", "text/html"): 1, ("302", "text/html"): 1, ("401", "text/html"): 1, ("403", "text/html"): 1}
    assert first["target_matches"] == {"match": 6, "exact_host_mismatch": 1, "target_year_mismatch": 1}
    assert first["local_200_html"] == {"row_matches": 1, "row_excluded": 7, "unblocked_row_matches": 1,
        "reason_counts": {"status_not_200": 4, "mime_not_text_html": 1, "exact_host_mismatch": 1,
                          "target_year_mismatch": 1}}
    assert second["transport"]["http_status"] == 403 and second["retained_rows"] is None
    assert second["response_kind"] == "non_success_transport_body_not_cdx"
    assert report["summary"]["api_transport_status_counts"] == {"200": 1, "403": 1}
    assert ("599", "text/html") not in frequencies(report["summary"]["origin_status_mime"])
    assert report["network_requests"] == 0 and report["qualified_new_eed"] is None


def test_filtered_empty_truncated_corrupt_and_missing_bodies_remain_distinct(ledger):
    state, add = ledger
    add(1, b"[]", narrow=True)
    add(2, canonical([FIELDS, capture()]), receipt={"truncated": True})
    corrupted = add(3, canonical([FIELDS, capture("302")]))
    path = state / "store" / "objects" / corrupted["sha256"]
    body = path.read_bytes()
    path.write_bytes(b"x" + body[1:])
    add(4, None, receipt={"potential_witnesses": [dict(zip(FIELDS, capture()))]})
    missing = add(5, canonical([FIELDS, capture("401")]))
    (state / "store" / "objects" / missing["sha256"]).unlink()
    add(6, b"[[\"timestamp\",", receipt={"truncated": True})
    add(7, b"[]", receipt={"truncated": True})
    report = cdx_filter_audit.audit(state, all_attempts=True)
    empty, truncated, corrupt, absent_ref, absent_object, broken, truncated_empty = report["attempts"]
    assert empty["empty_cdx_response"] is True
    assert empty["query"]["status_mime_prefiltered"] is True
    assert empty["query"]["status_mime_filters"] == ["statuscode:200", "mimetype:text/html"]
    assert empty["query"]["server_filtered_out_rows"] is None
    assert empty["query"]["unreturned_status_distribution"] == "unknown"
    assert truncated["retained_rows"] == 1 and truncated["blockers"] == ["truncated_response"]
    assert truncated["local_200_html"]["row_matches"] == 1
    assert truncated["local_200_html"]["unblocked_row_matches"] == 0
    assert corrupt["body_verification"] == "verification_failed"
    assert corrupt["blockers"] == ["body_digest_mismatch"] and corrupt["retained_rows"] is None
    assert absent_ref["body_verification"] == absent_object["body_verification"] == "missing_original"
    assert absent_ref["retained_rows"] is None  # potential_witnesses did not become evidence.
    assert broken["blockers"] == ["truncated_response", "unparseable_index_body"]
    assert truncated_empty["retained_rows"] == 0 and truncated_empty["retained_body_has_zero_rows"] is True
    assert truncated_empty["empty_cdx_response"] is None
    assert report["summary"]["empty_cdx_responses"] == 1
    assert report["server_filtered_out_rows"] is None


def test_packed_objects_are_read_without_initializing_or_recovering_a_store(ledger, monkeypatch):
    state, add = ledger
    add(1, canonical([FIELDS, capture("301")]), packed=True)
    before = tree_hashes(state)
    original_connect = sqlite3.connect
    opened = []

    def readonly_connect(address, *args, **kwargs):
        assert isinstance(address, str) and address.endswith("?mode=ro")
        opened.append(address)
        return original_connect(address, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", readonly_connect)
    monkeypatch.setattr(Store, "__init__", lambda *args: pytest.fail("read-only audit initialized a mutable Store"))
    report = cdx_filter_audit.audit(state, attempt_ids=[1])
    assert len(opened) == 2
    assert report["attempts"][0]["body_verification"] == "verified"
    assert tree_hashes(state) == before


def test_explicit_ids_time_windows_and_cli_report_scope(ledger, tmp_path, capsys):
    state, add = ledger
    for attempt in range(1, 4):
        add(attempt, b"[]")
    with pytest.raises(ValueError, match="select attempt IDs"):
        cdx_filter_audit.audit(state)
    with pytest.raises(ValueError, match="timezone"):
        cdx_filter_audit.audit(state, started_after="2026-12-11T00:00:00")
    out = tmp_path / "report.json"
    assert cdx_filter_audit.main(["--state", str(state), "--attempt-id", "1", "2", "99",
        "--started-after", "2026-12-11T08:00:02+08:00", "--started-before", "2026-12-11T00:00:03Z",
        "--out", str(out)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert json.loads(out.read_bytes()) == report
    assert report["selection"]["selected_attempts"] == 1
    assert report["selection"]["unselected_requested_ids"] == [1, 99]
    assert report["attempts"][0]["attempt_id"] == 2


def test_jsonl_cdxj_and_retained_replay_flags_are_not_witness_substitutes(ledger):
    state, add = ledger
    add(1, canonical({"timestamp": "19990101000000", "url": "http://" + HOST + "/",
                      "status": "403", "mime": "text/html"}))
    add(2, b"com,example,new)/ 19990101000000 " + canonical({"url": "http://" + HOST + "/",
                                                            "status": "200", "mime": "application/pdf"}))
    add(3, b"<h1>Apache test page</h1>", url="https://web.archive.org/web/19990101000000id_/http://" + HOST + "/",
        receipt={"quality_flags": ["possible_placeholder_or_parking"]})
    report = cdx_filter_audit.audit(state, all_attempts=True)
    assert frequencies(report["summary"]["origin_status_mime"]) == {
        ("403", "text/html"): 1, ("200", "application/pdf"): 1}
    assert report["attempts"][2]["response_kind"] == "non_index_request"
    assert report["summary"]["retained_quality_flag_counts"] == {"possible_placeholder_or_parking": 1}


def test_annual_ledger_reads_original_bodies_and_keeps_page_counts_separate(tmp_path):
    state = tmp_path / "annual.sqlite"
    with closing(sqlite3.connect(state)) as db:
        Requests(db, None, "synthetic-frame", 20, False)
        db.execute("CREATE TABLE annual_frame(id TEXT PRIMARY KEY,frame_json BLOB NOT NULL)")
        db.execute("INSERT INTO annual_frame VALUES(?,?)", ("synthetic-frame", canonical(
            ["annual-exact-v1", [{"hostname": HOST, "year": 1999}]])))
        for attempt, body, url, status, truncated in [
            (1, b"0", request(narrow=True, count=True), 200, False),
            (2, canonical([FIELDS, capture("301"), capture("403"), capture(mime="application/pdf")]), request(), 200, False),
            (3, canonical([FIELDS, capture()]), request(), 403, False),
            (4, canonical([FIELDS, capture()]), request(), 200, True),
            (5, canonical([FIELDS, capture()]), request(), 200, False),
        ]:
            db.execute("INSERT INTO annual_attempt VALUES(?,?,?,?,?,?,?,?)", (attempt, "synthetic-frame", url,
                f"2026-12-11T00:00:0{attempt}+00:00", 1,
                canonical({"state": "received", "http_status": status, "truncated": truncated}).decode(),
                body, "0" * 64 if attempt == 5 else hashlib.sha256(body).hexdigest()))
        db.commit()
    before = sha(state)
    report = cdx_filter_audit.audit(state, started_after="2026-12-11T00:00:01Z", started_before="2026-12-11T00:00:04Z")
    assert sha(state) == before and report["ledger_kind"] == "annual"
    assert report["selection"]["selected_attempts"] == 3
    assert report["attempts"][0]["response_kind"] == "page_count"
    assert report["attempts"][0]["reported_pages"] == 0
    assert report["attempts"][0]["empty_cdx_response"] is None
    assert report["summary"]["empty_cdx_responses"] == 0
    assert report["attempts"][1]["target"] == {
        "hostname": HOST, "year": 1999, "basis": "retained_annual_request_url"}
    assert frequencies(report["summary"]["origin_status_mime"]) == {
        ("301", "text/html"): 1, ("403", "text/html"): 1, ("200", "application/pdf"): 1}
    incomplete = cdx_filter_audit.audit(state, attempt_ids=[4, 5])["attempts"]
    assert incomplete[0]["blockers"] == ["truncated_response"]
    assert incomplete[1]["blockers"] == ["body_digest_mismatch"]
    assert incomplete[1]["retained_rows"] is None


def test_missing_state_is_not_created_and_external_store_is_refused(tmp_path, ledger):
    missing = tmp_path / "missing.sqlite"
    with pytest.raises(FileNotFoundError):
        cdx_filter_audit.audit(missing, all_attempts=True)
    assert not missing.exists()
    state, _ = ledger
    with pytest.raises(ValueError, match="only a local"):
        cdx_filter_audit.audit(state, all_attempts=True, store="s3://not-a-local-store")


@pytest.mark.parametrize("live_wal", [False, True])
def test_wal_input_is_refused_without_source_sidecar_writes_or_lost_commits(ledger, tmp_path, capsys, live_wal):
    state, add = ledger
    add(1, canonical([FIELDS, capture()]))
    path = state / "capture-evidence.sqlite"
    writer = sqlite3.connect(path)
    try:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        if live_wal:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("INSERT INTO attempts SELECT 2,year,host,step,provider,url,started+1,state,receipt FROM attempts WHERE id=1")
            writer.commit()
            assert writer.execute("SELECT count(*) FROM attempts").fetchone()[0] == 2
            assert Path(str(path) + "-wal").stat().st_size > 0
        else:
            writer.close()
            writer = None
            assert not Path(str(path) + "-wal").exists()
            assert not Path(str(path) + "-shm").exists()
        before = tree_hashes(state)
        with pytest.raises(cdx_filter_audit.SnapshotRequired, match="consistent SQLite snapshot"):
            cdx_filter_audit.audit(state, all_attempts=True)
        out = tmp_path / "must-not-be-published.json"
        with pytest.raises(SystemExit) as rejected:
            cdx_filter_audit.main(["--state", str(state), "--all-attempts", "--out", str(out)])
        assert rejected.value.code == 2 and not out.exists()
        assert "journal_mode=DELETE on that snapshot only" in capsys.readouterr().err
        assert tree_hashes(state) == before

        # An independently created backup includes every committed WAL row.
        # Only the private backup is converted; the auditor never does this.
        snapshot = tmp_path / "consistent-snapshot.sqlite"
        with closing(sqlite3.connect(snapshot)) as destination:
            if writer is not None:
                writer.backup(destination)
            else:
                with closing(sqlite3.connect(path)) as source:
                    source.backup(destination)
            destination.execute("PRAGMA journal_mode=DELETE")
        accepted = cdx_filter_audit.audit(snapshot, store=state / "store", all_attempts=True)
        assert accepted["selection"]["selected_attempts"] == (2 if live_wal else 1)
        assert accepted["summary"]["body_verification_counts"] == {"verified": 2 if live_wal else 1}
    finally:
        if writer is not None:
            writer.close()


def test_annual_time_window_preserves_submillisecond_exclusive_boundaries(tmp_path):
    state = tmp_path / "annual-microseconds.sqlite"
    body = b"[]"
    with closing(sqlite3.connect(state)) as db:
        Requests(db, None, "fixture", 10, False)
        for attempt, fraction in ((1, "000100"), (2, "000400"), (3, "000399"), (4, "000099")):
            db.execute("INSERT INTO annual_attempt VALUES(?,?,?,?,?,?,?,?)", (
                attempt, "fixture", request(), f"2026-12-11T00:00:02.{fraction}+00:00", 1,
                canonical({"state": "received", "http_status": 200, "truncated": False}).decode(),
                body, hashlib.sha256(body).hexdigest()))
        db.commit()
    result = cdx_filter_audit.audit(state, started_after="2026-12-11T00:00:02.000100Z",
                                    started_before="2026-12-11T00:00:02.000400Z")
    assert [row["attempt_id"] for row in result["attempts"]] == [1, 3]
