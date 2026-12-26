"""A parser failure must not strand a worker or change an immutable report."""
import errno
from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, ROBOTS, source
from d140_support import lose_once, responses
from test_d140_direct import server
from creeperman import source_stream_parser
from creeperman.d140 import direct
from creeperman.d140.common import database, fingerprint, uid


@pytest.mark.parametrize("fmt,raw,reason", [
    ("json-metadata", b'{"title":"malformed"', "invalid_input_ValueError"),
    ("tei", b"<TEI>unfinished", "invalid_source_xml"),
    ("tei", b'<?xml version="1.0" encoding="made-up"?><TEI/>', "invalid_source_xml"),
])
def test_invalid_stream_releases_slot_with_actual_cost(tmp_path, fmt, raw, reason):
    f = Documents(tmp_path)
    f.submit(source(fmt))
    result = f.collect(raw)
    assert (result["state"], result["reason"], result["accepted"]) == ("blocked", reason, [])
    assert (result["cost"]["requests"], result["cost"]["bytes"]) == (2, len(raw))
    assert f.box.journal()[0] is None
    f.submit(source("text", source_id="fixture:other"))
    assert f.collect(b"See https://example.org/\n")["state"] == "complete"


@pytest.mark.parametrize("stage", ["download", "parse"])
def test_stream_disk_full_remains_retryable(tmp_path, monkeypatch, stage):
    f = Documents(tmp_path)
    f.submit(source("text"))

    def full(*args, **kwargs):
        raise OSError(errno.ENOSPC, "full")

    if stage == "parse":
        monkeypatch.setattr(source_stream_parser, "parse_stream_to_file", full)
    else:
        original = Path.open

        def filling(path, *args, **kwargs):
            stream = original(path, *args, **kwargs)
            if path.parent == f.box.scratch and path.suffix == ".part" and stream.writable():
                stream.write = full
            return stream

        monkeypatch.setattr(Path, "open", filling)
    result = f.collect(b"See https://example.org/\n")
    assert (result["state"], result["reason"], result["accepted"]) == ("retry", "space_pressure", [])
    assert result["cost"]["unknown"] is (stage == "download")
    assert f.box.journal()[0] is None


@pytest.mark.parametrize("push", [False, True])
def test_restart_replays_legacy_parser_failure_once_without_redownload(tmp_path, monkeypatch, push):
    f = Documents(tmp_path)
    f.submit(source("tei"))
    raw = b"<TEI>unfinished"
    worker = f.restart(opener=responses(ROBOTS, (200, {}, raw)))
    with monkeypatch.context() as patch:
        original = f.box.prepare_report
        patch.setattr(f.box, "prepare_report", lambda lease, outcome, reason, cost:
                      original(lease, "failed", "ParseError", cost))
        patch.setattr(worker, "_send", lambda report: report)
        legacy = worker.tick()
    assert f.box.journal()[:2] == ("REPORT", legacy)
    for change in [dict(grant_id=uid()), dict(batches=[{}]), dict(next_cursor=2),
                   dict(eof=True), dict(reason="malformed"), dict(cost=dict(legacy["cost"], requests=0)),
                   dict(cost=dict(legacy["cost"], last_status=503)), dict(cost=dict(legacy["cost"], unknown=True))]:
        with pytest.raises(ValueError):
            f.central.report_batch("w", {**legacy, **change})

    def offline(*args, **kwargs):
        pytest.fail("reopened source while replaying a report")

    intake = direct.Intake(f.central, tmp_path / "spool", nodes=["w"], reserve=0)
    with server(f, intake if push else None) as client:
        calls = lose_once(monkeypatch, client, "submit_batch" if push else "report_batch")
        for lost in (True, False):
            worker = f.restart(opener=offline)
            worker.frontier, worker.push = client, push
            if lost:
                with pytest.raises(ConnectionError):
                    worker.tick()
                assert f.box.journal()[:2] == ("REPORT", legacy)
                intake.account("w")
            else:
                assert worker.tick()["accepted"] == []
        assert len(calls) == 2
    assert f.box.journal()[0] is None
    with database(f.central.path) as db:
        assert db.execute("SELECT state FROM tasks").fetchone()[0] == "BLOCKED"
        assert tuple(db.execute("SELECT outcome, requests, bytes, report_hash FROM attempts").fetchone()) == (
            "blocked", 2, len(raw), fingerprint({k: v for k, v in legacy.items() if k != "request_id"}))
        if push:
            assert db.execute("SELECT fingerprint FROM direct_reports").fetchone()[0] == fingerprint(legacy)
    with pytest.raises(ValueError, match="already reported differently"):
        f.central.report_batch("w", dict(legacy, request_id=uid(), reason="ValueError"))
