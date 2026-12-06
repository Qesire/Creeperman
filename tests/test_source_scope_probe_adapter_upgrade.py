"""Reader upgrades retry only affected, unfinished scope decisions once."""
from contextlib import closing
import io
import json
import time

import pytest

from creeperman import source_scope_probe as probe
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_intake import candidate_admission, change_batch
from creeperman.source_queue import SourceQueue
from test_source_pdf_context import text_pdf
from test_source_queue import delivery
from test_source_scope_probe import CDX, descriptor, gate_for, run_probe


def edition_bytes(fmt, *, dated=True):
    lines = ["Internet Directory", "1998 edition" if dated else "Introduction",
             "A directory of web sites", "http://entry.example.org/"]
    if fmt == "pdf":
        return text_pdf([lines])
    pycdlib = pytest.importorskip("pycdlib")
    readme = "\n".join(lines).encode()
    iso = pycdlib.PyCdlib()
    iso.new(interchange_level=3)
    iso.add_fp(io.BytesIO(readme), len(readme), iso_path="/README.TXT;1")
    output = io.BytesIO()
    iso.write_fp(output)
    iso.close()
    return output.getvalue()


def legacy_attempt(frontier, candidate, *, state, reason):
    """Install the original v1 row and exhausted feed cursor, not new content."""
    decision = candidate_admission(frontier.db, candidate)
    assert decision["reason"] == "target_coverage_unknown"
    task = decision["task"]
    identity = probe._digest([probe.REVISION, task["acquisition_key"]])
    probe.initialize(frontier.db)
    batch = change_batch(frontier)
    receipt = canonical({"reason": reason, "format": task["format"], "qualified_new_eed": None}).decode()
    now = time.time()
    with frontier.db:
        frontier.db.execute("INSERT INTO source_scope_probes VALUES(?,?,?,?,?,?,?,?,?)",
            (identity, candidate, task["acquisition_key"], canonical(task).decode(), state, now, receipt, now, now))
        frontier.db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)",
            (probe.REVISION + ":files:" + probe._digest(None),
             canonical({"generation": batch["generation"], "after": batch["through"]}).decode()))
    return identity, receipt


@pytest.mark.parametrize("fmt,extension", [("pdf", "pdf"), ("iso9660", "iso")])
@pytest.mark.parametrize("old_state", ["failed", "unresolved"])
def test_legacy_pdf_iso_terminal_attempt_retries_once_with_current_adapter(tmp_path, fmt, extension, old_state):
    raw = edition_bytes(fmt)
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="directory." + extension, title="Internet directory")
        old_id, old_receipt = legacy_attempt(frontier, cid, state=old_state, reason="old_reader_failure")
        calls = []
        result = run_probe(frontier, path, tmp_path, raw, calls=calls)
        assert result["planned"] == result["qualified"] == 1
        rows = {row["id"]: dict(row) for row in frontier.db.execute("SELECT * FROM source_scope_probes")}
        assert len(rows) == 2 and rows[old_id]["state"] == old_state
        assert rows[old_id]["receipt"] == old_receipt
        new, = [row for identity, row in rows.items() if identity != old_id]
        receipt = json.loads(new["receipt"])
        assert new["state"] == "qualified" and receipt["adapter_revision"] == probe.ADAPTER_REVISIONS[fmt]
        assert receipt["content_inspected"] is True and receipt["qualified_new_eed"] is None
        fetched = len(calls)
        for _ in range(2):
            again = run_probe(frontier, path, tmp_path, raw, calls=calls)
            assert again["planned"] == again["attempted"] == 0
        assert len(calls) == fetched
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))


def test_upgraded_pdf_still_without_edition_finishes_once_without_hot_loop(tmp_path):
    raw = edition_bytes("pdf", dated=False)
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="directory.pdf", title="Internet directory")
        old_id, _ = legacy_attempt(frontier, cid, state="unresolved", reason="probe_parser_error:ValueError:invalid seek")
        calls = []
        result = run_probe(frontier, path, tmp_path, raw, calls=calls)
        assert result["planned"] == result["finished"] == 1 and result["qualified"] == 0
        row = frontier.db.execute("SELECT * FROM source_scope_probes WHERE id!=?", (old_id,)).fetchone()
        assert row["state"] == "unresolved"
        assert json.loads(row["receipt"])["reason"] == "bounded_inspection_inconclusive"
        assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
        fetched = len(calls)
        assert run_probe(frontier, path, tmp_path, raw, calls=calls)["attempted"] == 0
        assert len(calls) == fetched


@pytest.mark.parametrize("fmt,extension", [("pdf", "pdf"), ("iso9660", "iso")])
@pytest.mark.parametrize("consumed", [False, True])
def test_qualified_and_consumed_legacy_sources_keep_receipt_without_replay(tmp_path, monkeypatch, fmt, extension, consumed):
    raw = edition_bytes(fmt)
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "queue", path)) as queue:
        descriptor(frontier, raw, name="directory." + extension, title="Internet directory")
        calls = []
        with monkeypatch.context() as legacy:
            legacy.setattr(probe, "ADAPTER_REVISIONS", {})
            assert run_probe(frontier, path, tmp_path, raw, calls=calls)["qualified"] == 1
        before = [dict(row) for row in frontier.db.execute("SELECT * FROM source_scope_probes")]
        if consumed:
            assert queue.intake()["enqueued"] == 1
            item, = queue.claim("fixture-worker", 1, [fmt], "consume")["items"]
            manifest, cache, _ = delivery(queue, item, "fixture-worker", raw)
            assert queue.complete("fixture-worker", item["token"], manifest, cache)["status"] == "committed"
        fetched = len(calls)
        upgraded = run_probe(frontier, path, tmp_path, raw, calls=calls)
        assert upgraded["planned"] == upgraded["attempted"] == 0
        assert len(calls) == fetched
        assert [dict(row) for row in frontier.db.execute("SELECT * FROM source_scope_probes")] == before


@pytest.mark.parametrize("name", ["archive.cdxj", "archive.warc"])
def test_unaffected_format_negative_identity_and_receipt_remain_unchanged(tmp_path, name):
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX, name=name)
        old_id, old_receipt = legacy_attempt(frontier, cid, state="unresolved", reason="bounded_inspection_inconclusive")
        calls = []
        result = run_probe(frontier, path, tmp_path, CDX, calls=calls)
        assert result["planned"] == result["attempted"] == 0 and calls == []
        row, = list(frontier.db.execute("SELECT * FROM source_scope_probes"))
        assert row["id"] == old_id and row["receipt"] == old_receipt and row["state"] == "unresolved"


@pytest.mark.parametrize("legacy", [False, True])
def test_unsupported_csv_is_uninspected_without_schema_claim_or_http(tmp_path, legacy):
    path = tmp_path / "frontier.sqlite"
    raw = b"url,capture_date\nhttp://example.org/,1998-01-01\n"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="archive.csv")
        old_id = None
        if legacy:
            old_id, _ = legacy_attempt(frontier, cid, state="unresolved", reason="probe_format_requires_declared_temporal_schema")
        calls = []
        result = run_probe(frontier, path, tmp_path, raw, calls=calls)
        assert result["unsupported"] == 1
        assert result["planned"] == result["attempted"] == result["http_attempted"] == 0 and calls == []
        row, = list(frontier.db.execute("SELECT * FROM source_scope_probes"))
        receipt = json.loads(row["receipt"])
        assert row["state"] == "unsupported" and receipt["content_inspected"] is False
        assert receipt["reason"] == "probe_adapter_unavailable"
        if legacy:
            assert row["id"] == old_id
            assert receipt["previous_reason"] == "probe_format_requires_declared_temporal_schema"
        assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
        assert run_probe(frontier, path, tmp_path, raw, calls=calls)["unsupported"] == 0
        assert calls == []


def test_pdf_third_page_edition_uses_existing_byte_and_http_budget(tmp_path):
    raw = text_pdf([["Internet Directory", "Cover and contents"], ["Preface", "About this directory"],
                    ["Internet Directory", "1998 edition", "A directory of web sites"],
                    ["First directory entry", "http://entry.example.org/"]])
    path = tmp_path / "frontier.sqlite"
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, raw, name="directory.pdf", title="Internet directory")
        result = run_probe(frontier, path, tmp_path, raw, byte_limit=len(raw), request_limit=2)
        assert result["qualified"] == 1 and result["http_attempted"] <= 2
        row, = list(frontier.db.execute("SELECT * FROM source_scope_probes"))
        receipt = json.loads(row["receipt"])
        assert receipt["evidence"]["locator"] == "pdf-page:3"
        assert receipt["diagnostics"] == {"pdf_pages": 4, "pdf_pages_inspected": 3}
        assert receipt["range_receipt"]["bytes"] <= len(raw)
        assert receipt["content_inspected"] is True
        assert candidate_admission(frontier.db, cid)["target_years"] == [1998]
        assert not list((tmp_path / "ranges").rglob("range.sqlite"))


@pytest.mark.parametrize("status", [200, 403, 503])
def test_http_response_before_any_read_is_not_content_inspection(tmp_path, status):
    path = tmp_path / "frontier.sqlite"
    now = [time.time()]
    with closing(Frontier(path)) as frontier:
        cid = descriptor(frontier, CDX)
        result = probe.tick(frontier, gate=gate_for(frontier, path, now), clock=lambda: now[0],
            cache_root=tmp_path / "ranges", transport=lambda *args: (status, {"etag": '"fixture-v1"'}, b"error body"))
        assert result["attempted"] == 1 and result["qualified"] == 0
        row, = list(frontier.db.execute("SELECT * FROM source_scope_probes"))
        assert json.loads(row["receipt"])["content_inspected"] is False
        assert candidate_admission(frontier.db, cid)["reason"] == "target_coverage_unknown"
