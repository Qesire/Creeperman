from contextlib import closing
import hashlib
import json
import os
import sqlite3
import stat
from types import SimpleNamespace

import pytest

from creeperman import pipeline_metrics, source_candidates, source_payloads, source_storage
from creeperman.source_frontier import Frontier, SCHEMA, resource
from creeperman.source_pages import PageFrontier
from creeperman.source_queue import readonly


# These are the relevant inline table shapes from the deployed 862ec1b ledger.
# No git executable or historical checkout is required to run migration tests.
LEGACY = """
CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE resources(id TEXT PRIMARY KEY,body TEXT NOT NULL,rank INTEGER NOT NULL);
CREATE TABLE observations(parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,
 body TEXT NOT NULL,PRIMARY KEY(parent,resource_id,locator));
CREATE TABLE edges(parent TEXT NOT NULL,child TEXT NOT NULL,relation TEXT NOT NULL,PRIMARY KEY(parent,child,relation));
CREATE INDEX source_edges_child ON edges(child,parent);
CREATE TABLE bodies(sha TEXT PRIMARY KEY,bytes BLOB NOT NULL);
CREATE TABLE attempts(task_id TEXT PRIMARY KEY,started TEXT NOT NULL,ended TEXT,status TEXT NOT NULL,
 http_status INTEGER,url TEXT NOT NULL,sha TEXT,headers TEXT,error TEXT,family TEXT NOT NULL,provider TEXT NOT NULL);
CREATE TABLE documents(id TEXT PRIMARY KEY,sha TEXT NOT NULL,source_url TEXT NOT NULL,format TEXT NOT NULL);
"""


def legacy_ledger(path):
    with closing(sqlite3.connect(path)) as db:
        db.executescript(LEGACY)
    with closing(Frontier(path)) as f:
        assert not f.compact_metadata
        with f.db:
            raw = b"\x00retained original\xff"
            sha = f.put_body(raw)
            f.db.execute("INSERT INTO documents VALUES(?,?,?,?)", ("old-doc", sha, "https://data.example.org/listing", "html"))
            f.db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                ("old-http", "2026-12-03T00:00:00+00:00", "2026-12-03T00:00:01+00:00", "http_error", 404,
                 "https://example.org/missing", sha, '{"content-type":"application/octet-stream"}', None, "fixture", "ia"))
            record = resource("file_locator_hint", "one", url="https://data.example.org/1998.cdxj", description="retained original")
            f.observe("old-doc", "local_document", record, 0)
            f.observe("old-doc", "local_document", record, 1)
            f.observe("other-parent", "local_document", {**record, "description": "independent witness"}, 0)
            cid = f.db.execute("SELECT id FROM source_candidates").fetchone()[0]
        source_candidates.set_disposition(f, cid, "deferred", "review retained provenance")
        return source_storage.logical_fingerprints(f.db)


def test_862_inline_ledger_compacts_without_changing_receipts_or_witnesses(tmp_path):
    path = tmp_path / "source.sqlite"
    original = legacy_ledger(path)
    result = source_storage.compact(path, batch_size=1, vacuum=True)
    assert result["receipt"]["verified"] and result["vacuum_completed"]
    assert result["receipt"]["logical_fingerprints"] == original
    with closing(readonly(path)) as db:
        assert source_storage.logical_fingerprints(db) == original
        assert db.execute("SELECT type FROM sqlite_schema WHERE name='observations'").fetchone()[0] == "view"
        # Plain SQLite readers need no custom function to read the old contract.
        assert db.execute("SELECT count(*) FROM observations").fetchone()[0] == 3
        assert db.execute("SELECT count(*) FROM resources").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM source_metadata_payloads").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 3
        assert db.execute("SELECT state FROM source_candidates").fetchone()[0] == "deferred"
    with closing(Frontier(path)) as f:
        assert f.compact_metadata
        assert f.summary()["resource_kinds"] == {"file_locator_hint": 1}
        f.export(tmp_path / "export")
        assert len((tmp_path / "export" / "observations.jsonl").read_bytes().splitlines()) == 3
    assert source_storage.compact(path, vacuum=True)["already_compact"]


@pytest.mark.parametrize("failure", ["copy", "verify"])
def test_compaction_failure_rolls_back_to_readable_inline_ledger(tmp_path, monkeypatch, failure):
    path = tmp_path / "source.sqlite"
    original = legacy_ledger(path)
    fingerprint = source_storage.logical_fingerprints
    calls = 0

    def altered(db):
        nonlocal calls
        calls += 1
        result = fingerprint(db)
        if calls == 2:
            result["observations"] = {"rows": 0, "sha256": "bad-fixture"}
        return result

    def interrupt(_):
        raise RuntimeError("fixture interrupted compaction")

    if failure == "verify":
        monkeypatch.setattr(source_storage, "logical_fingerprints", altered)
    with pytest.raises((RuntimeError, ValueError), match="fixture interrupted|changed logical"):
        source_storage.compact(path, batch_size=1, progress=interrupt if failure == "copy" else None)
    with closing(readonly(path)) as db:
        assert fingerprint(db) == original
        assert db.execute("SELECT type FROM sqlite_schema WHERE name='observations'").fetchone()[0] == "table"
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_metadata_payloads'").fetchone()
    monkeypatch.setattr(source_storage, "logical_fingerprints", fingerprint)
    assert source_storage.compact(path)["receipt"]["verified"]


def test_compaction_checks_measured_disk_requirement_before_copy(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    original = legacy_ledger(path)
    monkeypatch.setattr(source_storage.shutil, "disk_usage", lambda _: SimpleNamespace(total=1, used=1, free=0))
    with pytest.raises(OSError, match="required_extra_bytes"):
        source_storage.compact(path, vacuum=True)
    with closing(readonly(path)) as db:
        assert source_storage.logical_fingerprints(db) == original
        assert not source_payloads.compact_enabled(db)


def test_compaction_optional_backup_keeps_the_original_schema_and_refuses_overwrite(tmp_path, monkeypatch):
    path, backup = tmp_path / "source.sqlite", tmp_path / "before.sqlite"
    original = legacy_ledger(path)
    flush = source_storage.os.fsync
    flushed = []
    def writable_flush(fd):
        # Model Windows' write-access requirement on every platform. A zero
        # byte write checks access without changing the SQLite backup bytes.
        mode = os.fstat(fd).st_mode
        if stat.S_ISREG(mode):
            os.write(fd, b"")
        flush(fd)
        flushed.append(stat.S_IFMT(mode))
    monkeypatch.setattr(source_storage.os, "fsync", writable_flush)
    result = source_storage.compact(path, backup=backup)
    assert stat.S_IFREG in flushed
    if os.name != "nt":
        assert stat.S_IFDIR in flushed
    assert result["backup"] == str(backup)
    with closing(readonly(backup)) as db:
        assert not source_payloads.compact_enabled(db)
        assert source_storage.logical_fingerprints(db) == original
    content = backup.read_bytes()
    with pytest.raises(FileExistsError):
        source_storage.compact(path, backup=backup)
    assert backup.read_bytes() == content


def test_compact_views_keep_legacy_sql_updates_and_independent_observations(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        record = resource("file_locator_hint", "capture", url="https://data.example.org/capture.cdxj", description="one")
        with f.db:
            f.observe_many("a", "local_document", [(0, record), (1, record)])
            f.observe_many("b", "local_document", [(0, {**record, "description": "two"})])
        assert f.db.execute("SELECT count(*) FROM source_metadata_payloads").fetchone()[0] == 2
        with f.db:
            f.db.execute("UPDATE observations SET body=json_set(body,'$.fixture_enrichment',1) WHERE parent='a'")
            f.db.execute("UPDATE resources SET body=json_set(body,'$.fixture_enrichment',2)")
        assert f.db.execute("SELECT count(*) FROM observations WHERE json_extract(body,'$.fixture_enrichment')=1").fetchone()[0] == 2
        assert json.loads(f.db.execute("SELECT body FROM resources").fetchone()[0])["fixture_enrichment"] == 2
        assert f.summary()["resource_kinds"] == {"file_locator_hint": 1}


def test_catalog_batch_avoids_per_attachment_queries_and_counts_actual_progress(tmp_path):
    query_counts = {}
    for attachments in (10, 500, 1000):
        with closing(Frontier(tmp_path / f"source-{attachments}.sqlite")) as f:
            f.init({"schema": SCHEMA, "seeds": [{"family": "fixture", "provider": "ia", "action": "detail", "key": "fixture"}]})
            files = [{"name": f"image-{i}.jpg"} for i in range(attachments)] + [{"name": "captures.cdxj"}]
            raw = json.dumps({"metadata": {"identifier": "fixture", "title": "Historical web archive"}, "files": files}).encode()
            selects = []
            f.db.set_trace_callback(lambda sql: selects.append(sql) if sql.lstrip().startswith("SELECT") else None)
            result = f.run(providers=["ia"], limit=1, interval=0, fetch=lambda _: (200, {}, raw), summarize=False)
            f.db.set_trace_callback(None)
            assert result["parsed_this_run"] == 1
            query_counts[attachments] = len(selects)
            assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == attachments + 2
            assert f.db.execute("SELECT count(*) FROM discovery_nodes WHERE kind='artifact'").fetchone()[0] == 1
            metric = json.loads(f.db.execute("SELECT counters FROM pipeline_metric_events WHERE stage='discover'").fetchone()[0])
            assert metric["requests"] == 1 and metric["received_bytes"] == len(raw)
            assert metric["sources_discovered"] == 2 and metric["observation_records"] == attachments + 2
            assert f.db.execute("SELECT bytes FROM bodies").fetchone()[0] == raw
    # Additional attachments inside the same bounded batch cost no queries.
    # Crossing into a second batch may add constant bookkeeping, not hundreds
    # of per-attachment lookups. Fixed startup/migration reads cancel out.
    assert query_counts[500] == query_counts[10]
    assert 0 <= query_counts[1000] - query_counts[500] <= 4


def test_document_reimport_does_no_rescan_and_metrics_rollback_with_parse(tmp_path, monkeypatch):
    from creeperman import source_frontier
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        raw = b'<a href="https://data.example.org/capture.cdxj">CDX</a>'
        url = "https://library.example.org/listing"
        with f.db:
            doc = f.import_document_bytes(raw, "html", url, "fixture")
        original = f.db.execute("SELECT count(*) FROM source_metadata_payloads").fetchone()[0]
        monkeypatch.setattr(source_frontier, "document_links", lambda *args: (_ for _ in ()).throw(AssertionError("reparsed completed document")))
        with f.db:
            assert f.import_document_bytes(raw, "html", url, "fixture") == doc
            f.db.execute("DELETE FROM bodies WHERE sha=?", (hashlib.sha256(raw).hexdigest(),))
            assert f.import_document_bytes(raw, "html", url, "fixture") == doc
        assert f.db.execute("SELECT bytes FROM bodies").fetchone()[0] == raw
        assert f.db.execute("SELECT count(*) FROM source_metadata_payloads").fetchone()[0] == original
        assert f.db.execute("SELECT count(*) FROM pipeline_metric_events WHERE stage='parse'").fetchone()[0] == 1
        with pytest.raises(ValueError):
            with f.db:
                f.import_document_bytes(b'{"url":"https://data.example.org/other.cdxj"}\nnot-json',
                                        "file-descriptors", "https://library.example.org/broken", "fixture")
        assert f.db.execute("SELECT count(*) FROM pipeline_metric_events WHERE stage='parse'").fetchone()[0] == 1
        assert f.db.execute("SELECT count(*) FROM source_document_parses").fetchone()[0] == 1


def test_page_download_and_parse_metrics_follow_distinct_receipts(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        page = PageFrontier(f)
        raw = b'<a href="https://data.example.org/capture.cdxj">CDX</a>'
        result = page.fetch_one("https://library.example.org/listing", "fixture", "page",
                                lambda _: (200, {"content-type": "text/html"}, raw), 0, lambda _: None)
        assert result[0] == "received"
        with f.db:
            f.import_document_bytes(raw, "html", "https://library.example.org/listing", "fixture")
        rows = {row["stage"]: json.loads(row["counters"]) for row in f.db.execute("SELECT stage,counters FROM pipeline_metric_events")}
        assert rows["download"]["downloaded_sources"] == 1 and rows["download"]["received_bytes"] == len(raw)
        assert rows["parse"]["parsed_sources"] == 1 and rows["parse"]["observation_records"] == 1
        assert "net_host_years" not in rows["parse"]
