import hashlib
import json

import pytest

from creeperman import source_candidates, source_intake
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, SCHEMA, resource


def import_files(frontier, *records, coverage="1996/2001"):
    # These fixtures exercise parser/feed behavior for intentionally relevant
    # originals. Missing-scope tests explicitly use coverage=None instead.
    scope = ({"temporalCoverage": coverage,
              "metadata_locator": "synthetic-fixture:source-intake:target-coverage"}
             if coverage is not None else {})
    raw = b"".join(canonical({**scope, **row}) for row in records)
    with frontier.db:
        frontier.import_document_bytes(raw, "file-descriptors", "https://catalog.example.org/files", "historical-web")
    return hashlib.sha256(raw).hexdigest()


def test_retained_files_become_tasks_without_qualification_or_state_changes(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    metadata_sha = import_files(f,
        {"url": "https://data.example.org/2000.cdxj.gz", "declared_sha256": "a" * 64, "size": 42},
        {"url": "https://data.example.org/web-archive.csv", "description": "Historical web archive"},
        {"url": "https://data.example.org/web-archive.jsonl", "description": "Historical web archive", "format": "observations"},
        {"url": "https://data.example.org/restricted.warc.gz", "access_hint": "restricted"})
    before = [tuple(row) for row in f.db.execute("SELECT * FROM source_candidates ORDER BY id")]
    result = source_intake.pending_sources(f)
    assert result["considered"] == 3 and result["blocked"] == []
    tasks = {row["url"]: row for row in result["tasks"]}
    cdx = tasks["https://data.example.org/2000.cdxj.gz"]
    assert cdx["format"] == "cdxj" and cdx["format_binding"] == "filename"
    assert cdx["checksums"] == {"sha256": "a" * 64} and cdx["expected_bytes"] == 42
    assert cdx["witness"]["source_sha256"] == metadata_sha
    assert cdx["source_url"] == cdx["url"] and cdx["origin_family"] == "historical-web"
    assert not any("year" in key or "qualified" in key for key in cdx)
    assert tasks["https://data.example.org/web-archive.csv"]["format_fallback"] is True
    assert tasks["https://data.example.org/web-archive.csv"]["format"] == "text"
    assert tasks["https://data.example.org/web-archive.jsonl"]["format_binding"] == "declared"
    assert source_intake.pending_sources(f) == result
    assert [tuple(row) for row in f.db.execute("SELECT * FROM source_candidates ORDER BY id")] == before
    assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    f.close()


def test_unsupported_package_does_not_hide_consumable_file(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    import_files(f,
        {"url": "https://data.example.org/web-archive.7z", "description": "Historical web archive"},
        {"url": "https://data.example.org/captures.warc.gz"})
    with f.db:
        f.db.execute("UPDATE source_candidates SET priority=100 WHERE url LIKE '%.7z'")
    result = source_intake.pending_sources(f, limit=1)
    assert result["considered"] == 2 and len(result["tasks"]) == 1
    assert result["tasks"][0]["format"] == "warc"
    assert result["blocked"][0]["reasons"] == ["parser_required"]
    assert f.db.execute("SELECT DISTINCT state FROM source_candidates").fetchall()[0][0] == "pending"
    f.close()


def test_invalid_claim_and_unretained_legacy_link_stay_visible(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    import_files(f, {"url": "https://data.example.org/bad.cdxj", "declared_sha256": "not-a-digest"})
    with f.db:
        f.observe("legacy-unbound", "local_document", resource("file_locator_hint", "legacy",
                  url="https://data.example.org/legacy.cdxj"), 0)
    result = source_intake.pending_sources(f)
    assert result["tasks"] == []
    assert {r["reasons"][0] for r in result["blocked"]} == {"invalid_descriptor", "retained_metadata_required"}
    f.close()


def test_manifest_preserves_only_supported_declared_parser(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    with pytest.raises(ValueError, match="unsupported source parser format"):
        import_files(f, {"url": "https://data.example.org/web-archive.zip", "format": "guessed-zip"})
    import_files(f, {"url": "https://data.example.org/web-archive.zip", "description": "web archive", "format": "usenet-zip"})
    task, = source_intake.pending_sources(f)["tasks"]
    assert task["format"] == "usenet-zip" and task["format_binding"] == "declared"
    f.close()


def test_native_ia_workflow_logs_are_retained_without_original_jobs(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    ident = "fixture-directory"
    f.init({"schema": SCHEMA, "seeds": [
        {"provider": "ia", "action": "detail", "key": ident, "family": "historical-directory"},
    ]})
    tool_log = f"logs/{ident}_scanning_2021-08-0215:01:48.log"
    published_log = f"logs/{ident}_access_1998-08-0215:01:48.log"
    book = "directory.txt"
    data = {"metadata": {"identifier": ident, "title": "Web directory", "date": "1998"},
            "files": [{"name": name, "format": fmt, "source": "original"}
                      for name, fmt in ((tool_log, "Log"), (published_log, "Log"), (book, "Text"))]}
    f.run(providers=["ia"], limit=1, interval=0,
          fetch=lambda _: (200, {"content-type": "application/json"}, json.dumps(data).encode()))
    candidate, = f.db.execute(source_candidates.WITNESSES + """
        WHERE json_extract(o.body, '$.file_name')=?""", (tool_log,)).fetchall()
    result = source_intake.pending_sources(f)
    assert {task["source_file_name"] for task in result["tasks"]} == {published_log, book}
    # Existing queued originals use the same resolver on claim and retrieval.
    decision = source_intake.candidate_admission(f.db, candidate["candidate_id"])
    assert decision["allowed"] is False and decision["reason"] == "ia_workflow_log_sidecar"
    f.close()


def test_generic_rdf_links_do_not_imply_dmoz_and_later_binding_takes_priority(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    url = "https://data.example.org/web-directory.rdf.gz"
    import_files(f, {"url": url, "description": "historical directory archive"})
    first, = source_intake.pending_sources(f)["tasks"]
    assert first["format"] == "text" and first["format_fallback"]
    # An actual parser declaration supersedes filename inference even though
    # the earlier metadata witness remains retained and pending.
    import_files(f, {"url": url, "description": "historical directory archive", "format": "dmoz-rdf"})
    bound, = source_intake.pending_sources(f)["tasks"]
    assert bound["format"] == "dmoz-rdf" and not bound["format_fallback"]
    assert f.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 2
    f.close()


@pytest.mark.parametrize("name", ["rows.jsonl", "archive.7z", "files.parquet.gz", "capture.warc.zst", "disk.iso.gz", "book.pdf.gz"])
def test_no_unsupported_container_or_structured_schema_is_guessed(name):
    assert source_intake.format_binding({}, "https://data.example.org/" + name) is None


@pytest.mark.parametrize("record, name, expected, binding", [
    ({}, "urls", "urls", "filename"),
    ({}, "urls.gz", "urls", "filename"),
    ({"file_name": "microforum's internet connection lite.iso"}, "download", "iso9660", "filename"),
    ({"format": "ISO Image"}, "download", "iso9660", "declared_alias"),
    ({"format": "Item CDX Index"}, "download", "cdx", "declared_alias"),
    ({"format": "JSON"}, "download", "json-metadata", "declared_alias"),
    ({}, "rfc2377_raw_metadata.json", "json-metadata", "filename"),
    ({}, "fixture-parquet.tar.gz", "archive-tar", "filename"),
    ({}, "fixture-auk.tar.gz", "archive-tar", "filename"),
    ({}, "table.parquet", "archive-parquet", "filename"),
])
def test_reported_blocker_formats_bind_capability_without_inferring_year(record, name, expected, binding):
    assert source_intake.format_binding(record, "https://data.example.org/1999/" + name) == {
        "format": expected, "format_binding": binding, "format_fallback": False}


def test_publisher_declaration_is_preserved_as_observation_not_rewritten(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    import_files(f, {"url": "https://data.example.org/web-archive.json", "description": "web archive",
                     "file_name": "rfc2377.json", "format": "JSON"})
    task, = source_intake.pending_sources(f)["tasks"]
    assert task["format"] == "json-metadata" and task["declared_format"] == "JSON"
    assert task["source_file_name"] == "rfc2377.json"
    witness = f.db.execute(source_candidates.WITNESSES + " WHERE w.candidate_id=?", (task["candidate_id"],)).fetchone()
    assert json.loads(witness["observation"])["format"] == "JSON"
    f.close()


def test_publisher_format_alias_precedes_an_older_text_fallback(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    url = "https://data.example.org/web-archive.txt"
    import_files(f, {"url": url, "description": "Historical web archive"})
    first, = source_intake.pending_sources(f)["tasks"]
    assert first["format"] == "text"
    import_files(f, {"url": url, "description": "Historical web archive", "format": " JSON "})
    current, = source_intake.pending_sources(f)["tasks"]
    assert current["format"] == "json-metadata" and current["declared_format"] == " JSON "
    assert f.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 2
    f.close()


@pytest.mark.parametrize("name, fmt", [("capture.cdx", "cdx"), ("capture.cdx.gz", "cdx"),
                                      ("capture.arc", "arc"), ("capture.arc.gz", "arc")])
def test_native_archive_filename_binds_parser_not_year(name, fmt):
    assert source_intake.format_binding({}, "https://data.example.org/1997/" + name) == {
        "format": fmt, "format_binding": "filename", "format_fallback": False}


def test_file_changefeed_drains_once_and_unknown_format_reopens_on_new_witness(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    package = {"url": "https://data.example.org/web-archive.bin", "description": "Historical web archive"}
    import_files(f, package, {"url": "https://data.example.org/captures.cdxj"})
    first = source_intake.change_batch(f, limit=1)
    assert first["available"] and first["more"] and len(first["candidate_ids"]) == 1
    second = source_intake.change_batch(f, after=first["through"], generation=first["generation"], limit=1)
    assert not second["more"] and not second["reset"]
    assert len(set(first["candidate_ids"] + second["candidate_ids"])) == 2
    idle = source_intake.change_batch(f, after=second["through"], generation=second["generation"])
    assert idle["candidate_ids"] == [] and idle["through"] == second["through"]
    blocked = source_intake.pending_sources(f)["blocked"]
    assert len(blocked) == 1 and blocked[0]["reasons"] == ["parser_required"]
    candidate = blocked[0]["candidate_id"]

    import_files(f, {**package, "format": "usenet-zip"})
    changed = source_intake.change_batch(f, after=second["through"], generation=second["generation"])
    assert changed["candidate_ids"] == [candidate] and changed["through"] > second["through"]
    description = source_intake.pending_sources(f, candidate_ids=changed["candidate_ids"])
    assert description["considered"] == 1 and description["blocked"] == []
    assert description["tasks"][0]["format"] == "usenet-zip"
    assert f.db.execute("SELECT count(*) FROM source_file_changes").fetchone()[0] == 2

    import_files(f, {**package, "format": "usenet-zip"})
    assert source_intake.change_batch(f, after=changed["through"], generation=changed["generation"])["candidate_ids"] == []
    assert f.db.execute("SELECT state FROM source_candidates WHERE id=?", (candidate,)).fetchone()[0] == "pending"
    f.close()


def test_file_changefeed_includes_withdrawal_reclassification_priority_and_deletion(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    import_files(f, {"url": "https://data.example.org/captures.cdxj"})
    current = source_intake.change_batch(f)
    candidate, = current["candidate_ids"]

    def advance():
        nonlocal current
        current = source_intake.change_batch(f, after=current["through"], generation=current["generation"])
        assert current["candidate_ids"] == [candidate]

    source_candidates.set_disposition(f, candidate, "deferred", "source access review")
    advance()
    assert source_intake.pending_sources(f, candidate_ids=[candidate])["considered"] == 0
    source_candidates.set_disposition(f, candidate, "pending", "access confirmed")
    advance()
    with f.db:
        f.db.execute("UPDATE source_candidates SET priority=priority+1 WHERE id=?", (candidate,))
    advance()
    with f.db:
        f.db.execute("UPDATE source_candidates SET kind='directory_page' WHERE id=?", (candidate,))
    advance()
    assert source_intake.pending_sources(f, candidate_ids=[candidate])["considered"] == 0
    with f.db:
        f.db.execute("UPDATE source_candidates SET kind='archive_index' WHERE id=?", (candidate,))
    advance()
    with f.db:
        f.db.execute("UPDATE source_candidates SET state=state,priority=priority WHERE id=?", (candidate,))
    assert source_intake.change_batch(f, after=current["through"], generation=current["generation"])["candidate_ids"] == []
    with f.db:
        f.db.execute("DELETE FROM source_candidates WHERE id=?", (candidate,))
    advance()
    assert source_intake.pending_sources(f, candidate_ids=current["candidate_ids"])["considered"] == 0
    f.close()


def test_file_feed_upgrade_seeds_existing_objects_without_changing_review_states(tmp_path):
    path = tmp_path / "source.sqlite"
    f = Frontier(path)
    import_files(f, {"url": "https://data.example.org/ready.cdxj"},
                 {"url": "https://data.example.org/restricted.warc", "access_hint": "restricted"})
    with f.db:
        f.import_document_bytes(b'<a href="https://listing.example.org/web-directory/">web directory</a>',
                                "html", "https://catalog.example.org/directory", "web-directory")
    before = [tuple(row) for row in f.db.execute("SELECT * FROM source_candidates ORDER BY id")]
    old_generation = source_intake.change_batch(f)["generation"]
    with f.db:
        for name in ("insert", "update", "delete", "witness"):
            f.db.execute("DROP TRIGGER source_file_" + name)
        f.db.execute("DROP TABLE source_file_changes")
        f.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.FILE_FEED_KEY,))
    assert not source_intake.change_batch(f)["available"]
    f.close()

    f = Frontier(path)
    seeded = source_intake.change_batch(f, generation=old_generation)
    assert seeded["reset"] and seeded["reset_reason"] == "generation_changed"
    assert len(seeded["candidate_ids"]) == 2
    assert [tuple(row) for row in f.db.execute("SELECT * FROM source_candidates ORDER BY id")] == before
    f.close()

    f = Frontier(path)
    idle = source_intake.change_batch(f, after=seeded["through"], generation=seeded["generation"])
    assert idle["candidate_ids"] == [] and idle["high_watermark"] == seeded["high_watermark"]
    f.close()


def test_feed_generation_switch_and_sequence_rewind_replay_current_objects(tmp_path):
    first = Frontier(tmp_path / "first.sqlite")
    second = Frontier(tmp_path / "second.sqlite")
    import_files(first, {"url": "https://data.example.org/first.cdxj"})
    import_files(second, {"url": "https://data.example.org/second.cdxj"})
    saved = source_intake.change_batch(first)
    changed = source_intake.change_batch(second, after=saved["through"], generation=saved["generation"])
    assert changed["reset"] and changed["reset_reason"] == "generation_changed" and changed["after"] == 0
    assert len(changed["candidate_ids"]) == 1
    restored = source_intake.change_batch(second, after=changed["high_watermark"] + 10, generation=changed["generation"])
    assert restored["reset"] and restored["reset_reason"] == "sequence_rewind"
    assert restored["candidate_ids"] == changed["candidate_ids"]
    assert not second.db.in_transaction
    first.close()
    second.close()


def test_incremental_description_looks_up_only_requested_ids_and_idle_does_no_scan(tmp_path, monkeypatch):
    f = Frontier(tmp_path / "source.sqlite")
    import_files(f, *({"url": f"https://data.example.org/{number}.cdxj"} for number in range(20)))
    candidates = source_intake.change_batch(f)["candidate_ids"]
    selected = candidates[-1]
    seen = []
    original = source_intake._task

    def describe(db, candidate, witness, **options):
        seen.append(candidate["id"])
        return original(db, candidate, witness, **options)

    monkeypatch.setattr(source_intake, "_task", describe)
    result = source_intake.pending_sources(f, candidate_ids=[selected, selected, "deleted-object"])
    assert result["considered"] == 1 and seen == [selected]
    assert result["tasks"][0]["candidate_id"] == selected
    traced = []
    f.db.set_trace_callback(traced.append)
    assert source_intake.pending_sources(f, candidate_ids=[]) == {"tasks": [], "blocked": [], "considered": 0}
    f.db.set_trace_callback(None)
    assert traced == []
    f.close()
