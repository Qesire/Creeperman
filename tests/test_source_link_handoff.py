"""Recorded-format-shaped isolated originals; no production requests or EED."""
import hashlib
import json
from pathlib import Path

import pytest

from creeperman import source_candidates, source_intake
from creeperman.core import canonical
from creeperman.source_execution import parse_to_file
from creeperman.source_frontier import Frontier, spec
from creeperman.source_link_handoff import SourceLinkHandoff
from creeperman.source_queue import SourceQueue


def item(tmp_path, raw, *, fmt="text", **extra):
    original, output = tmp_path / "original", tmp_path / "parser.jsonl"
    original.write_bytes(raw)
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    task = {"schema": "source-execution-v1", "acquisition": "remote", "source_id": "fixture-source",
            "source_url": "https://source.example.org/web-archive-list.txt", "origin_family": "fixture-sources",
            "format": fmt, **extra}
    manifest = parse_to_file({**task, "input": ref}, original, output)
    return {"job": "fixture-job", "task": task, "manifest": manifest, "worker": "fixture-worker",
            "raw_cache": {**ref, "worker": "fixture-worker", "path": str(original)}, "result_path": output}


def finish(handoff, entry, *, quantum=2):
    while True:
        result = handoff.consume(entry, max_records=quantum)
        if result["complete"]:
            return result


def test_remote_source_links_reach_intake_with_original_and_parser_provenance(tmp_path):
    # A remote plaintext finding aid can name an actual dated index, but the
    # text's title and path do not establish dates for its referenced websites.
    entry = item(tmp_path, b"Contact https://example.org/contact\n"
                          b"1997 web archive index https://data.example.org/captures.cdxj\n"
                          b"Related dataset 10.1234/example\n")
    frontier = Frontier(tmp_path / "frontier.sqlite")
    handoff = SourceLinkHandoff(frontier)
    receipt = finish(handoff, entry, quantum=1)
    assert receipt["source_links"] == 3 and receipt["staged_links"] == receipt["published_links"] == 2
    assert receipt["new_candidates"] == receipt["new_catalog_tasks"] == 1
    discovered = source_intake.pending_sources(frontier)
    assert discovered["tasks"] == []
    assert discovered["blocked"][0]["reasons"] == ["target_coverage_unknown"]
    # Keep and inspect the verified link provenance before a separate metadata
    # witness supplies the child's own coverage. A year in its parent's prose
    # must not grant original acquisition.
    child = source_intake.candidate_admission(frontier.db,
        discovered["blocked"][0]["candidate_id"])["task"]
    assert child["url"] == "https://data.example.org/captures.cdxj" and child["format"] == "cdxj"
    assert child["origin_family"] == "fixture-sources"
    proof = child["metadata_witness"]
    assert proof["metadata_kind"] == "verified_source_parser_link"
    assert proof["source_original"] == {**entry["manifest"]["input"], "location": entry["raw_cache"]}
    assert proof["parser_result"]["sha256"] == entry["manifest"]["result"]["sha256"]
    assert proof["parser_result"]["record_line"] == 4  # observations and links retain separate rows
    assert proof["source_url"] == entry["task"]["source_url"]
    assert not frontier.db.execute("SELECT 1 FROM bodies WHERE sha=?", (proof["source_sha256"],)).fetchone()
    assert "observed_year" not in child and "edition_year" not in child
    assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    with frontier.db:
        frontier.import_document_bytes(canonical({"url": child["url"], "temporalCoverage": "1997/1999",
            "metadata_locator": "synthetic-fixture:capture-index:coverage"}), "file-descriptors",
            "https://metadata.example.org/capture-index", "fixture-sources")
    child, = source_intake.pending_sources(frontier)["tasks"]
    assert proof in child["source_relevance_witnesses"]
    index = b'org,example,captured)/ 19990102030405 {"url":"http://captured.example.org/","status":"200","mime":"text/html"}\n'
    index_path, parsed_index = tmp_path / "index", tmp_path / "index-parser.jsonl"
    index_path.write_bytes(index)
    index_manifest = parse_to_file({"schema": "source-execution-v1", **child,
        "input": {"sha256": hashlib.sha256(index).hexdigest(), "bytes": len(index)}}, index_path, parsed_index)
    observed = json.loads(parsed_index.read_bytes())["record"]
    assert observed["observed_year"] == 1999 and observed["capture_timestamp"] == "19990102030405"
    assert index_manifest["observation_profile"]["core_year_records"] == 1
    assert index_manifest["qualified_new_eed"] is None  # Source-specific review still owns qualification.
    queue = SourceQueue(tmp_path / "hub", tmp_path / "frontier.sqlite")
    assert queue.intake()["enqueued"] == 1
    assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "queued"
    queue.close()
    handoff.close()
    frontier.close()


def test_corrupt_result_never_admits_staged_links_and_original_can_be_retried(tmp_path):
    entry = item(tmp_path, b"Web archive https://data.example.org/captures.cdxj\n"
                          b"Web archive https://data.example.org/second.cdxj\n")
    output = entry["result_path"]
    good = output.read_bytes()
    output.write_bytes(good.replace(b"second.cdxj", b"broken.cdxj"))
    frontier = Frontier(tmp_path / "frontier.sqlite")
    handoff = SourceLinkHandoff(frontier)
    assert handoff.consume(entry, max_records=1)["phase"] == "scanning"
    assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
    with pytest.raises(ValueError, match="digest, size or counters"):
        finish(handoff, entry, quantum=1)
    assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
    assert frontier.db.execute("SELECT count(*) FROM source_parsed_link_sources").fetchone()[0] == 0
    output.write_bytes(good)
    assert finish(handoff, entry)["new_candidates"] == 2
    handoff.close()
    frontier.close()


def test_verified_publish_resumes_and_ack_replay_does_not_read_parser_again(tmp_path, monkeypatch):
    raw = b"".join(f"Web archive https://data.example.org/{n}.cdxj\n".encode() for n in range(5))
    entry = item(tmp_path, raw)
    frontier = Frontier(tmp_path / "frontier.sqlite")
    handoff = SourceLinkHandoff(frontier)
    state = handoff.consume(entry, max_records=entry["manifest"]["stats"]["records"] + 1)
    assert state["phase"] == "publishing" and state["published_links"] == 0
    assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
    handoff.close()

    original_open = Path.open
    def reject_replay(path, *args, **kwargs):
        if path == entry["result_path"]:
            raise AssertionError("verified publishing state must not rescan the parser")
        return original_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, "open", reject_replay)
    handoff = SourceLinkHandoff(frontier)
    assert handoff.consume(entry, max_records=2)["published_links"] == 2
    handoff.close()
    handoff = SourceLinkHandoff(frontier)
    receipt = finish(handoff, entry, quantum=2)
    assert receipt["new_candidates"] == receipt["published_links"] == 5
    assert handoff.consume(entry) == receipt
    assert frontier.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 5
    assert frontier.db.execute("SELECT count(*) FROM source_link_handoff_staging").fetchone()[0] == 0
    handoff.close()
    frontier.close()


def test_handoff_preserves_explicit_closed_source_and_completed_catalog(tmp_path):
    url = "https://data.example.org/captures.cdxj"
    entry = item(tmp_path, ("Web archive " + url + "\nDataset 10.1234/example\n").encode())
    frontier = Frontier(tmp_path / "frontier.sqlite")
    with frontier.db:
        frontier.import_document_bytes(canonical({"url": url}), "file-descriptors",
                                       "https://source.example.org/manifest", "fixture-sources")
        catalog = frontier.enqueue(spec("doi", "detail", "10.1234/example"), "fixture-sources", 0, 20,
                                   "fixture", "already observed DOI")
        frontier.db.execute("UPDATE tasks SET state='parsed' WHERE id=?", (catalog,))
    candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (url,)).fetchone()[0]
    source_candidates.set_disposition(frontier, candidate, "dismissed", "exact source version already processed")
    handoff = SourceLinkHandoff(frontier)
    receipt = finish(handoff, entry)
    assert receipt["new_candidates"] == receipt["new_catalog_tasks"] == 0
    assert frontier.db.execute("SELECT state FROM source_candidates WHERE id=?", (candidate,)).fetchone()[0] == "dismissed"
    assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (catalog,)).fetchone()[0] == "parsed"
    assert source_intake.pending_sources(frontier)["tasks"] == []
    handoff.close()
    frontier.close()


def test_already_indexed_retained_finding_aid_skips_duplicate_discovery(tmp_path):
    raw = b'<h1>1997 web archives</h1><a href="https://data.example.org/captures.cdxj">Index</a>'
    frontier = Frontier(tmp_path / "frontier.sqlite")
    source_url = "https://source.example.org/finding-aid"
    with frontier.db:
        doc = frontier.import_document_bytes(raw, "html", source_url, "fixture-sources")
    before = frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0]
    entry = item(tmp_path, raw, fmt="html", source_url=source_url, source_document_id=doc, acquisition="retained")
    # Local originals already supplied this exact link set. The redundant
    # parser transfer is unnecessary for discovery and need not be opened.
    entry["result_path"].unlink()
    handoff = SourceLinkHandoff(frontier)
    receipt = handoff.consume(entry)
    assert receipt["complete"] and receipt["reason"] == "source_document_already_indexed"
    assert receipt["new_candidates"] == receipt["published_links"] == 0
    assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == before
    handoff.close()
    frontier.close()


def test_handoff_excludes_common_crawl_and_ordinary_links(tmp_path):
    entry = item(tmp_path, b"Contact https://example.org/contact\n"
                          b"Web archive https://data.commoncrawl.org/index.cdxj\n")
    frontier = Frontier(tmp_path / "frontier.sqlite")
    handoff = SourceLinkHandoff(frontier)
    receipt = finish(handoff, entry)
    assert receipt["source_links"] == 2 and receipt["staged_links"] == receipt["new_candidates"] == 0
    assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0
    handoff.close()
    frontier.close()


def test_remote_witness_must_keep_valid_original_location_binding(tmp_path):
    entry = item(tmp_path, b"Web archive https://data.example.org/captures.cdxj\n")
    frontier = Frontier(tmp_path / "frontier.sqlite")
    handoff = SourceLinkHandoff(frontier)
    receipt = finish(handoff, entry)
    with frontier.db:
        frontier.db.execute("UPDATE source_parsed_link_sources SET original_location=? WHERE parent=?",
                            (canonical({**entry["raw_cache"], "sha256": "0" * 64}).decode(), receipt["parent"]))
    described = source_intake.pending_sources(frontier)
    assert described["tasks"] == []
    assert described["blocked"][0]["reasons"] == ["invalid_parser_metadata_witness"]
    handoff.close()
    frontier.close()
