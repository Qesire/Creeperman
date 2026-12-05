"""Synthetic PDFs: no production directory, host-year or edition adjudication."""
from contextlib import closing
import hashlib
import io
import json

import pytest

from creeperman.core import canonical
from creeperman.source_execution import parse_bytes, parser_capabilities
from creeperman.source_frontier import Frontier
from creeperman.source_intake import pending_sources
from creeperman.source_queue import SourceQueue
from creeperman.source_stream_parser import stream_capable


def pdf(*, encrypted=False, blank=False, bad_uri=False):
    pypdf = pytest.importorskip("pypdf")
    from pypdf.generic import (DecodedStreamObject, DictionaryObject, NameObject)
    from pypdf.annotations import Link

    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(width=600, height=800)
    if not blank:
        font = DictionaryObject({NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"), NameObject("/BaseFont"): NameObject("/Helvetica")})
        page[NameObject("/Resources")] = DictionaryObject({NameObject("/Font"):
            DictionaryObject({NameObject("/F1"): writer._add_object(font)})})
        contents = DecodedStreamObject()
        contents.set_data(b"BT /F1 12 Tf 20 760 Td (1996 directory: http://www.printed.example/path) Tj "
                          b"0 -20 Td (Literal www.literal.example and no inferred year.) Tj ET")
        page[NameObject("/Contents")] = writer._add_object(contents)
        writer.add_annotation(0, Link(rect=(10, 10, 100, 20), url="https://annotation.example/resource"))
        if bad_uri:
            writer.add_annotation(0, Link(rect=(10, 20, 100, 30), url="https://[bad/"))
    writer.add_metadata({"/Title": "1996 fixture directory", "/CreationDate": "D:20261205000000Z"})
    if encrypted:
        writer.encrypt("fixture-password")
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


def bound_task(raw):
    return {"schema": "source-execution-v1", "source_id": "synthetic-pdf", "origin_family": "synthetic",
        "source_url": "https://fixture.example/1996/directory.pdf", "format": "pdf",
        "publication_year": 1996, "observed_year": 1996,
        "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}


def test_pdf_text_and_annotations_keep_exact_page_binding_without_year_inheritance():
    raw = pdf()
    task = bound_task(raw)
    manifest, data = parse_bytes(task, raw)
    again, same = parse_bytes(task, raw)
    assert (again, same) == (manifest, data)
    rows = [json.loads(line) for line in data.splitlines()]
    assert manifest["stats"] == {"records": 3, "observations": 3, "source_links": 0, "rejected": 0}
    assert {row["record"]["hostname"] for row in rows} == {
        "www.printed.example", "www.literal.example", "annotation.example"}
    for row in rows:
        record = row["record"]
        assert record["observed_year"] is None and record["year_evidence_for_target"] is False
        assert record["pdf_page"]["container_input"] == task["input"]
        assert record["pdf_page"]["container_source_url"] == task["source_url"]
        assert record["pdf_page"]["page_number"] == 1 and record["pdf_page"]["page_object"]
        assert record["locator"].startswith("pdf:page:1:")
    literal = next(row["record"] for row in rows if row["record"]["hostname"] == "www.literal.example")
    assert literal["original_url"] is None
    assert manifest["pdf_metadata"]["document_fields"]["CreationDate"] == "D:20261205000000Z"
    assert manifest["observation_profile"]["core_year_records"] == 0
    assert not stream_capable(task)


def test_pdf_image_only_page_is_an_explicit_ocr_gap():
    raw = pdf(blank=True)
    manifest, data = parse_bytes(bound_task(raw), raw)
    record = json.loads(data)["record"]
    assert record["reason"] == "pdf_page_without_extractable_text_or_links"
    assert record["pdf_page"]["page_number"] == 1 and record["ocr_performed"] is False
    assert manifest["pdf_metadata"]["pages_without_text"] == 1
    assert manifest["stats"]["observations"] == 0


def test_one_malformed_pdf_annotation_does_not_discard_valid_page_entries():
    raw = pdf(bad_uri=True)
    manifest, data = parse_bytes(bound_task(raw), raw)
    rows = [json.loads(line) for line in data.splitlines()]
    assert manifest["stats"]["observations"] == 3 and manifest["stats"]["rejected"] == 1
    rejection, = [row["record"] for row in rows if row["record_type"] == "rejection"]
    assert rejection["reason"] == "invalid_pdf_link_uri"
    assert rejection["raw_reference"] == "https://[bad/" and rejection["pdf_page"]["page_number"] == 1


@pytest.mark.parametrize("raw_factory,match", [
    (lambda: b"<html>not PDF</html>", "not a PDF"),
    (lambda: pdf(encrypted=True), "encrypted PDF"),
])
def test_invalid_or_encrypted_pdf_is_not_published_as_a_parsed_original(raw_factory, match):
    raw = raw_factory()
    with pytest.raises(ValueError, match=match):
        parse_bytes(bound_task(raw), raw)


def test_missing_pdf_dependency_prevents_worker_format_advertisement(monkeypatch):
    from creeperman import source_execution
    original = source_execution.importlib.util.find_spec
    monkeypatch.setattr(source_execution.importlib.util, "find_spec",
                        lambda name: None if name == "pypdf" else original(name))
    assert "pdf" not in parser_capabilities()["formats"]
    assert "pypdf" in parser_capabilities()["unavailable_formats"]["pdf"]


def test_retained_catalog_directory_pdf_reaches_a_capable_consumer_without_original_download(tmp_path):
    raw = pdf()
    payload = {"metadata": {"identifier": "fixture-directory", "title": "Internet directory 1996",
                           "description": "1996 edition of a website directory."},
        "files": [{"name": "directory.pdf", "format": "Text PDF", "size": str(len(raw)),
                   "sha1": hashlib.sha1(raw).hexdigest()}]}
    source = tmp_path / "sources.sqlite"
    with closing(Frontier(source)) as frontier:
        frontier.init({"schema": "source-frontier-v1", "seeds": [
            {"family": "synthetic-directory", "provider": "ia", "action": "detail", "key": "fixture-directory"}]})
        fetched = []
        def fetch(url):
            fetched.append(url)
            return 200, {}, canonical(payload)
        frontier.run(providers=["ia"], limit=1, interval=0, fetch=fetch, sleeper=lambda _: None)
        task, = pending_sources(frontier)["tasks"]
        assert task["format"] == "pdf" and task["source_semantics"]["core_years"] == [1996]
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            assert queue.intake()["enqueued"] == 1
            assert not queue.claim("no-pdf", 1, ["cdxj"], "fixture")["items"]
            job, = queue.claim("pdf-capable", 1, ["pdf"], "fixture")["items"]
            manifest, data = parse_bytes({**job["task"], "input": bound_task(raw)["input"]}, raw)
            assert manifest["stats"]["observations"] == 3
            assert all(json.loads(line)["record"]["observed_year"] is None for line in data.splitlines())
        assert fetched == ["https://archive.org/metadata/fixture-directory"]


def test_pdf_worker_commits_parser_and_releases_last_consumed_original(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from creeperman import source_worker
    from creeperman.source_hub import open_server
    from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving

    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    monkeypatch.setattr(source_worker, "ProcessPoolExecutor",
                        lambda max_workers, mp_context: ThreadPoolExecutor(max_workers))
    raw = pdf()
    database, state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    with closing(SourceQueue(state, database)) as queue:
        job, _ = queue.enqueue(descriptor(raw, url="https://fixture.example/directory.pdf", fmt="pdf"))
    with open_server(database, state, TOKEN, port=0) as server, serving(server):
        result = source_worker.work(args(tmp_path, server, slots=1))
        assert result["parsed"] == result["committed"] == 1
        assert result["failed"] == 0 and result["cache_released_bytes"] == len(raw)
        with server.queue() as queue:
            row = queue.db.execute("SELECT state,manifest FROM source_jobs WHERE id=?", (job,)).fetchone()
            assert row["state"] == "parsed"
            manifest = json.loads(row["manifest"])
            assert manifest["pdf_metadata"]["pages_with_references"] == 1
            assert manifest["observation_profile"]["core_year_records"] == 0
    assert not (tmp_path / "worker" / "objects" / hashlib.sha256(raw).hexdigest()).exists()
