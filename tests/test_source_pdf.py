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


def pdf(*, encrypted=False, blank=False, bad_uri=False, null_annots=False):
    pypdf = pytest.importorskip("pypdf")
    from pypdf.generic import (DecodedStreamObject, DictionaryObject, NameObject, NullObject)
    from pypdf.annotations import Link

    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(width=600, height=800)
    if null_annots:
        page[NameObject("/Annots")] = NullObject()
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


def review_pdf(*, printed="http://www.review.example/", uri="http://www.review.example/", pages=1):
    """A synthetic review with duplicate printed/annotation website links."""
    pypdf = pytest.importorskip("pypdf")
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
    from pypdf.annotations import Link

    writer = pypdf.PdfWriter()
    font = DictionaryObject({NameObject("/Type"): NameObject("/Font"),
        NameObject("/Subtype"): NameObject("/Type1"), NameObject("/BaseFont"): NameObject("/Helvetica")})
    font_ref = writer._add_object(font)
    for number in range(pages):
        page = writer.add_blank_page(width=600, height=800)
        page[NameObject("/Resources")] = DictionaryObject({NameObject("/Font"):
            DictionaryObject({NameObject("/F1"): font_ref})})
        contents = DecodedStreamObject()
        contents.set_data(f"BT /F1 12 Tf 20 760 Td (Review homepage: {printed}) Tj ET".encode())
        page[NameObject("/Contents")] = writer._add_object(contents)
        writer.add_annotation(number, Link(rect=(10, 10, 100, 20), url=uri))
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


@pytest.mark.parametrize("text,hostname,reason", [
    ("<https://wrapped.example.\norg/path>", "wrapped.example.org", None),
    ("<www.wrap.exam\nple.org/path>", "www.wrap.example.org", None),
    ("https://wrap.exam\nple.org/path", None, "ambiguous_literal_line_wrap"),
])
def test_pdf_text_uses_shared_wrap_and_ambiguity_rules(monkeypatch, text, hostname, reason):
    from pypdf._page import PageObject
    from creeperman.source_pdf import pdf_records
    monkeypatch.setattr(PageObject, "extract_text", lambda self, *a, **kw: text)
    rows = list(pdf_records(io.BytesIO(pdf(blank=True)), {"source_url": ""}, lambda *a: None))
    observations = [row for kind, row in rows if kind == "observation"]
    if hostname:
        assert [row["hostname"] for row in observations] == [hostname]
        assert observations[0]["observed_year"] is None
        ref = observations[0]["pdf_references"][0]
        assert ref["extraction"]["reconstruction"]
        assert ref["raw_reference"].count("\n") == 1
    else:
        assert observations == []
        assert any(kind == "rejection" and row["reason"] == reason for kind, row in rows)


def test_iso_review_homepage_reuses_member_stream_merges_channels_and_keeps_extent_binding(monkeypatch):
    import pypdf
    from pypdf._page import PageObject
    from creeperman.source_pdf import pdf_records

    raw = review_pdf(pages=2)
    stream = io.BytesIO(raw)
    member = {"member_path": "/CATALOG/PUBFILES/EXAMPLE.PDF;1", "iso_namespace": "iso_path",
        "container_input": {"sha256": "a" * 64, "bytes": len(raw) + 2048},
        "container_source_url": "https://fixture.example/reviews.iso",
        "byte_ranges": [[2048, len(raw)]], "member_bytes": len(raw)}
    locator = "iso:iso_path:/CATALOG/PUBFILES/EXAMPLE.PDF;1"
    task = {"source_url": "", "media_member": member, "record_locator": locator}
    received_streams, extracted = [], []
    real_reader, real_extract = pypdf.PdfReader, PageObject.extract_text

    def reader(source, *args, **kwargs):
        received_streams.append(source)
        return real_reader(source, *args, **kwargs)

    def extract(page, *args, **kwargs):
        extracted.append(page.indirect_reference.idnum)
        return real_extract(page, *args, **kwargs)

    monkeypatch.setattr(pypdf, "PdfReader", reader)
    monkeypatch.setattr(PageObject, "extract_text", extract)
    counters = {}
    rows = list(pdf_records(stream, task, lambda phase, values: counters.update(values), first_page_only=True))
    assert received_streams == [stream] and len(extracted) == 1
    kind, row = rows[0]
    assert len(rows) == 1 and kind == "observation"
    assert row["original_url"] == "http://www.review.example/"
    assert row["hostname"] == "www.review.example" and row["observed_year"] is None
    assert row["reference_channels"] == ["text", "annotation"]
    assert [ref["position"][2] for ref in row["pdf_references"]] == ["text", "annotation"]
    assert all(ref["raw_reference"] == row["original_url"] for ref in row["pdf_references"])
    assert "Review homepage" in row["pdf_references"][0]["context"]
    assert row["pdf_page"]["container_input"] == member["container_input"]
    assert row["pdf_page"]["container_source_url"] == member["container_source_url"]
    assert row["pdf_page"]["member_locator"] == locator and row["pdf_page"]["page_number"] == 1
    assert row["locator"].startswith(locator + ":pdf:page:1:")
    assert all(ref["locator"].startswith(locator + ":pdf:page:1:") for ref in row["pdf_references"])
    assert "text_sha256" not in row["pdf_page"]
    metadata = counters["pdf_metadata"]
    assert metadata["pages"] == 2 and metadata["pages_examined"] == 1
    assert metadata["references_before_merge"] == 2 and metadata["references_after_merge"] == 1
    assert metadata["extraction_scope"] == "first_page"


def test_bare_printed_www_merges_only_with_its_actual_uri_and_keeps_both_spellings():
    from creeperman.source_pdf import pdf_records

    raw = review_pdf(printed="www.review.example/path", uri="https://www.review.example/path")
    rows = list(pdf_records(io.BytesIO(raw), bound_task(raw), lambda *_: None))
    assert len(rows) == 1
    row = rows[0][1]
    assert row["original_url"] == "https://www.review.example/path"
    assert row["reference_channels"] == ["text", "annotation"]
    assert [ref["raw_reference"] for ref in row["pdf_references"]] == [
        "www.review.example/path", "https://www.review.example/path"]
    assert row["observed_year"] is None


def test_pdf_local_menu_links_do_not_become_website_observations():
    from creeperman.source_pdf import pdf_records

    raw = review_pdf(printed="Categories", uri="../PUBFILES/EXAMPLE.PDF")
    counters = {}
    rows = list(pdf_records(io.BytesIO(raw), bound_task(raw), lambda phase, values: counters.update(values)))
    assert rows == []
    assert counters["pdf_metadata"]["references_after_merge"] == 0


def test_default_pdf_extracts_all_pages_and_only_merges_within_each_page():
    raw = review_pdf(printed="http://www.review.example", pages=2)
    manifest, data = parse_bytes(bound_task(raw), raw)
    rows = [json.loads(line)["record"] for line in data.splitlines()]
    assert len(rows) == 2 and [row["pdf_page"]["page_number"] for row in rows] == [1, 2]
    assert all(row["original_url"] == "http://www.review.example" for row in rows)
    assert all(row["reference_channels"] == ["text", "annotation"] for row in rows)
    assert manifest["pdf_metadata"]["pages_examined"] == 2
    assert manifest["pdf_metadata"]["references_before_merge"] == 4
    assert manifest["pdf_metadata"]["references_after_merge"] == 2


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


def test_pdf_null_annotations_are_an_explicit_ocr_gap_not_a_worker_crash():
    raw = pdf(blank=True, null_annots=True)
    manifest, data = parse_bytes(bound_task(raw), raw)
    record = json.loads(data)["record"]
    assert record["reason"] == "pdf_page_without_extractable_text_or_links"
    assert manifest["stats"] == {"records": 1, "observations": 0, "source_links": 0, "rejected": 1}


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
