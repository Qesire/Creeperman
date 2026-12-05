"""ISO/PDF integration fixtures: member scope, page evidence and cheap reuse."""
from copy import deepcopy
import io
import json

import pytest

from creeperman import source_review
from creeperman.source_execution import parse_to_file
from creeperman.source_media import iso_records
from test_source_media import iso_file, task
from test_source_pdf import review_pdf
from test_source_review import fixture_config, parsed, review, rule


def test_luckman_iso_reads_review_first_pages_and_skips_local_menu_pdf(tmp_path, monkeypatch):
    from pypdf._page import PageObject
    from creeperman.source_media import _ExtentReader

    pdf = review_pdf(pages=2)
    menu = review_pdf(printed="CATALOG/PUBFILES/A.PDF", uri="PUBFILES/A.PDF")
    image = iso_file(tmp_path, [("/CATALOG/PUBFILES/A.PDF;1", pdf),
                                ("/CATALOG/PUBFILES/B.PDF;1", pdf),
                                ("/CATALOG/MENU.PDF;1", menu)])
    bound = task(image.read_bytes(), schema="source-execution-v1", format="iso9660",
                 source_url="https://archive.org/download/LOIWWWYP/LOIWWWYP.ISO")
    calls, reads = [], []
    extract = PageObject.extract_text
    readinto = _ExtentReader.readinto

    def counted_text(page, *args, **kwargs):
        calls.append(page)
        return extract(page, *args, **kwargs)

    def counted_read(stream, target):
        reads.append(tuple(stream.ranges))
        return readinto(stream, target)

    monkeypatch.setattr(PageObject, "extract_text", counted_text)
    monkeypatch.setattr(_ExtentReader, "readinto", counted_read)
    output = tmp_path / "parser.jsonl"
    before = set(tmp_path.iterdir())
    manifest = parse_to_file(bound, image, output)
    assert set(tmp_path.iterdir()) == before | {output}
    rows = [json.loads(line)["record"] for line in output.read_text().splitlines()]
    assert len(calls) == 2 and len(rows) == 2
    assert {row["hostname"] for row in rows} == {"www.review.example"}
    assert len({row["locator"] for row in rows}) == 2
    for row in rows:
        member = row["media_member"]
        assert member["container_input"] == bound["input"]
        assert member["extraction_profile"] == "luckman_review_first_pages"
        assert row["pdf_page"]["page_number"] == 1
        assert set(row["reference_channels"]) == {"text", "annotation"}
        assert len(row["pdf_references"]) == 2
        assert row["observed_year"] is None and row["year_evidence_for_target"] is False
        raw = image.read_bytes()
        assert b"".join(raw[start:start+size] for start, size in member["byte_ranges"]) == pdf
    assert set(reads) == {tuple(tuple(r) for r in row["media_member"]["byte_ranges"]) for row in rows}
    summary = manifest["media_metadata"]["pdf_members"]
    assert summary["members_parsed"] == 2 and summary["pages_examined"] == 2
    assert summary["references_before_merge"] == 4 and summary["references_after_merge"] == 2
    assert summary["unselected_pdf_members"] == 1
    assert "pdf_metadata" not in manifest
    assert manifest["observation_profile"]["core_year_records"] == 0


def test_generic_iso_pdf_keeps_all_pages_and_bad_member_does_not_abort_others(tmp_path):
    from pypdf import PdfReader, PdfWriter
    from pypdf.generic import ArrayObject, NameObject, NumberObject

    damaged = PdfWriter(clone_from=PdfReader(io.BytesIO(review_pdf())))
    damaged.pages[0][NameObject("/Annots")] = ArrayObject([NumberObject(1)])
    malformed_annotation = io.BytesIO()
    damaged.write(malformed_annotation)
    image = iso_file(tmp_path, [("/A.PDF;1", review_pdf(pages=2)),
                                ("/BAD.PDF;1", b"not a pdf"),
                                ("/BADANN.PDF;1", malformed_annotation.getvalue()),
                                ("/MENU.PDF;1", review_pdf(printed="../A.PDF", uri="../A.PDF"))])
    rows = list(iso_records(image, task(image.read_bytes()), lambda *a: None))
    observations = [row for kind, row in rows if kind == "observation"]
    assert len(observations) == 2
    assert {row["pdf_page"]["page_number"] for row in observations} == {1, 2}
    rejections = [row for kind, row in rows if kind == "rejection"]
    assert len(rejections) == 2 and all(row["reason"] == "pdf_member_unreadable" for row in rejections)
    assert {row["error_type"] for row in rejections} == {"ValueError", "AttributeError"}


def test_iso_gzip_cdx_member_reuses_index_parser_and_preserves_native_capture_date(tmp_path):
    import gzip
    import pycdlib
    raw = b'example,index,www)/ 19960923010101 {"url":"http://www.index.example/","status":"200","mime":"text/html"}\n'
    disc = pycdlib.PyCdlib()
    disc.new(joliet=3)
    sources = []
    for iso_name, joliet_name, content in [
        ("/CAPTURE.CDX;1", "/CAPTURE.CDX", b"CDX N b a m s k r M S V g\nexample,index,www)/ 19960923010101 http://www.index.example/ text/html 200 HASH - - 100 0 file.warc.gz\n"),
        ("/CAPTURE.GZ;1", "/CAPTURE.CDXJ.GZ", gzip.compress(raw)),
    ]:
        stream = io.BytesIO(content); sources.append(stream)
        disc.add_fp(stream, len(content), iso_path=iso_name, joliet_path=joliet_name)
    image = tmp_path / "index.iso"
    disc.write(str(image)); disc.close()
    rows = list(iso_records(image, task(image.read_bytes()), lambda *a: None))
    assert len(rows) == 2 and all(kind == "observation" for kind, _ in rows)
    assert all(row["observed_year"] == 1996 for _, row in rows)
    assert all(row["capture_timestamp"] == "19960923010101" for _, row in rows)
    assert all(row["locator"].startswith("iso:joliet_path:") for _, row in rows)


def test_pdf_review_rule_builds_one_exact_host_year_from_duplicate_member_entries(tmp_path, monkeypatch):
    source_review.close_contexts()
    image = iso_file(tmp_path, [("/CATALOG/PUBFILES/A.PDF;1", review_pdf(printed="http://www.new.com/", uri="http://www.new.com/")),
                                ("/CATALOG/PUBFILES/B.PDF;1", review_pdf(printed="http://www.new.com/", uri="http://www.new.com/"))])
    parts = parsed(tmp_path / "parsed", image.read_bytes(), "iso9660")
    bound = parts[0]
    rows = [json.loads(line)["record"] for line in parts[2].read_text().splitlines()]
    config = fixture_config(tmp_path)
    directory = rule("dated_media_directory", input_sha256=bound["input"]["sha256"],
        edition_sha256=bound["input"]["sha256"], edition_year=1996,
        iso_namespace="iso_path", member_paths=[r["media_member"]["member_path"] for r in rows],
        date_semantics="reviewed_media_directory_edition", entry_format="pdf_review_first_page",
        date_locator="synthetic README v1.2, 1996-09-23", year_semantics="reviewed synthetic edition websites")
    config["source_review"]["rules"] = [directory]
    calls = []
    scope = source_review._media_scope
    def counted(task, policy):
        calls.append(policy)
        return scope(task, policy)
    monkeypatch.setattr(source_review, "_media_scope", counted)
    manifest, results = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert len(results) == 1 and results[0]["year"] == 1996
    assert results[0]["records"] == 2
    assert results[0]["decision"]["evidence"]["pdf_page"]["page_number"] == 1
    assert len(calls) == 2  # once for review, once for the helper's receiver validation
    source_review.validate_review_manifest(bound, parts[1], manifest, parts[2].parent / "review.jsonl")
    assert len(calls) == 3  # once per receiving boundary, not once per entry
    for mutation in [lambda r: r["pdf_page"].update(page_number=2),
                     lambda r: r.update(reference_channels=[]),
                     lambda r: r["pdf_page"].update(member_locator="iso:iso_path:/OTHER.PDF;1")]:
        changed = deepcopy(rows[0]); mutation(changed)
        assert source_review._qualification(bound, changed, directory) is None
    for channel in ("text", "annotation"):
        single = {**rows[0], "reference_channels": [channel]}
        assert source_review._qualification(bound, single, directory)
    source_review.close_contexts()
