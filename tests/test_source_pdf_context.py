"""Retain review evidence and expose ambiguous OCR tokens without repairing them."""
import io
import json

import pytest

from creeperman.source_execution import parse_bytes
from test_source_pdf import bound_task


def text_pdf(pages, *, annotation=None):
    pypdf = pytest.importorskip("pypdf")
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
    from pypdf.annotations import Link

    writer = pypdf.PdfWriter()
    font = DictionaryObject({NameObject("/Type"): NameObject("/Font"),
        NameObject("/Subtype"): NameObject("/Type1"), NameObject("/BaseFont"): NameObject("/Helvetica")})
    font_ref = writer._add_object(font)
    for number, lines in enumerate(pages):
        page = writer.add_blank_page(width=600, height=800)
        page[NameObject("/Resources")] = DictionaryObject({NameObject("/Font"):
            DictionaryObject({NameObject("/F1"): font_ref})})
        contents = DecodedStreamObject()
        commands = [b"BT /F1 12 Tf 20 760 Td"]
        for line in lines:
            escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            commands.append(("(" + escaped + ") Tj 0 -14 Td").encode())
        contents.set_data(b" ".join(commands) + b" ET")
        page[NameObject("/Contents")] = writer._add_object(contents)
        if annotation is not None and number == 0:
            writer.add_annotation(0, Link(rect=(0, 0, 20, 20), url=annotation))
    target = io.BytesIO()
    writer.write(target)
    return target.getvalue()


def test_pdf_keeps_edition_text_without_urls_and_neighboring_entry_context():
    raw = text_pdf([
        ["Directory preface", "Listings current as of", "May 1996", "End of preface"],
        ["Reviewed site title", "http://www.entry.example/path", "Description of this directory entry."]])
    manifest, data = parse_bytes(bound_task(raw), raw)
    row, = [json.loads(line)["record"] for line in data.splitlines()]
    assert row["hostname"] == "www.entry.example"
    assert row["observed_year"] is None and row["year_evidence_for_target"] is False
    witness, = row["pdf_references"]
    assert witness["context_line_range"] == [1, 3]
    assert not witness["context_truncated"]
    assert "Reviewed site title\nhttp://www.entry.example/path\nDescription" in witness["context"]
    hint, = manifest["pdf_metadata"]["text_date_hints"]
    assert hint["page_number"] == 1 and hint["line_number"] == 3
    assert hint["locator"] == "pdf:page:1:text:3"
    assert "Listings current as of\nMay 1996" in hint["context"]
    assert manifest["pdf_metadata"]["text_date_scope"] == "unreviewed_document_text_not_target_website_years"
    assert manifest["observation_profile"]["core_year_records"] == 0


def test_pdf_actual_split_host_fragments_stay_unmodified_and_have_review_issues():
    # Actual text fragments retained from Healthcare pages 135 and 174.
    raw = text_pdf([["http://falcon.cc. ukans.edu:80/~nsween/",
                     "http://www.csv.warwick.ac. uk:8000Y",
                     "http://example.com. The next sentence is ordinary prose.",
                     "http://example.org/path. continuation.example/path"]])
    manifest, data = parse_bytes(bound_task(raw), raw)
    rows = [json.loads(line)["record"] for line in data.splitlines()]
    assert manifest["stats"]["observations"] == 4
    assert [row["hostname"] for row in rows] == [
        "falcon.cc", "www.csv.warwick.ac", "example.com", "example.org"]
    assert all(row["observed_year"] is None for row in rows)
    assert [row["pdf_references"][0].get("text_issues", []) for row in rows] == [
        ["hostname_split_after_dot"], ["hostname_split_after_dot"], [], []]
    assert rows[0]["raw_reference"] == "http://falcon.cc."
    assert rows[1]["original_url"] == "http://www.csv.warwick.ac"
    assert "ukans.edu:80/~nsween/" in rows[0]["pdf_references"][0]["context"]


def test_pdf_cross_line_context_does_not_infer_hostname_continuation():
    raw = text_pdf([["http://falcon.cc.", "ukans.edu:80/~nsween/"]], annotation="http://falcon.cc")
    manifest, data = parse_bytes(bound_task(raw), raw)
    records = [json.loads(line) for line in data.splitlines()]
    rejected, row = records[0]["record"], records[1]["record"]
    assert records[0]["record_type"] == "rejection"
    assert rejected["reason"] == "ambiguous_literal_line_wrap"
    assert rejected["raw_reference"] == "http://falcon.cc.\nukans.edu:80/~nsween/"
    assert manifest["stats"]["observations"] == 1
    assert row["reference_channels"] == ["annotation"]
    annotation, = row["pdf_references"]
    assert "text_issues" not in annotation
    assert annotation["raw_reference"] == "http://falcon.cc"


def test_pdf_date_hints_and_entry_context_have_bounded_retention():
    pages = [["Directory edition 1996", "A" * 2000, "http://bounded.example/path", "B" * 2000]
             for _ in range(18)]
    raw = text_pdf(pages)
    manifest, data = parse_bytes(bound_task(raw), raw)
    meta = manifest["pdf_metadata"]
    assert len(meta["text_date_hints"]) == 16
    assert meta["text_date_hint_lines"] == 18 and meta["text_date_hints_truncated"] == 2
    assert all(len(hint["context"]) <= 384 for hint in meta["text_date_hints"])
    for line in data.splitlines():
        row = json.loads(line)["record"]
        assert len(row["context"]) <= 768 and row["context_truncated"]
        assert "http://bounded.example/path" in row["context"]
        assert row["observed_year"] is None


@pytest.mark.parametrize("printed,uri,count", [
    ("http://example.org.", "http://example.org.", 1),
    ("http://example.org:8080/path", "http://example.org.:8080/path", 1),
    ("http://example.org/", "https://example.org./", 2),
    ("http://example.org/a", "http://example.org./b", 2),
])
def test_pdf_dns_root_dot_merges_same_target_but_preserves_actual_uris(printed, uri, count):
    from test_source_pdf import review_pdf

    raw = review_pdf(printed=printed, uri=uri)
    manifest, data = parse_bytes(bound_task(raw), raw)
    rows = [json.loads(line)["record"] for line in data.splitlines()]
    assert manifest["stats"]["observations"] == count
    assert {row["hostname"] for row in rows} == {"example.org"}
    refs = [ref for row in rows for ref in row["pdf_references"]]
    assert next(ref for ref in refs if ref["channel"] == "annotation")["raw_reference"] == uri
    if count == 1:
        assert rows[0]["reference_channels"] == ["text", "annotation"]


def test_selected_homepage_without_web_references_emits_a_located_diagnostic():
    from creeperman.source_pdf import pdf_records

    raw = text_pdf([["Directory review title", "Use the printed contact address below."]])
    task = {**bound_task(raw), "record_locator": "iso:iso_path:/CATALOG/PUBFILES/0000/000001.PDF;1"}
    counters = {}
    rows = list(pdf_records(io.BytesIO(raw), task, lambda phase, values: counters.update(values),
                            first_page_only=True))
    kind, row = rows[0]
    assert len(rows) == 1 and kind == "rejection"
    assert row["reason"] == "pdf_page_without_web_references"
    assert row["locator"] == task["record_locator"] + ":pdf:page:1"
    assert row["pdf_page"]["member_locator"] == task["record_locator"]
    assert row["pdf_page"]["page_number"] == 1
    assert "Directory review title" in row["text_excerpt"]
    assert not row["text_excerpt_truncated"]
    assert counters["pdf_metadata"]["references_after_merge"] == 0
    # Ordinary non-reference pages in a whole-book parse stay silent.
    assert list(pdf_records(io.BytesIO(raw), bound_task(raw), lambda *_: None)) == []
