"""Synthetic prose boundaries; no directory year or source-specific guessing."""
import hashlib
import io
import json

import pytest

from creeperman.extract import References
from creeperman.source_csv import csv_records
from creeperman.source_execution import parse_bytes
from creeperman.source_text import LiteralScanner, literal_rows


def scan(text, size=None):
    scanner, rows = LiteralScanner(), []
    size = size or max(1, len(text))
    for start in range(0, len(text), size):
        rows.extend(scanner.feed(text[start:start + size]))
    rows.extend(scanner.finish())
    return rows


def accepted(rows):
    return [row for row in rows if row["extraction"]["status"] == "accepted"]


@pytest.mark.parametrize("text,values", [
    ("见“https://one.example.org”，谢谢。", ["https://one.example.org"]),
    ("‘www.one.example.org/path’", ["www.one.example.org/path"]),
    ("（https://one.example.org/path）", ["https://one.example.org/path"]),
    ("https://one.example.org/。下一句", ["https://one.example.org/"]),
    ("www.one.example.org，www.two.example.org。", ["www.one.example.org", "www.two.example.org"]),
    ("[https://one.example.org/][https://two.example.org/]", ["https://one.example.org/", "https://two.example.org/"]),
    ("(https://one.example.org/)(https://two.example.org/)", ["https://one.example.org/", "https://two.example.org/"]),
    ("https://one.example.org;https://two.example.org", ["https://one.example.org", "https://two.example.org"]),
    ("https://one.example.org,www.two.example.org", ["https://one.example.org", "www.two.example.org"]),
])
def test_prose_boundaries_do_not_swallow_neighbors(text, values):
    rows = list(literal_rows(text))
    assert [row["reference_value"] for row in accepted(rows)] == values
    assert len(rows) == len(values)
    for row in rows:
        extraction = row["extraction"]
        assert text[extraction["character_start"]:extraction["character_end"]] == row["raw_reference"]
        assert "observed_year" not in row and "year" not in row


@pytest.mark.parametrize("value", [
    "https://one.example.org/a,b",
    "https://one.example.org/path;https://two.example.org",
    "https://one.example.org/search?q=foo;https://two.example.org",
    "https://one.example.org/?next=https://two.example.org/",
    "https://one.example.org/Function_(mathematics)",
    "https://one.example.org/data[0]/entry",
    "https://one.example.org/?p=(x,y)",
    "https://one.example.org/a%2Cb",
])
def test_valid_uri_punctuation_and_nested_urls_are_preserved(value):
    row, = list(literal_rows(value))
    assert row["extraction"]["status"] == "accepted"
    assert row["reference_value"] == value and row["hostname"] == "one.example.org"


def test_concatenated_schemes_cannot_create_a_new_hostname():
    text = "https://one.example.orghttps://two.example.org/path"
    rows = list(literal_rows(text))
    assert not accepted(rows)
    row, = rows
    assert row["reason"] == "ambiguous_literal_boundary"
    assert row["extraction"]["status"] == "ambiguous"
    assert row["raw_reference"] == text and "hostname" not in row


@pytest.mark.parametrize("text", [
    "<https://sub.example.\torg/path>",
    '"https://sub.example.\r\n org/path"',
])
def test_closed_uri_envelopes_retain_all_whitespace_separated_fragments(text):
    row, = list(literal_rows(text))
    assert row["extraction"]["status"] == "accepted"
    assert row["reference_value"] == "https://sub.example.org/path"
    assert row["hostname"] == "sub.example.org"
    fragments = row["extraction"]["fragments"]
    assert len(fragments) == 2
    assert "".join(text[a:b] for a, b in fragments) == row["reference_value"]


@pytest.mark.parametrize("text", [
    "<https://exa-\nmple.org/>",
    '"https://exa-\r\n mple.org/"',
    "<https://sub.example.\torg/path",
    "<https://sub.example.\torg/path more text>",
    "<https://sub.example.\norg/path more text>",
    "<https://sub.example.\torg^/path>",
    '"https://sub.example.\r\n org^/path"',
    "<https://sub.example.\n@other.org>",
    "https://sub.example.\torg/path",
    "https://sub.example.\norg/path",
])
def test_ambiguous_wrap_never_publishes_a_joined_or_truncated_host(text):
    rows = list(literal_rows(text))
    assert not accepted(rows)
    assert any(row["reason"] == "ambiguous_literal_line_wrap" for row in rows)
    assert all("hostname" not in row for row in rows)


@pytest.mark.parametrize("body", [
    "见“https://one.example.org”，www.two.example.org。",
    "https://one.example.org;https://two.example.org",
    "(https://one.example.org/)(https://two.example.org/)",
    "<https://sub.example.\torg/path>",
    '"https://sub.example.\r\n org/path"',
    "<https://exa-\r\nmple.org/>",
    "<https://sub.example.\torg^/path>",
    '"https://sub.example.\r\n org^/path"',
    "<https://sub.example.\n@other.org>",
    "https://one.example.orghttps://two.example.org/path",
])
def test_boundaries_preserve_offsets_and_context_at_every_character_cut(body):
    text = "prefix " * 27 + body + " tail" * 27
    expected = scan(text)
    for cut in range(len(text) + 1):
        scanner = LiteralScanner()
        actual = scanner.feed(text[:cut]) + scanner.feed(text[cut:]) + scanner.finish()
        assert actual == expected, (cut, body)
    for size in (1, 2, 7, 19):
        assert scan(text, size) == expected


def html_rows(text, size):
    parser, rows, visible = References(), [], []
    for start in range(0, len(text), size):
        parser.feed(text[start:start + size])
        visible.append(parser.take_visible_text())
        rows.extend(parser.drain_literals())
    parser.close()
    visible.append(parser.take_visible_text())
    rows.extend(parser.drain_literals())
    return rows, "".join(visible), parser


@pytest.mark.parametrize("hidden", [
    '<template><span>https://hidden.example.org/</span></template>',
    '<div hidden><span>https://hidden.example.org/</span></div>',
    '<span hidden="hidden">https://hidden.example.org/</span>',
    '<script>var url="https://hidden.example.org/";</script>',
    '<style>.x { content: "https://hidden.example.org/"; }</style>',
    '<div hidden><em>https://hidden.example.org/</div>',
])
def test_explicit_hidden_html_is_not_visible_body_text(hidden):
    text = hidden + '<input hidden><p>“https://shown.example.org/”</p>'
    expected, visible, parser = html_rows(text, len(text))
    assert [row["hostname"] for row in accepted(expected)] == ["shown.example.org"]
    assert "hidden.example.org" not in visible
    assert parser.ignored_characters > 0
    for size in (1, 2, 7, 19):
        actual, actual_visible, _ = html_rows(text, size)
        assert actual == expected and actual_visible == visible
    for row in expected:
        extraction = row["extraction"]
        assert visible[extraction["character_start"]:extraction["character_end"]] == row["raw_reference"]
        assert extraction["text_nodes"]


@pytest.mark.parametrize("hidden", [
    '<span hidden>omitted</span>', '<template>omitted</template>', '<script>omitted</script>',
])
def test_hidden_html_cannot_glue_two_host_fragments(hidden):
    text = "<p>https://sub.example.co" + hidden + "m/path</p>"
    rows, _, _ = html_rows(text, len(text))
    assert not accepted(rows)
    assert any(row["reason"] == "ambiguous_literal_hidden_boundary" for row in rows)
    for size in (1, 2, 7, 19):
        assert html_rows(text, size)[0] == rows


def test_aria_hidden_does_not_remove_visually_present_text_or_attribute_evidence():
    text = '<p aria-hidden="true">https://visible.example.org/</p><span hidden><a href="https://attribute.example.org/">hidden</a></span>'
    rows, _, parser = html_rows(text, 1)
    assert [row["hostname"] for row in accepted(rows)] == ["visible.example.org"]
    assert parser.refs[0]["raw_reference"] == "https://attribute.example.org/"
    assert parser.refs[0]["anchor_text"] == ""


@pytest.mark.parametrize("fmt,body", [
    ("text", "Published 1996: “https://one.example.org”，www.two.example.org。"),
    ("html", '<template>https://hidden.example.org/</template><p>Published 1996: “https://one.example.org”，www.two.example.org。</p>'),
])
def test_formal_body_adapter_emits_paired_undated_references(fmt, body):
    raw = body.encode()
    task = {"schema": "source-execution-v1", "source_id": "synthetic-boundaries", "origin_family": "fixture-family",
            "source_url": "https://source.example.org/1996/original", "format": fmt,
            "publication_year": 1996, "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}
    manifest, encoded = parse_bytes(task, raw)
    records = [json.loads(line) for line in encoded.splitlines()]
    observations = [row["record"] for row in records if row["record_type"] == "observation"]
    links = [row["record"] for row in records if row["record_type"] == "source_link"]
    assert [row["hostname"] for row in observations] == ["one.example.org", "www.two.example.org"]
    assert len(links) == 2 and manifest["qualified_new_eed"] is None
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False for row in observations)


def test_csv_fields_use_the_same_prose_boundaries_without_generic_date_authority():
    raw = 'notes,date\n“https://one.example.org”；www.two.example.org,1996-01-01\n'.encode()
    rows = list(csv_records(io.BytesIO(raw), {"source_url": "https://source.example.org/catalog.csv"}, lambda *a: None))
    observations = [row for kind, row in rows if kind == "observation"]
    assert [row["hostname"] for row in observations] == ["one.example.org", "www.two.example.org"]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False for row in observations)
    assert len([row for kind, row in rows if kind == "source_link"]) == 2


def test_real_help_display_stream_preserves_typographic_quote_boundaries():
    from creeperman.source_help import help_records
    from test_source_help import make_help

    text = 'Visit “https://one.example.org/”; ‘www.two.example.org’.\0'
    raw = make_help(text=text.encode("cp1252"))
    rows = list(help_records(io.BytesIO(raw), {"publication_year": 1996}, lambda *a: None))
    observations = [row for kind, row in rows if kind == "observation"]
    assert [row["hostname"] for row in observations] == ["one.example.org", "www.two.example.org"]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False for row in observations)
    assert all(row["extraction"]["channel"] == "winhelp_text" for row in observations)


def test_real_pdf_text_stream_preserves_typographic_quote_boundaries():
    pypdf = pytest.importorskip("pypdf")
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
    from creeperman.source_pdf import pdf_records

    writer = pypdf.PdfWriter()
    page = writer.add_blank_page(width=600, height=800)
    font = DictionaryObject({NameObject("/Type"): NameObject("/Font"), NameObject("/Subtype"): NameObject("/Type1"),
        NameObject("/BaseFont"): NameObject("/Helvetica"), NameObject("/Encoding"): NameObject("/WinAnsiEncoding")})
    page[NameObject("/Resources")] = DictionaryObject({NameObject("/Font"):
        DictionaryObject({NameObject("/F1"): writer._add_object(font)})})
    content = DecodedStreamObject()
    text = '1996 directory: “https://one.example.org/”; ‘www.two.example.org’.'
    content.set_data(b"BT /F1 12 Tf 20 760 Td (" + text.encode("cp1252") + b") Tj ET")
    page[NameObject("/Contents")] = writer._add_object(content)
    output = io.BytesIO()
    writer.write(output)
    output.seek(0)
    rows = list(pdf_records(output, {"publication_year": 1996}, lambda *a: None))
    observations = [row for kind, row in rows if kind == "observation"]
    assert [row["hostname"] for row in observations] == ["one.example.org", "www.two.example.org"]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False for row in observations)
    assert all(row["pdf_references"][0]["extraction"]["channel"] == "pdf_text" for row in observations)
