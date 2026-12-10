"""Retain compact document evidence without changing URL records or their years."""
import io
import json

from creeperman import source_document_metadata as metadata
from creeperman.core import canonical
from creeperman.source_execution import _html, _text, parse_to_file
from test_source_execution import parse, task
from test_source_media import iso_file


def test_zero_link_html_preserves_title_and_literal_imprint_with_positions():
    raw = b'<html>\n<title>Directory for Kids &amp; Parents</title>\n<p>Copyright <b>1997</b> Publisher</p></html>'
    manifest, rows = parse(raw, "html")
    assert rows == [] and manifest["stats"] == {"records": 0, "observations": 0, "source_links": 0, "rejected": 0}
    document = manifest["document_metadata"]
    assert document["title"] == {"text": "Directory for Kids & Parents", "position": ["html", 2, 0], "truncated": False}
    assert document["year_evidence_for_target"] is False
    assert document["date_semantics"] == "document_text_unreviewed"
    cue, = document["date_cues"]
    assert "Copyright <b>1997</b> Publisher" in cue["text"]
    assert raw.decode()[cue["position"][1]:cue["position"][1] + len(cue["text"])] == cue["text"]
    assert raw.decode()[cue["cue_position"][1]:].startswith("Copyright")


def test_text_cue_survives_chunk_boundary_and_summary_is_bounded():
    raw = (("x" * (65536 - 5)) + "Copyright 1996, First edition.\n" +
           "".join("z" * 400 + f"\nPublished 199{n}: edition {n}.\n" for n in range(8))).encode()
    manifest, rows = parse(raw, "text")
    document = manifest["document_metadata"]
    assert rows == [] and document["title"] is None
    assert len(document["date_cues"]) == metadata.DATE_CUES and document["date_cue_limit_reached"]
    assert "Copyright 1996" in document["date_cues"][0]["text"]
    for cue in document["date_cues"]:
        assert len(cue["text"]) <= metadata.BEFORE_CUE + metadata.AFTER_CUE + 16
        offset = cue["position"][1]
        assert raw.decode()[offset:offset + len(cue["text"])] == cue["text"]
    ordinary, _ = parse(b"The web in 1996 and 1997.\n", "text")
    assert "document_metadata" not in ordinary
    titled, _ = parse(b"<title>" + b"X" * 2000 + b"</title>", "html")
    assert len(titled["document_metadata"]["title"]["text"]) == metadata.TITLE_CHARACTERS
    assert titled["document_metadata"]["title"]["truncated"]


def test_existing_html_and_text_streams_are_consumed_once_without_seeking():
    class Once(io.BytesIO):
        consumed = 0

        def read(self, size=-1):
            data = super().read(size)
            self.consumed += len(data)
            return data

        def seek(self, *args):
            raise AssertionError("document metadata must not reread the member")

    for fmt, parser, raw in (("html", _html, b'<title>1997 edition</title><a href="http://one.com/">entry</a>'),
                              ("text", _text, b"Published 1996. http://one.com/\n")):
        stream, reports = Once(raw), []
        rows = list(parser(stream, task(raw, fmt), lambda phase, fields: reports.append(fields)))
        assert stream.consumed == len(raw)
        assert any("document_metadata" in fields for fields in reports)
        assert [kind for kind, _ in rows].count("observation") == 1
        assert [kind for kind, _ in rows].count("source_link") == 1
        assert all(row.get("observed_year") is None for _, row in rows)


def test_iso_keeps_zero_link_member_evidence_once_and_reports_omission_budget(tmp_path, monkeypatch):
    files = [("/TITLE.HTM;1", b"<title>Kids directory</title>"),
             ("/README.TXT;1", b"First edition, published 1997.\n"),
             ("/DATES.TXT;1", b"A story about 1996 and 1997.\n"),
             ("/LINK.HTM;1", b'<a href="http://one.com/">entry</a>')]
    original = iso_file(tmp_path, files)
    raw, output = original.read_bytes(), tmp_path / "result.jsonl"
    manifest = parse_to_file(task(raw, "iso9660"), original, output)
    summary = manifest["media_metadata"]["document_members"]
    assert manifest["media_metadata"]["parsed_member_formats"] == {"html": 2, "text": 2}
    assert manifest["stats"] == {"records": 2, "observations": 1, "source_links": 1, "rejected": 0}
    assert "document_metadata" not in manifest
    assert summary["omitted_members"] == 0
    assert {item["media_member"]["member_path"] for item in summary["members"]} == {"/TITLE.HTM;1", "/README.TXT;1"}
    assert sum(len(canonical(item)) for item in summary["members"]) == summary["retained_bytes"]
    expected = dict(files)
    for item in summary["members"]:
        member = item["media_member"]
        assert b"".join(raw[start:start + size] for start, size in member["byte_ranges"]) == expected[member["member_path"]]
        assert item["body_offset"] == 0
    original_rows = output.read_bytes()
    monkeypatch.setattr(metadata, "MEMBER_METADATA_BYTES", summary["retained_bytes"] - 1)
    bounded = parse_to_file(task(raw, "iso9660"), original, output)
    cap = bounded["media_metadata"]["document_members"]
    assert len(cap["members"]) == cap["omitted_members"] == 1
    assert cap["retained_bytes"] <= cap["max_retained_bytes"]
    assert bounded["stats"] == manifest["stats"] and output.read_bytes() == original_rows
    original.unlink()
    assert all(item["document"]["year_evidence_for_target"] is False for item in summary["members"])
    assert all(json.loads(line)["record"].get("observed_year") is None for line in original_rows.splitlines())
