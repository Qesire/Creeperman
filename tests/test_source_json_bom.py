"""JSON signatures belong to the original, never to a metadata scalar."""
from codecs import BOM_UTF8
import gzip
import io
import json
import zipfile

import pytest

from creeperman.source_execution import parse_bytes, parse_stream_to_file, parse_to_file
from creeperman.source_media import json_records
from test_source_stream_parser import Fragmented, completed, task


pytest.importorskip("ijson")
JSON = b'{"url":"https://metadata.example/a","year":1998}'


class ShortReads:
    """Non-seekable producer which can split even a three-byte signature."""

    def __init__(self, data, width):
        self.stream = io.BytesIO(data)
        self.width = width

    def read(self, size):
        assert 0 <= size <= 65536
        return self.stream.read(min(size, self.width))


@pytest.mark.parametrize("width", [1, 2, 4096])
@pytest.mark.parametrize("prefix", [b"", BOM_UTF8])
def test_only_leading_signature_is_consumed(prefix, width):
    body = b'{"a/b~":"https://first.example/","a/b~":"x' + BOM_UTF8 + b' https://second.example/"}'
    raw = prefix + body
    reader = ShortReads(raw, width)
    values = [row for _, row in json_records(reader, {}, lambda *_: None)]
    assert [v["json_pointer"] for v in values] == ["/a~1b~0", "/a~1b~0"]
    assert [v["json_scalar"] for v in values] == [2, 4]
    assert values[1]["surrounding_context"] == "x\ufeff https://second.example/"
    assert values[1]["position"][-1] == 3
    assert not reader.stream.closed and reader.stream.tell() == len(raw)


def test_signature_does_not_require_reading_to_eof():
    raw = BOM_UTF8 + b'["https://first.example/",' + b'null,' * 50000 + b'null]'
    reader = ShortReads(raw, 1024)
    records = json_records(reader, {}, lambda *_: None)
    assert next(records)[1]["url"] == "https://first.example/"
    assert reader.stream.tell() < len(raw)
    assert not list(records)


@pytest.mark.parametrize("raw", [
    BOM_UTF8, BOM_UTF8[:1], BOM_UTF8[:2], BOM_UTF8 * 2 + JSON, b" " + BOM_UTF8 + JSON,
    b"\xff\xfe" + JSON, BOM_UTF8 + JSON + b"{}", BOM_UTF8 + JSON + BOM_UTF8,
])
def test_malformed_prefix_or_suffix_still_fails(raw):
    with pytest.raises(ValueError, match="invalid JSON metadata"):
        list(json_records(ShortReads(raw, 1), {}, lambda *_: None))


def _package(body):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as package:
        package.writestr("manifest.json", body)
    return stream.getvalue()


def test_deflated_member_preserves_binding_and_failed_suffix_cannot_publish(tmp_path):
    original, output = tmp_path / "original", tmp_path / "result.jsonl"
    raw = _package(BOM_UTF8 + JSON)
    original.write_bytes(raw)
    bound = task(raw, "archive-zip")
    manifest = parse_to_file(bound, original, output)
    published = output.read_bytes()
    row = json.loads(published)
    assert row["input"] == bound["input"] and row["record_type"] == "source_link"
    assert row["record"]["archive_member"]["member_bytes"] == len(BOM_UTF8 + JSON)
    assert row["record"]["observed_year"] is None and not row["record"]["year_evidence_for_target"]
    assert manifest["qualified_new_eed"] is None
    bad = _package(BOM_UTF8 + JSON + b" " * 100000 + b"[]")
    original.write_bytes(bad)
    with pytest.raises(ValueError, match="invalid JSON metadata"):
        parse_to_file(task(bad, "archive-zip"), original, output)
    assert output.read_bytes() == published


@pytest.mark.parametrize("compressed", [False, True])
def test_streamed_original_hash_includes_signature_and_optional_gzip(tmp_path, compressed):
    raw = BOM_UTF8 + JSON
    if compressed:
        raw = gzip.compress(raw, mtime=0)
    original, output = tmp_path / "source", tmp_path / "result.jsonl"
    original.write_bytes(raw)
    bound = task(raw, "json-metadata")
    expected, result = parse_bytes(bound, raw)
    with Fragmented(raw) as reader:
        actual = parse_stream_to_file(bound, reader, output, finalize_input=lambda: completed(original))
        assert not reader.closed
    assert actual == expected and output.read_bytes() == result
    assert json.loads(result)["input"] == bound["input"]
