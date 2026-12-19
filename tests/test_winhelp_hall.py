"""HCW 4.0 synthetic streams through the normal WinHelp and archive readers."""
import io
import json
import struct

import pytest

from creeperman.source_execution import parse_bytes
from creeperman.source_help import HelpBook, HelpFormatError
from test_source_help import literal_compressed, parse, record
from test_source_media import task
from test_source_package_members import bound, container


URL = b"http://hall.example/"


def _index(phrases, packed, width=3):
    # Each length minus one is a unary quotient followed by low bits.
    bits = ""
    for phrase in phrases:
        high, low = divmod(len(phrase) - 1, 1 << width)
        bits += "1" * high + "0" + f"{low:0{width}b}"[::-1]
    lengths = int(bits[::-1], 2).to_bytes(4 * ((len(bits) + 31) // 32), "little")
    bitmap = b"\xff" * (4 * ((len(phrases) + 31) // 32))
    header = struct.pack("<6I2H", 1, len(phrases), len(lengths) + len(bitmap),
                         sum(map(len, phrases)), len(packed), 0, width, 0x4a00)
    return header + lengths + bitmap


def _book(*, phrases=(URL,), body=b"\0\x0f", decoded=len(URL) + 1, image=None,
          index=None, prefix=b"", first=None, following=0xffffffff, compressed=False):
    if image is None:
        image = b"".join(phrases)
    if index is None:
        index = _index(phrases, image)
    # No dummy topic records in the padding before the first link.
    first = 12 + len(prefix) if first is None else first
    display = record(0x20, body, position=first, following=following, text_size=decoded,
                     header=b"\0\x80\0" + b"\x80\0\0\0\0\0\xff")
    payload = prefix + display
    if compressed:
        payload = literal_compressed(payload)
    streams = {
        "|PhrImage": image, "|PhrIndex": index,
        "|SYSTEM": struct.pack("<HHHIH", 0x036c, 33, 1, 826529239, 4 if compressed else 0),
        "|TOPIC": struct.pack("<III", 0xffffffff, first, 0) + payload,
    }
    data, entries = bytearray(16), bytearray()
    for name, content in sorted(streams.items()):
        entries += name.encode() + b"\0" + struct.pack("<I", len(data))
        data += struct.pack("<IIB", len(content) + 9, len(content), 4) + content
    unused = 1024 - 8 - len(entries)
    tree = (struct.pack("<HHH16sHHhHHHI", 0x293b, 0x402, 1024, b"z4", 0, 0, 0, 0xffff,
                        1, 1, len(streams)) + struct.pack("<Hhhh", unused, len(streams), -1, -1)
            + entries + bytes(unused))
    directory = len(data)
    data += struct.pack("<IIB", len(tree) + 9, len(tree), 4) + tree
    struct.pack_into("<IIII", data, 0, 0x35f3f, directory, 0xffffffff, len(data))
    return bytes(data)


@pytest.mark.parametrize("compressed", [False, True])
def test_hall_uses_first_link_and_retains_stream_ranges_and_year_scope(compressed):
    # A bogus header at byte 12 used to send the reader beyond the stream.
    padding = struct.pack("<IIIIIB", 100_000, 1, 0, 0, 21, 2)
    raw = _book(prefix=padding, compressed=compressed, image=literal_compressed(URL))
    rows, metadata = parse(raw)
    (kind, row), = rows
    assert kind == "observation" and row["original_url"] == URL.decode()
    assert row["observed_year"] is None and row["year_evidence_for_target"] is False
    topic = row["winhelp_topic"]
    assert topic["record_position"] == 12 + len(padding)
    assert set(topic["hall_stream_ranges"]) == {"|PhrImage", "|PhrIndex"}
    offset, size = topic["hall_stream_ranges"]["|PhrImage"]
    assert raw[offset:offset + size] == literal_compressed(URL)
    assert metadata["topic_blocks_read"] == metadata["records"] == 1


def test_hall_two_byte_indexes_cross_words_literal_spaces_nulls_and_plain_runs():
    phrases = [b"unused"] * 128 + [b"http://", b"hall.example/"]
    encoded = b"\x01\x00\x01\x01\x17\x1bnews\x1f"
    plain = URL + b"  news\0\0"
    book = HelpBook(io.BytesIO(_book(phrases=phrases, body=encoded, decoded=len(plain))))
    assert next(book.records())["text"] == plain
    # Short LinkData2 records remain literal in a phrase-compressed file.
    assert book.text(b"\x01\x00", 2) == b"\x01\x00"


def test_hall_real_lz77_reference_and_declared_image_boundary():
    packed = b"\x08abc\x02\x30"
    book = HelpBook(io.BytesIO(_book(phrases=[b"abcabcabc"], image=packed)))
    assert book.text(b"\0", 9) == b"abcabcabc"
    with pytest.raises(HelpFormatError, match="image expansion"):
        HelpBook(io.BytesIO(_book(phrases=[b"abcabcab"], image=packed)))


@pytest.mark.parametrize("body,expected,message", [
    (b"\x01", 7, "truncated.*reference"),
    (b"\x02", 7, "unknown.*reference"),
    (b"\x1bq", 7, "truncated.*literal"),
    (b"\x0f", 7, "incomplete.*text"),
    (b"\0", 7, "exceeds declared"),
    (b"\0", 0xffffffff, "expansion budget"),
])
def test_hall_rejects_incomplete_or_oversized_records(body, expected, message):
    with pytest.raises(HelpFormatError, match=message):
        parse(_book(body=body, decoded=expected))


@pytest.mark.parametrize("offset,value", [(0, 2), (4, 0xffffffff), (12, 0xffffffff),
                                          (12, 3), (16, 1), (24, 0)])
def test_hall_invalid_header_or_dictionary_is_not_partial_success(offset, value):
    index = bytearray(_index([URL], URL))
    struct.pack_into("<I", index, offset, value)
    with pytest.raises(HelpFormatError, match="Hall"):
        parse(_book(index=index))


def test_hall_search_bitmap_is_not_an_extension_of_the_phrase_lengths():
    index = _index([URL], URL)
    with pytest.raises(HelpFormatError, match="truncated.*index"):
        parse(_book(index=index[:28] + b"\xff" * 4 + b"\x00" * 4))


def test_hall_oversized_record_does_not_fetch_following_blocks():
    raw = bytearray(_book())
    book = HelpBook(io.BytesIO(raw))
    struct.pack_into("<I", raw, book.topic_offset + 12, 0xffffffff)
    with pytest.raises(HelpFormatError, match="expansion budget"):
        parse(raw)


@pytest.mark.parametrize("options", [{"first": 0}, {"first": 5000}, {"following": 5000}])
def test_invalid_topic_pointers_remain_failures(options):
    with pytest.raises(HelpFormatError, match="first topic|outside its stream"):
        parse(_book(**options))


@pytest.mark.parametrize("archive", [False, True])
def test_hall_extraction_preserves_acquisition_and_nested_locator(archive):
    raw = _book(phrases=(URL, b"http://unused.example/"))
    if archive:
        raw = container("zip-deflated", [("sub/book.hlp", raw)])
        spec = bound(raw, "zip-deflated")
    else:
        spec = task(raw, schema="source-execution-v1", format="winhelp", source_url="https://fixture.example/book.hlp")
    manifest, result = parse_bytes(spec, raw)
    assert manifest["input"] == spec["input"]
    item, = [json.loads(line)["record"] for line in result.splitlines()
             if json.loads(line)["record_type"] == "observation"]
    assert item["hostname"] == "hall.example"
    if archive:
        assert item["archive_member"]["member_name"] == "sub/book.hlp"


def test_hall_native_inspection_uses_display_text_not_unreferenced_dictionary_or_file_year():
    from creeperman.source_native_trial import inspect
    from test_source_native_trial import task as trial

    visible = b"Internet Directory 1997 edition"
    raw = _book(phrases=(visible, b"Internet Directory 1998 edition"), decoded=len(visible) + 1)
    result = inspect(io.BytesIO(raw), trial("winhelp", "book.hlp"))
    assert result["evidence"]["year"] == 1997
    assert result["evidence"]["winhelp_topic"]["record_position"] == 12
    assert result["qualified_new_eed"] is None
