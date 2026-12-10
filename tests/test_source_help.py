"""Synthetic help books; the public Bookshelf inspection is a separate receipt."""
import io
import struct

import pytest

from creeperman.source_help import HelpBook, HelpFormatError, _lz77, help_records


def literal_compressed(raw):
    return b"".join(b"\0" + raw[i:i + 8] for i in range(0, len(raw), 8))


def record(kind, body, *, position, following=0xffffffff, header=b"", text_size=None):
    split = 21 + len(header)
    return struct.pack("<IIIIIB", split + len(body), len(body) if text_size is None else text_size,
                       0xffffffff, following, split, kind) + header + body


def make_help(*, text=b"Type: world wide web\0Access: \0http://www.new.com/path\0",
              compressed=True, crossing=False, two_leaves=False, phrases=None,
              hall=False, cycle=False, appended=b"", format_commands=None, mediaview_sparse=False):
    """Build actual directory pages and topic streams, without a help compiler."""
    title = b"Fixture Internet Directory 1996-97"
    if crossing:
        # Start the display record 14 bytes before a physical block boundary,
        # making even the record header span two independently stored blocks.
        title = b"F" * (4070 - 61)
        compressed = False
    if mediaview_sparse:
        compressed = False
        title = b"F" * (4084 - 61)
    topic_header = struct.pack("<IIIIIII", 0, 0xffffffff, 0xffffffff, 7, 0xffffffff, 0, 0xffffffff) + b"\0" * 12
    first_size = 21 + len(topic_header) + len(title)
    second_position = 16396 if mediaview_sparse else 12 + first_size
    first = record(2, title, position=12, following=second_position, header=topic_header)
    raw_text = b"\x01\x00\0" if phrases is not None else text
    display_runs = [phrases] if phrases is not None else text.split(b"\0")[:-1]
    if format_commands is None:
        format_commands = b"".join(
            b"\xff" if index == len(display_runs) - 1 else
            b"\x80\x01\0" if run.strip().lower() == b"access:" else b"\x82"
            for index, run in enumerate(display_runs))
    # TopicSize, TopicLength, fixed Paragraphinfo, then one command per text run.
    display_header = b"\0\x80\0" + b"\x80\0\0\0\0\0" + format_commands
    second = record(0x20, raw_text, position=second_position,
                    following=12 if cycle else 0xffffffff,
                    header=display_header, text_size=len(phrases) + 1 if phrases is not None else None)
    logical = first + second
    block_size = 4096
    topic = bytearray()
    if compressed:
        encoded = literal_compressed(logical)
        assert len(encoded) <= block_size - 12
        topic.extend(struct.pack("<III", 0xffffffff, 12, 12) + encoded)
        topic.extend(b"\0" * (block_size - len(topic)))
    else:
        for start in range(0, len(logical), block_size - 12):
            data = logical[start:start + block_size - 12]
            first_link = 12 + (start // 4084) * 16384 if mediaview_sparse else 12 + start
            topic.extend(struct.pack("<III", 0xffffffff, first_link, 12) + data)
    system = struct.pack("<HHHIH", 0x036c, 27, 1, 826529239, 4 if compressed else 0)
    system += struct.pack("<HH", 1, 35) + b"Fixture Internet Directory 1996-97\0"
    streams = {"|SYSTEM": system, "|TOPIC": bytes(topic), "|bm0": b"http://binary.example/"}
    if mediaview_sparse:
        streams["|MVINDEX"] = b"synthetic MediaView marker"
    if phrases is not None:
        streams["|Phrases"] = (struct.pack("<HHIHH", 1, 0x100, len(phrases), 4, 4 + len(phrases))
                               + literal_compressed(phrases))
    if hall:
        streams["|PhrIndex"] = b"unsupported synthetic Hall header"
    data, offsets = bytearray(b"\0" * 16), {}
    for name, content in streams.items():
        offsets[name] = len(data)
        data.extend(struct.pack("<IIB", len(content) + 9, len(content), 4) + content)
    directory_offset = len(data)
    entries = sorted(offsets.items())

    def leaf(items, previous=-1, following=-1):
        body = b"".join(name.encode() + b"\0" + struct.pack("<I", offset) for name, offset in items)
        return struct.pack("<Hhhh", 1024 - 8 - len(body), len(items), previous, following) + body + b"\0" * (1024 - 8 - len(body))

    if two_leaves:
        index = struct.pack("<Hhh", 1018, 0, 1) + b"\0" * 1018
        pages = [index, leaf(entries[:1], following=2), leaf(entries[1:], previous=1)]
        levels = 2
    else:
        pages, levels = [leaf(entries)], 1
    tree = struct.pack("<HHH16sHHhHHHI", 0x293b, 0x402, 1024, b"z4", 0, 0, 0, 0xffff,
                       len(pages), levels, len(entries)) + b"".join(pages)
    data.extend(struct.pack("<IIB", len(tree) + 9, len(tree), 4) + tree)
    data[:16] = struct.pack("<IIII", 0x00035f3f, directory_offset, 0xffffffff, len(data))
    return bytes(data) + appended


def parse(raw):
    reports = []
    rows = list(help_records(io.BytesIO(raw), {
        "record_locator": "iso:iso_path:/MEDIA/FIXTURE.M14;1",
        "observed_year": 1996, "publication_year": 1996,
    }, lambda phase, counters: reports.append(counters)))
    return rows, reports[-1]["help_metadata"]


@pytest.mark.parametrize("text,hostname,reason", [
    (b"<https://wrapped.example.\norg/path>\0", "wrapped.example.org", None),
    (b"<www.wrap.exam\nple.org/path>\0", "www.wrap.example.org", None),
    (b"https://wrap.exam\nple.org/path\0", None, "ambiguous_literal_line_wrap"),
])
def test_help_text_uses_shared_wrap_and_ambiguity_rules(text, hostname, reason):
    rows, _ = parse(make_help(text=text))
    observations = [row for kind, row in rows if kind == "observation"]
    if hostname:
        assert [row["hostname"] for row in observations] == [hostname]
        assert observations[0]["observed_year"] is None
        assert observations[0]["extraction"]["reconstruction"]
    else:
        assert observations == []
        assert any(kind == "rejection" and row["reason"] == reason for kind, row in rows)


def test_btree_description_ends_at_nul_not_at_zero_padding():
    raw = bytearray(make_help())
    directory = struct.unpack_from("<I", raw, 4)[0]
    # Real WNSYSRPT.HLP has z4, a NUL, then nonzero heap bytes in this field.
    raw[directory + 15:directory + 31] = b"z4\0" + b"nonzero-fill!"
    rows, metadata = parse(bytes(raw))
    assert [row["hostname"] for kind, row in rows if kind == "observation"] == ["www.new.com"]
    assert metadata["references"] == 1
    raw[directory + 15:directory + 31] = b"z40\0" + b"nonzero-fill"
    with pytest.raises(HelpFormatError, match="B-tree"):
        HelpBook(io.BytesIO(raw))


def test_uncompressed_mediaview_uses_block_header_address_stride():
    rows, metadata = parse(make_help(mediaview_sparse=True))
    assert [row["hostname"] for kind, row in rows if kind == "observation"] == ["www.new.com"]
    assert rows[0][1]["winhelp_topic"]["record_position"] == 16396
    assert rows[0][1]["winhelp_topic"]["block_number"] == 1
    assert metadata["topic_addressing"] == "mediaview_uncompressed_16k_stride"


@pytest.mark.parametrize("statement,expected", [
    (b"VRX1, URL, `2:9744,http://www.example.com/site", "www.example.com"),
    (b"VRX1, URL, `2:9744, http://www.example.com/site", "www.example.com"),
    (b"VRX1, URL, `2:9744,mailto:person@example.com", None),
    (b"OTHER, URL, `2:9744,http://www.example.com/", None),
    (b"!Button,URL(http://www.example.com/)", None),
])
def test_typed_embedded_url_control_is_a_reference_but_arbitrary_macro_is_not(statement, expected):
    embedded = b"\0" * 6 + statement + b"\0"
    command = b"\x86\x05" + struct.pack("<H", (len(embedded) + 16384) << 1) + embedded + b"\xff"
    rows, metadata = parse(make_help(text=b"\0\0", format_commands=command))
    if expected is None:
        assert rows == []
    else:
        assert len(rows) == 1 and rows[0][0] == "observation"
        row = rows[0][1]
        assert row["hostname"] == expected and row["observed_year"] is None
        assert row["reference_role"] == "directory_url_control"
        assert row["winhelp_control"]["statement"].encode() == statement
        assert row["winhelp_control"]["entry_control_id"] == "2:9744"
        assert row["position"][2] == "embedded_url"
        assert metadata["embedded_web_references"] == 1


@pytest.mark.parametrize("compressed", [False, True])
def test_help_directory_topics_retain_access_evidence_and_never_inherit_edition_year(compressed):
    rows, metadata = parse(make_help(compressed=compressed, two_leaves=True))
    assert len(rows) == 1
    kind, row = rows[0]
    assert kind == "observation" and row["original_url"] == "http://www.new.com/path"
    assert row["observed_year"] is None and row["year_evidence_for_target"] is False
    assert row["reference_role"] == "directory_access"
    assert row["winhelp_topic"]["topic_number"] == 7
    assert row["winhelp_topic"]["entry_type"] == "world wide web"
    assert row["winhelp_topic"]["topic_title"] == "Fixture Internet Directory 1996-97"
    assert row["winhelp_topic"]["member_byte_ranges"]
    assert row["winhelp_topic"]["member_locator"] == "iso:iso_path:/MEDIA/FIXTURE.M14;1"
    assert metadata["document_fields"]["title"] == "Fixture Internet Directory 1996-97"
    assert metadata["generation_time_raw"] == 826529239
    assert metadata["references"] == metadata["directory_access_references"] == 1
    assert metadata["topic_headers"] == 1 and metadata["records"] == 2
    assert metadata["macros_executed"] is False


def test_topic_header_and_text_cross_physical_blocks_without_scanning_bitmap_strings():
    rows, _ = parse(make_help(crossing=True))
    row = rows[0][1]
    assert row["hostname"] == "www.new.com"
    assert row["winhelp_topic"]["record_position"] == 4082
    assert len(row["winhelp_topic"]["member_byte_ranges"]) == 2
    assert {r[1]["hostname"] for r in rows} == {"www.new.com"}


def test_topic_body_urls_do_not_inherit_access_role_and_www_spelling_stays_literal():
    rows, metadata = parse(make_help(text=b"Type: world wide web\0Access: \0www.new.com\0"
                                   b"A review mentioning http://other.example/context\0"))
    first, second = [row for _, row in rows]
    assert first["hostname"] == "www.new.com" and first["original_url"] is None
    assert first["reference_role"] == "directory_access"
    assert second["reference_role"] == "reference"
    assert metadata["directory_access_references"] == 1


def test_classic_phrase_dictionary_expands_text_before_url_extraction():
    rows, metadata = parse(make_help(phrases=b"http://phrase.example/"))
    assert [row["hostname"] for _, row in rows] == ["phrase.example"]
    assert metadata["references"] == 1


def test_lz77_overlapping_backreference_and_invalid_distance():
    assert _lz77(b"\x08abc\x02\x30", 9) == b"abcabcabc"
    with pytest.raises(HelpFormatError, match="precedes"):
        _lz77(b"\x01\x00\x00", 100)


def test_invalid_and_unsupported_books_are_explicit_and_cyclic_topics_cannot_loop():
    for raw, message in ((b"not help" * 20, "container"),
                         (make_help(hall=True), "Hall"),
                         (make_help(cycle=True), "cyclic")):
        with pytest.raises(HelpFormatError, match=message):
            parse(raw)


def test_inert_trailing_bytes_do_not_force_a_reject_or_become_references():
    rows, _ = parse(make_help(appended=b"http://trailing.example/"))
    assert {row["hostname"] for _, row in rows} == {"www.new.com"}


def test_topic_cache_keeps_current_blocks_instead_of_rereading_them():
    book = HelpBook(io.BytesIO(make_help()))
    list(book.records())
    assert book.blocks_read == 1


@pytest.mark.parametrize("boundary", [b"\x80\x02\0", b"\x89"])
def test_font_or_hotspot_boundary_cannot_truncate_com_to_a_different_valid_co_host(boundary):
    rows, _ = parse(make_help(text=b"Access: \0http://www.example.co\0m/\0",
                             format_commands=b"\x80\x01\0" + boundary + b"\xff"))
    assert [row["hostname"] for _, row in rows] == ["www.example.com"]
    assert rows[0][1]["original_url"] == "http://www.example.com/"
    assert rows[0][1]["reference_role"] == "directory_access"


def test_unknown_display_commands_fail_with_an_exact_record_location():
    with pytest.raises(HelpFormatError, match=r"topic record \d+: unsupported WinHelp display command: 0x7f"):
        parse(make_help(text=b"http://www.example.co\0m/\0", format_commands=b"\x7f\xff"))


@pytest.mark.parametrize("length_includes_header", [False, True])
@pytest.mark.parametrize("opcode", [b"\xc8", b"\xcc"])
def test_macro_length_layouts_do_not_consume_following_hotspot_or_extract_macro_url(length_includes_header, opcode):
    macro = b"URL(http://ignored.example/)\0"
    length = len(macro) + (3 if length_includes_header else 0)
    commands = b"\x80\x01\0" + opcode + struct.pack("<H", length) + macro + b"\x89\xff"
    rows, _ = parse(make_help(text=b"Access: \0\0http://www.example.com/\0\0", format_commands=commands))
    assert [row["hostname"] for _, row in rows] == ["www.example.com"]
    assert rows[0][1]["reference_role"] == "directory_access"


def test_macro_length_disagreement_is_an_explicit_display_failure():
    commands = b"\xc8\x06\0x\0\xff"
    with pytest.raises(HelpFormatError, match="unsupported WinHelp macro length"):
        parse(make_help(text=b"\0http://www.example.com/\0", format_commands=commands))


@pytest.mark.parametrize("prefix", [b"http://www.example.co", b"www.example.co"])
def test_embedded_object_inside_an_address_cannot_create_a_shorter_valid_host(prefix):
    picture = b"\x86\x03\x08\x80\0\0\0\0"
    rows, metadata = parse(make_help(text=b"Access: \0" + prefix + b"\0m/\0",
                                    format_commands=b"\x80\x01\0" + picture + b"\xff"))
    assert len(rows) == 1 and rows[0][0] == "rejection"
    assert rows[0][1]["reason"] == "winhelp_reference_intersects_embedded_object"
    assert "record_position" in rows[0][1]["winhelp_topic"]
    assert metadata["references_touching_embedded_objects"] == 1


def test_hc30_relative_physical_link_crosses_header_but_topicpos_counts_payload():
    first = record(2, b"x" * (2036 - 21), position=12, following=2048)
    second = record(2, b"second", position=2048)
    payload = (struct.pack("<III", 0xffffffff, 12, 12) + first
               + struct.pack("<III", 12, 2048, 2048) + second)
    # Exercise the real block/linked-record implementation with only the
    # container directory out of scope for this HC30 address calculation.
    book = HelpBook.__new__(HelpBook)
    book.stream = io.BytesIO(payload)
    book.size = book.topic_size = len(payload)
    book.topic_offset = 0
    book.minor, book.block_size, book.logical_size = 15, 2048, 2036
    book.compressed, book.phrases, book.blocks_read = False, None, 0
    from collections import OrderedDict
    book.blocks = OrderedDict()
    rows = list(book.records())
    assert [row["position"] for row in rows] == [12, 2048]
    assert rows[1]["text"] == b"second"
