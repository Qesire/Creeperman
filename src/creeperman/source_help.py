"""Read WinHelp / MediaView topic text without running archived programs.

The container and LZ77 layout follow the HelpDeco author's format notes:
https://github.com/pmachapman/helpdeco/blob/master/helpfile.txt
This is an independent reader, with no HelpDeco code or binary dependency.
It reads named streams and linked topic records, not arbitrary binary strings.
Document compilation dates and edition titles are retained as source metadata;
they never supply the year of a referenced website.
"""
from __future__ import annotations

from collections import Counter, OrderedDict
import io
import re
import struct

from .extract import clue
from .source_text import literal_rows, observation


class HelpFormatError(ValueError):
    """The original is not a supported, structurally readable help book."""


class _Display:
    """Consume the formatting stream alongside its NUL-delimited text runs."""

    def __init__(self, raw):
        self.raw, self.offset = raw, 0

    def take(self, count):
        start = self.offset
        self.offset += count
        if count < 0 or self.offset > len(self.raw):
            raise HelpFormatError("truncated WinHelp display command")
        return self.raw[start:self.offset]

    def byte(self):
        return self.take(1)[0]

    def word(self):
        return int.from_bytes(self.take(2), "little")

    def short(self, *, signed=False):
        first = self.byte()
        if first & 1:
            value = (first >> 1) + 128 * self.byte()
            return value - 16384 if signed else value
        return (first >> 1) - 64 if signed else first >> 1

    def long(self, *, signed=False):
        first = self.word()
        if first & 1:
            value = (first >> 1) + 32768 * self.word()
            return value - 67108864 if signed else value
        return (first >> 1) - 16384 if signed else first >> 1

    def paragraph(self):
        self.take(4)
        flags = self.word()
        if flags & 1:
            self.long()
        for bit in range(1, 7):
            if flags & (1 << bit):
                self.short()
        if flags & 0x100:
            self.take(3)
        if flags & 0x200:
            count = self.short(signed=True)
            if count < 0:
                raise HelpFormatError("invalid WinHelp tab count")
            for _ in range(count):
                if self.short() & 0x4000:
                    self.short()


def _display_text(record, embedded_objects=None):
    """Reconstruct display runs; font/hotspot changes are not word breaks.

    An embedded object remains U+FFFC, which reference extraction treats as
    ambiguous if it touches a URL. No guessed whitespace or hostname repair
    is inserted around formatting-only boundaries.
    """
    commands = _Display(record["header"])
    kind, raw = record["kind"], record["text"]
    position, output = 0, []
    try:
        commands.long()
        if kind in (0x20, 0x23):
            commands.short()
        if kind == 0x23:
            columns, table_type = commands.byte(), commands.byte()
            if table_type in (0, 2):
                commands.take(2)
            elif table_type not in (1, 3):
                raise HelpFormatError(f"unsupported WinHelp table type: {table_type}")
            commands.take(4 * columns)
        while commands.offset < len(commands.raw):
            if kind == 0x23:
                column = commands.word()
                if column == 0xffff:
                    break
                commands.take(3)
            commands.paragraph()
            while True:
                end = raw.find(b"\0", position)
                if end < 0:
                    raise HelpFormatError("WinHelp display run lacks a terminator")
                output.append(raw[position:end].decode("cp1252", errors="replace"))
                position = end + 1
                opcode = commands.byte()
                if opcode == 0xff:
                    output.append("\n")
                    break
                if opcode == 0x80:
                    commands.take(2)
                elif opcode in (0x81, 0x82):
                    output.append("\n")
                elif opcode == 0x83:
                    output.append("\t")
                elif opcode in (0x89, 0x8c):
                    pass
                elif opcode == 0x8b:
                    output.append("\N{NO-BREAK SPACE}")
                elif opcode in (0x20, 0x21):
                    commands.take(4 if opcode == 0x20 else 2)
                    output.append("\N{OBJECT REPLACEMENT CHARACTER}")
                elif opcode in (0x86, 0x87, 0x88):
                    embedded_type = commands.byte()
                    size = commands.long(signed=True)
                    if embedded_type == 0x22:
                        commands.short()
                    elif embedded_type not in (3, 5):
                        raise HelpFormatError(f"unsupported WinHelp embedded-object type: {embedded_type}")
                    object_offset = commands.offset
                    object_bytes = commands.take(size)
                    if embedded_type == 5 and embedded_objects is not None and len(object_bytes) >= 7:
                        # An embedded window is three shorts followed by a
                        # terminated DLLName,WindowClass,Param string. Retain
                        # this field structurally; never execute a DLL/macro.
                        end = object_bytes.find(b"\0", 6)
                        if end >= 6:
                            embedded_objects.append({"header_offset": object_offset,
                                "bytes": len(object_bytes),
                                "statement": object_bytes[6:end].decode("cp1252", errors="replace")})
                    output.append("\N{OBJECT REPLACEMENT CHARACTER}")
                elif opcode in (0xc8, 0xcc):
                    length = commands.word()
                    end = commands.raw.find(b"\0", commands.offset, commands.offset + length)
                    size = end - commands.offset + 1
                    # The format notes include the three-byte command header
                    # in Length. The measured Bookshelf MediaView file stores
                    # the terminated string length itself. Its actual NUL
                    # boundary selects either layout without consuming the
                    # following display command. Macro text is never executed
                    # or treated as a visible website reference.
                    if end < 0 or size not in (length, length - 3):
                        raise HelpFormatError("unsupported WinHelp macro length or terminator")
                    commands.take(size)
                elif opcode in (0xe0, 0xe1, 0xe2, 0xe3, 0xe6, 0xe7):
                    commands.take(4)
                elif opcode in (0xea, 0xeb, 0xee, 0xef):
                    commands.take(commands.word())
                else:
                    raise HelpFormatError(f"unsupported WinHelp display command: 0x{opcode:02x}")
            if kind != 0x23:
                break
        if any(raw[position:]):
            raise HelpFormatError("WinHelp display text exceeds its formatting stream")
    except HelpFormatError as exc:
        raise HelpFormatError(f"topic record {record['position']}: {exc}") from exc
    return "".join(output)


def _embedded_web_control(embedded):
    """Read the named URL field of the measured VRX1 URL window class.

    A URL inside an arbitrary macro, DLL name or binary object is not a link.
    These controls have an explicit class plus entry-id,address parameter;
    news/mail/telnet controls remain outside website reference extraction.
    """
    pieces = embedded["statement"].split(",", 2)
    if len(pieces) != 3 or [piece.strip().casefold() for piece in pieces[:2]] != ["vrx1", "url"]:
        return None
    parameter = pieces[2].strip()
    if not parameter.startswith("`"):
        return None
    parameter = parameter[1:-1] if parameter.endswith("'") else parameter[1:]
    entry, separator, reference = parameter.partition(",")
    if not separator or re.fullmatch(r"[0-9]+:[0-9]+", entry) is None:
        return None
    return {**embedded, "library": pieces[0].strip(), "window_class": pieces[1].strip(),
            "entry_control_id": entry, "raw_reference": reference, "url": reference.strip()}


def _lz77(raw, limit):
    """Expand one independent help block; the format uses 12-bit distances."""
    output = bytearray()
    offset = 0
    while offset < len(raw) and len(output) < limit:
        flags = raw[offset]
        offset += 1
        for bit in range(8):
            if offset >= len(raw) or len(output) >= limit:
                break
            if flags & (1 << bit):
                if offset + 2 > len(raw):
                    raise HelpFormatError("truncated WinHelp LZ77 token")
                token = int.from_bytes(raw[offset:offset + 2], "little")
                offset += 2
                distance, count = (token & 0xfff) + 1, (token >> 12) + 3
                if distance > len(output):
                    raise HelpFormatError("WinHelp LZ77 reference precedes its block")
                for _ in range(min(count, limit - len(output))):
                    output.append(output[-distance])
            else:
                output.append(raw[offset])
                offset += 1
    return bytes(output)


class _HallPhrases:
    """HCW 4.0 |PhrIndex lengths and |PhrImage data, as in the format notes.

    The dictionary and a single expanded record are materialized in memory.
    Bound both before allocation, including on malformed, externally supplied
    sizes. Ordinary blocks and the classic |Phrases format use their own layout.
    """

    _MAX_BYTES = 16 * 1024 * 1024

    def __init__(self, book):
        self.ranges = {name: list(book.file_info(book.entries[name])) for name in ("|PhrIndex", "|PhrImage")}
        index_offset, index_size = self.ranges["|PhrIndex"]
        image_offset, image_size = self.ranges["|PhrImage"]
        if not 28 <= index_size <= self._MAX_BYTES or not 0 < image_size <= self._MAX_BYTES:
            raise HelpFormatError("invalid WinHelp Hall stream sizes")
        index = book.read(index_offset, index_size)
        magic, count, _, size, packed, reserved, flags, _ = struct.unpack_from("<6I2H", index)
        width = flags & 15
        # The largest two-byte phrase token is FD FF, addressing entry 16511.
        if (magic != 1 or reserved or not 1 <= width <= 5 or not 1 <= count <= 16512
                or packed != image_size or not count <= size <= self._MAX_BYTES):
            raise HelpFormatError("invalid WinHelp Hall dictionary header")

        # Little-endian bit stream of positive lengths. The following
        # word-aligned per-phrase search flags are not length data.
        bit = 28 * 8
        end = (index_size - (count + 7) // 8) // 4 * 32

        def take_bit():
            nonlocal bit
            if bit >= end:
                raise HelpFormatError("truncated WinHelp Hall phrase index")
            value = (index[bit // 8] >> (bit % 8)) & 1
            bit += 1
            return value

        self.offsets = [0]
        for _ in range(count):
            length = 1
            while take_bit():
                length += 1 << width
                if length > 0xffff:
                    raise HelpFormatError("invalid WinHelp Hall phrase length")
            for shift in range(width):
                length += take_bit() << shift
            stop = self.offsets[-1] + length
            if length > 0xffff or stop > size:
                raise HelpFormatError("invalid WinHelp Hall phrase boundaries")
            self.offsets.append(stop)
        if self.offsets[-1] != size:
            raise HelpFormatError("incomplete WinHelp Hall dictionary")
        image = book.read(image_offset, image_size)
        # Decode one byte past the declared length to detect oversize output
        # instead of silently cutting the final backreference to fit.
        if packed != size:
            image = _lz77(image, size + 1)
            if len(image) != size:
                raise HelpFormatError("invalid WinHelp Hall image expansion")
        self.image = memoryview(image)

    def expand(self, raw, expected):
        output, cursor = bytearray(), 0
        while cursor < len(raw):
            token = raw[cursor]
            cursor += 1
            if token & 3 != 3:
                if token & 1:
                    if cursor == len(raw):
                        raise HelpFormatError("truncated WinHelp Hall phrase reference")
                    number = 128 + (token >> 2) * 256 + raw[cursor]
                    cursor += 1
                else:
                    number = token >> 1
                if number + 1 >= len(self.offsets):
                    raise HelpFormatError("unknown WinHelp Hall phrase reference")
                piece = self.image[self.offsets[number]:self.offsets[number + 1]]
            elif token & 7 == 3:
                stop = cursor + (token >> 3) + 1
                if stop > len(raw):
                    raise HelpFormatError("truncated WinHelp Hall literal")
                piece, cursor = raw[cursor:stop], stop
            else:
                piece = (b"\0" if token & 8 else b" ") * ((token >> 4) + 1)
            if len(output) + len(piece) > expected:
                raise HelpFormatError("WinHelp Hall expansion exceeds declared text")
            output.extend(piece)
        if len(output) != expected:
            raise HelpFormatError("incomplete WinHelp Hall text")
        return bytes(output)


class HelpBook:
    """A seekable view: small directories and a bounded cache of topic blocks."""

    def __init__(self, stream):
        self.stream = stream
        stream.seek(0, io.SEEK_END)
        self.size = stream.tell()
        magic, directory, _, declared_size = struct.unpack("<IIII", self.read(0, 16))
        if magic != 0x00035f3f or not 16 <= declared_size <= self.size:
            raise HelpFormatError("not a complete WinHelp/MediaView container")
        self.size = declared_size
        self.entries = self._directory(directory)
        if not {"|SYSTEM", "|TOPIC"}.issubset(self.entries):
            raise HelpFormatError("WinHelp container lacks SYSTEM or TOPIC stream")
        self.system = self._system()
        self.minor = self.system["minor_version"]
        flags = self.system["flags"]
        if self.minor not in (15, 16, 21, 27, 33):
            raise HelpFormatError(f"unsupported WinHelp version: {self.minor}")
        if self.minor > 16 and flags not in (0, 4, 8):
            raise HelpFormatError(f"unsupported WinHelp topic compression flags: {flags}")
        self.block_size = 2048 if self.minor <= 16 or flags == 8 else 4096
        self.compressed = self.minor > 16 and flags in (4, 8)
        self.logical_size = 16384 if self.compressed else self.block_size - 12
        self.topic_offset, self.topic_size = self.file_info(self.entries["|TOPIC"])
        self.topic_addressing = "standard"
        if (not self.compressed and self.minor > 16 and "|MVINDEX" in self.entries
                and self.topic_size >= self.block_size + 12):
            first_link = struct.unpack("<III", self.read(self.topic_offset + self.block_size, 12))[1]
            # Viewer 2 books can retain the compiler's 16 KiB TOPICPOS stride
            # after their blocks have been expanded to plain 4 KiB payloads.
            # HARLNET.MVB demonstrates this in the second block's own header.
            # Identify the address space from that header, not a filename/year.
            if 16384 + 12 <= first_link < 16384 + self.block_size:
                self.logical_size = 16384
                self.topic_addressing = "mediaview_uncompressed_16k_stride"
        self.blocks = OrderedDict()
        self.phrases = self._phrases()
        self.blocks_read = 0

    def read(self, offset, length):
        if offset < 0 or length < 0 or offset + length > self.size:
            raise HelpFormatError("WinHelp extent is outside its member")
        self.stream.seek(offset)
        raw = self.stream.read(length)
        if len(raw) != length:
            raise HelpFormatError("truncated WinHelp extent")
        return raw

    def file_info(self, offset):
        reserved, used, _ = struct.unpack("<IIB", self.read(offset, 9))
        if reserved < used + 9 or offset + reserved > self.size:
            raise HelpFormatError("invalid WinHelp internal stream extent")
        return offset + 9, used

    def internal(self, name):
        offset, length = self.file_info(self.entries[name])
        return self.read(offset, length)

    def _directory(self, offset):
        start, length = self.file_info(offset)
        header = self.read(start, 38)
        magic, _, page_size, shape, _, _, root, _, pages, levels, _ = struct.unpack(
            "<HHH16sHHhHHHI", header)
        # The B-tree key description is a terminated string in a fixed field.
        # HC31 leaves uninitialised bytes after its first NUL (measured in the
        # AT&T WNSYSRPT.HLP on the Harley Hahn 1997 CD). They are not part of
        # the description and do not invalidate a structurally sound tree.
        if (magic != 0x293b or shape.split(b"\0", 1)[0] != b"z4" or page_size < 8
                or not 1 <= levels <= pages or 38 + pages * page_size > length):
            raise HelpFormatError("invalid WinHelp directory B-tree")

        def page(number):
            if not 0 <= number < pages:
                raise HelpFormatError("WinHelp directory page is outside its stream")
            return self.read(start + 38 + number * page_size, page_size)

        number = root
        for _ in range(levels - 1):
            number = struct.unpack_from("<h", page(number), 4)[0]
        entries, visited = {}, set()
        while number != -1:
            if number in visited:
                raise HelpFormatError("cyclic WinHelp directory")
            visited.add(number)
            raw = page(number)
            unused, count, _, following = struct.unpack_from("<Hhhh", raw)
            stop, cursor = page_size - unused, 8
            if count < 0 or stop < cursor:
                raise HelpFormatError("invalid WinHelp directory leaf")
            for _ in range(count):
                end = raw.find(b"\0", cursor, stop)
                if end < cursor or end + 5 > stop:
                    raise HelpFormatError("truncated WinHelp directory entry")
                name = raw[cursor:end].decode("cp1252")
                entries[name] = struct.unpack_from("<I", raw, end + 1)[0]
                cursor = end + 5
            number = following
        return entries

    def _system(self):
        raw = self.internal("|SYSTEM")
        if len(raw) < 12:
            raise HelpFormatError("truncated WinHelp SYSTEM header")
        magic, minor, major, generated, flags = struct.unpack_from("<HHHIH", raw)
        if magic != 0x036c or major != 1:
            raise HelpFormatError("invalid WinHelp SYSTEM header")
        fields = {}
        if minor <= 16:
            fields["title"] = raw[12:].split(b"\0", 1)[0].decode("cp1252", errors="replace")
        else:
            cursor = 12
            while cursor < len(raw):
                if cursor + 4 > len(raw):
                    raise HelpFormatError("truncated WinHelp SYSTEM record")
                kind, size = struct.unpack_from("<HH", raw, cursor)
                cursor += 4
                if cursor + size > len(raw):
                    raise HelpFormatError("WinHelp SYSTEM record exceeds its stream")
                if kind in (1, 2):
                    fields["title" if kind == 1 else "copyright"] = raw[cursor:cursor + size].rstrip(
                        b"\0").decode("cp1252", errors="replace")
                cursor += size
        return {"minor_version": minor, "major_version": major, "flags": flags,
                "generation_time_raw": generated, "document_fields": fields,
                "date_scope": "compilation_metadata_not_target_website_years"}

    def _phrases(self):
        if "|PhrIndex" in self.entries or "|PhrImage" in self.entries:
            if "|Phrases" in self.entries or not {"|PhrIndex", "|PhrImage"}.issubset(self.entries):
                raise HelpFormatError("incomplete or ambiguous WinHelp Hall dictionary")
            return _HallPhrases(self)
        if "|Phrases" not in self.entries:
            return None
        raw = self.internal("|Phrases")
        if len(raw) < 4:
            raise HelpFormatError("truncated WinHelp phrase table")
        count, marker = struct.unpack_from("<HH", raw)
        if count == 0x800 and marker != 0x100:
            if len(raw) < 40:
                raise HelpFormatError("truncated MediaView phrase header")
            count, marker, length = struct.unpack_from("<HHI", raw, 2)
            base, compressed = 40, True
        elif self.minor > 16:
            if len(raw) < 8:
                raise HelpFormatError("truncated WinHelp phrase header")
            length = struct.unpack_from("<I", raw, 4)[0]
            base, compressed = 8, True
        else:
            base, compressed, length = 4, False, 0
        end = base + 2 * (count + 1)
        if marker != 0x100 or end > len(raw):
            raise HelpFormatError("invalid WinHelp phrase table")
        offsets = struct.unpack_from(f"<{count + 1}H", raw, base)
        data = _lz77(raw[end:], length) if compressed else raw[end:]
        adjusted = [value - 2 * (count + 1) for value in offsets]
        if adjusted[0] != 0 or adjusted[-1] != len(data) or any(
                a > b for a, b in zip(adjusted, adjusted[1:])):
            raise HelpFormatError("invalid WinHelp phrase boundaries")
        return [data[a:b] for a, b in zip(adjusted, adjusted[1:])]

    def block(self, number):
        if number in self.blocks:
            self.blocks.move_to_end(number)
            return self.blocks[number]
        start = number * self.block_size
        length = min(self.block_size, self.topic_size - start)
        if start < 0 or length < 12:
            raise HelpFormatError("WinHelp topic block is outside its stream")
        raw = self.read(self.topic_offset + start, length)
        if number == 0:
            self.first_topic = struct.unpack_from("<I", raw, 4)[0]
        data = _lz77(raw[12:], self.logical_size) if self.compressed else raw[12:]
        self.blocks[number] = data
        self.blocks_read += 1
        while len(self.blocks) > 4:
            self.blocks.popitem(last=False)
        return data

    def topic_bytes(self, position, length):
        if position < 12:
            raise HelpFormatError("invalid WinHelp TOPICPOS")
        number, offset = divmod(position - 12, self.logical_size)
        result, ranges = bytearray(), []
        while length:
            data = self.block(number)
            if offset >= len(data):
                raise HelpFormatError("WinHelp record starts beyond its decoded block")
            count = min(length, len(data) - offset)
            result.extend(data[offset:offset + count])
            physical = self.topic_offset + number * self.block_size
            ranges.append([physical, min(self.block_size, self.topic_size - number * self.block_size)])
            length -= count
            number, offset = number + 1, 0
        return bytes(result), ranges

    def text(self, raw, expected):
        if expected <= len(raw):
            return raw[:expected]
        if self.phrases is None:
            raise HelpFormatError("WinHelp record needs a missing phrase table")
        if isinstance(self.phrases, _HallPhrases):
            return self.phrases.expand(raw, expected)
        output, cursor = bytearray(), 0
        while cursor < len(raw):
            byte = raw[cursor]
            cursor += 1
            if 1 <= byte <= 15:
                if cursor >= len(raw):
                    raise HelpFormatError("truncated WinHelp phrase reference")
                number = (byte - 1) * 256 + raw[cursor]
                cursor += 1
                if number // 2 >= len(self.phrases):
                    raise HelpFormatError("unknown WinHelp phrase reference")
                output.extend(self.phrases[number // 2])
                if number & 1:
                    output.append(32)
            else:
                output.append(byte)
            if len(output) > expected:
                raise HelpFormatError("WinHelp phrase expansion exceeds declared text")
        if len(output) != expected:
            raise HelpFormatError("incomplete WinHelp phrase text")
        return bytes(output)

    def records(self):
        # TOPICBLOCKHEADER.FirstTopicLink locates the first record. Padding
        # before it is not a record and may contain arbitrary size fields.
        self.block(0)
        position = self.first_topic
        if not 12 <= position < 12 + self.logical_size:
            raise HelpFormatError("invalid WinHelp first topic link")
        visited = set()
        while position not in (0, 0xffffffff):
            if position in visited:
                raise HelpFormatError("cyclic WinHelp topic list")
            visited.add(position)
            header, _ = self.topic_bytes(position, 21)
            size, text_size, _, following, split, kind = struct.unpack("<IIIIIB", header)
            if not 21 <= split <= size:
                raise HelpFormatError("invalid WinHelp topic record lengths")
            if isinstance(self.phrases, _HallPhrases) and max(size, text_size) > _HallPhrases._MAX_BYTES:
                raise HelpFormatError("WinHelp Hall record exceeds the expansion budget")
            raw, ranges = self.topic_bytes(position, size)
            yield {"position": position, "kind": kind, "header": raw[21:split],
                   "text": self.text(raw[split:], text_size), "byte_ranges": ranges}
            if self.minor <= 16 and following not in (0, 0xffffffff):
                # HC30 stores a relative physical distance, including every
                # intervening 12-byte block header. TOPICPOS counts payloads.
                block, offset = divmod(position - 12, self.logical_size)
                physical = block * self.block_size + 12 + offset + following
                block, offset = divmod(physical, self.block_size)
                if offset < 12:
                    raise HelpFormatError("HC30 next topic points into a block header")
                position = block * self.logical_size + offset
            else:
                position = following


def help_records(stream, task, report, *, text_observer=None):
    """Yield undated references from linked display-text records.

    Each record carries a topic number/title, the original TOPICPOS and physical
    compressed block ranges relative to its member. Explicit Access labels are
    retained as entry context, never interpreted as an automatic year rule.
    Macro actions, programs and embedded objects are not executed or followed.
    """
    book = HelpBook(stream)
    member = task.get("media_member") or task.get("archive_member") or {}
    prefix = task.get("record_locator") or member.get("locator") or "winhelp"
    if text_observer is not None and book.system.get("title"):
        text_observer(book.system["title"], prefix + ":system:title",
                      {"winhelp_system": {"internal_stream": "|SYSTEM", "field": "title"}})
    topic, recent_display = {}, ""
    counts = Counter(topic_headers=0, records=0, references=0, directory_access_references=0)
    for record in book.records():
        counts["records"] += 1
        position, kind = record["position"], record["kind"]
        if kind == 2:
            text = record["text"].decode("cp1252", errors="replace")
            topic = {"topic_position": position, "topic_title": text.split("\0", 1)[0]}
            recent_display = ""
            if book.minor > 16 and len(record["header"]) >= 16:
                topic["topic_number"] = struct.unpack_from("<I", record["header"], 12)[0]
            if text_observer is not None:
                text_observer(topic["topic_title"], f"{prefix}:winhelp:topic:{position}:title",
                    {"winhelp_topic": {**topic, "internal_stream": "|TOPIC", "record_position": position,
                        "member_byte_ranges": record["byte_ranges"]}})
            counts["topic_headers"] += 1
        elif kind in (1, 0x20, 0x23):
            embedded_objects = []
            display = _display_text(record, embedded_objects)
            fields = display.split("\n")
            entry_type = next((field.strip()[5:].strip() for field in fields
                               if field.strip().casefold().startswith("type:")), None)
            binding = {**topic, "internal_stream": "|TOPIC", "stream_offset": book.topic_offset,
                       "record_position": position, "record_type": kind,
                       "block_number": (position - 12) // book.logical_size,
                       "member_byte_ranges": record["byte_ranges"],
                       "minor_version": book.minor, "text_encoding": "windows-1252",
                       "text_layout": "display_commands"}
            if isinstance(book.phrases, _HallPhrases):
                binding["hall_stream_ranges"] = book.phrases.ranges
            if member or task.get("record_locator"):
                binding["member_locator"] = prefix
            if entry_type:
                binding["entry_type"] = entry_type
            if text_observer is not None:
                text_observer(display, f"{prefix}:winhelp:topic:{topic.get('topic_position', position)}:record:{position}",
                              {"winhelp_topic": binding})
            line_ordinals = Counter()
            # Layout newlines remain available to the shared scanner. Splitting
            # first would publish a truncated host before seeing its suffix.
            for literal in literal_rows(display, channel="winhelp_text"):
                start, end = (literal["extraction"][key] for key in ("character_start", "character_end"))
                line_start = display.rfind("\n", 0, start) + 1
                line_ordinals[line_start] += 1
                ordinal = line_ordinals[line_start]
                role = "directory_access" if display[line_start:start].lstrip().casefold().startswith("access:") else "reference"
                locator = (f"{prefix}:winhelp:topic:{topic.get('topic_position', position)}:"
                           f"record:{position}:display-text:{start}")
                adjacent = display[max(0, start - 1):end + 1]
                if "\N{OBJECT REPLACEMENT CHARACTER}" in adjacent:
                    counts["references_touching_embedded_objects"] += 1
                    yield "rejection", {"reason": "winhelp_reference_intersects_embedded_object",
                        "locator": f"{locator}:item:{ordinal}", "winhelp_topic": binding,
                        "position": ["winhelp", position, "display_text", start, ordinal],
                        "raw_reference": literal["raw_reference"], "context": adjacent}
                    continue
                if literal["extraction"]["status"] != "accepted":
                    yield "rejection", {**literal, "locator": locator, "winhelp_topic": binding}
                    continue
                row = observation(literal, None, locator)
                if row is not None:
                    counts["references"] += 1
                    if role == "directory_access":
                        counts["directory_access_references"] += 1
                    yield "observation", {**row, "kind": "winhelp_reference",
                        "context": display[max(0, start - 100):end + 100],
                        "locator": f"{locator}:item:{ordinal}",
                        "position": ["winhelp", position, "display_text", start, ordinal],
                        "winhelp_topic": binding, "reference_role": role,
                        "year_evidence_for_target": False,
                        "date_semantics": "undated_winhelp_topic_reference"}
            for embedded in embedded_objects:
                control = _embedded_web_control(embedded)
                if control is None:
                    continue
                counts["embedded_url_controls"] += 1
                if not control["url"].lower().startswith(("http://", "https://")):
                    counts["embedded_nonweb_controls"] += 1
                    continue
                at = control["header_offset"]
                locator = (f"{prefix}:winhelp:topic:{topic.get('topic_position', position)}:"
                           f"record:{position}:embedded-url:{at}")
                try:
                    row = clue(control["url"], None, "winhelp_reference", locator,
                        raw_reference=control["raw_reference"],
                        context=(recent_display + display)[-700:],
                        position=["winhelp", position, "embedded_url", at, control["entry_control_id"]],
                        winhelp_topic=binding, winhelp_control=control,
                        reference_role="directory_url_control", year_evidence_for_target=False,
                        date_semantics="undated_winhelp_topic_reference")
                except ValueError as exc:
                    counts["invalid_embedded_web_controls"] += 1
                    yield "rejection", {"reason": "winhelp_invalid_url_control", "locator": locator,
                        "winhelp_topic": binding, "winhelp_control": control, "detail": str(exc)}
                    continue
                counts["references"] += 1
                counts["embedded_web_references"] += 1
                yield "observation", row
            recent_display = (recent_display + display)[-700:]
        if counts["records"] % 256 == 0:
            report("parsing", {"winhelp_records_seen": counts["records"],
                               "winhelp_references": counts["references"]})
    report("parsing", {"help_metadata": {"schema": "source-winhelp-metadata-v1", **book.system,
        **counts, "topic_stream_bytes": book.topic_size, "topic_blocks_read": book.blocks_read,
        "topic_addressing": book.topic_addressing,
        "text_scope": "linked_display_text_records_and_typed_url_controls", "macros_executed": False}})
