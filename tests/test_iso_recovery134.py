"""Use real PyCdlib images and verify every recovered source locator offline."""
import io
import struct

import pytest

from creeperman import source_media
from creeperman.media_reader import MediaError, UnsupportedOpticalFilesystem
from test_source_media import task


pycdlib = pytest.importorskip("pycdlib")
from pycdlib.pycdlibexception import PyCdlibInvalidISO


SECTOR = 2048
PVD = 16 * SECTOR
SECOND = 17 * SECTOR
CONTENT = b'<a href="http://found.example/item">example</a>'


def _fixture(*, joliet=False, boot=False, duplicate=False):
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3, joliet=3 if joliet else None)
    image.add_fp(io.BytesIO(CONTENT), len(CONTENT), iso_path="/INDEX.HTM;1",
                 joliet_path="/index.htm" if joliet else None)
    if boot:
        image.add_fp(io.BytesIO(bytes(SECTOR)), SECTOR, iso_path="/BOOT.BIN;1")
        image.add_eltorito("/BOOT.BIN;1")
    out = io.BytesIO()
    image.write_fp(out)
    image.close()
    data = bytearray(out.getvalue())
    if duplicate:
        assert data[SECOND] == 255 and not any(data[18*SECTOR:19*SECTOR])
        data[18*SECTOR:19*SECTOR] = data[SECOND:18*SECTOR]
        data[SECOND:18*SECTOR] = data[PVD:SECOND]
    return data


def _damage(case):
    if case == "path":
        data = _fixture()
        assert int.from_bytes(data[PVD+132:PVD+136], "little") == 10
        data[PVD+132:PVD+140] = struct.pack("<I", 12) + struct.pack(">I", 12)
    elif case == "boot":
        data = _fixture(boot=True)
        catalog = int.from_bytes(data[SECOND+71:SECOND+75], "little") * SECTOR
        data[catalog+40:catalog+44] = struct.pack("<I", len(data) // SECTOR)
    elif case == "duplicate":
        data = _fixture(duplicate=True)
        data[SECOND+40:SECOND+45] = b"OTHER"
    else:
        data = _fixture(duplicate=case == "first", joliet=case != "first")
        start = PVD if case == "first" else SECOND
        data[start + (131 if case == "block" else 123)] ^= 1
    return bytes(data)


@pytest.mark.parametrize("case,match", [
    ("path", "requires a buffer of at least 8 bytes"),
    ("boot", "requires a buffer of at least 16 bytes"),
    ("duplicate", "Multiple occurrences of PVD did not agree"),
    ("set", "set size disagree"), ("block", "logical block size disagree"),
    ("first", "set size disagree"),
])
@pytest.mark.parametrize("borrowed", [True, False])
def test_unchanged_original_and_partial_coverage(tmp_path, case, match, borrowed, monkeypatch):
    data = _damage(case)
    with pytest.raises((PyCdlibInvalidISO, struct.error), match=match):
        pycdlib.PyCdlib().open_fp(io.BytesIO(data))
    path = tmp_path / "original.iso"
    path.write_bytes(data)
    metadata = {}
    monkeypatch.setattr(source_media, "xorriso_members", lambda *_: pytest.fail("unexpected native fallback"))
    stream = io.BytesIO(data) if borrowed else None
    rows = list(source_media.iso_records(None if borrowed else path, task(data),
        lambda phase, counters: metadata.update(counters), stream=stream))
    link, = [row for kind, row in rows if kind == "source_link"]
    assert link["url"] == "http://found.example/item" and link["observed_year"] is None
    assert link["year_evidence_for_target"] is False
    binding = link["media_member"]
    assert binding["member_path"] == "/INDEX.HTM;1"
    assert binding["byte_ranges"] == [[data.index(CONTENT), len(CONTENT)]]
    assert path.read_bytes() == data and (not borrowed or stream.getvalue() == data)
    assert metadata["iso_walk_complete"] is False
    assert metadata["optical_metadata"]["complete"] is False
    iso = metadata["iso_metadata"]
    assert iso["directory_parse_outcomes"]["skipped_records"] == (2 if case == "path" else 1)
    assert iso["primary_volume_descriptor"]["byte_range"] == [SECOND if case == "first" else PVD, SECTOR]


@pytest.mark.parametrize("case", ["single", "different_root", "both_invalid", "both_disagree"])
def test_do_not_choose_an_endianness_or_conflicting_directory(case):
    data = _fixture(duplicate=case != "single")
    if case == "different_root":
        data[SECOND+40:SECOND+45] = b"OTHER"
        data[SECOND+158:SECOND+166] = struct.pack("<I", 21) + struct.pack(">I", 21)
    else:
        data[PVD+123] ^= 1
        if case == "both_invalid":
            data[SECOND+123] ^= 1
        if case == "both_disagree":
            data[PVD+120] ^= 2
    with pytest.raises(UnsupportedOpticalFilesystem):
        list(source_media.iso_records(None, task(data), lambda *_: None, stream=io.BytesIO(data)))


@pytest.mark.parametrize("corrupt", ["padding", "root", "length"])
def test_only_accept_matching_complete_path_records(corrupt):
    data = bytearray(_damage("path"))
    big = int.from_bytes(data[PVD+148:PVD+152], "big") * SECTOR
    data[big + {"padding": 11, "root": 5, "length": 0}[corrupt]] ^= 1
    with pytest.raises((struct.error, UnsupportedOpticalFilesystem)):
        list(source_media.iso_records(None, task(data), lambda *_: None, stream=io.BytesIO(data)))


def test_rechecking_a_descriptor_does_not_hide_budget_exhaustion():
    data = _damage("set")

    class Bounded(io.BytesIO):
        seen = 0

        def read(self, size=-1):
            if self.tell() == PVD and size == SECTOR:
                self.seen += 1
                if self.seen == 2:
                    raise MediaError("range budget exhausted")
            return super().read(size)

    with pytest.raises(MediaError, match="range budget exhausted"):
        list(source_media.iso_records(None, task(data), lambda *_: None, stream=Bounded(data)))


@pytest.mark.parametrize("case", ["set", "block", "duplicate", "path", "boot"])
def test_budgeted_range_resume_reads_each_block_once(tmp_path, case):
    from creeperman.source_native_trial import inspect
    from test_media_reader import reader

    data = _damage(case)
    calls = []
    with reader(tmp_path, data, calls, max_requests=1) as fp:
        with pytest.raises(MediaError, match="budget"):
            inspect(fp, task(data, format="iso9660"))
        assert len(calls) == 1

    with reader(tmp_path, data, calls) as fp:
        result = inspect(fp, task(data, format="iso9660"), directory_prefetch=fp.prefetch_directory_blocks)
        assert result["records"]["source_links"] == 1
        assert result["coverage_gaps"]["optical_views_incomplete"] == 1
        assert result["evidence"] is None and result["qualified_new_eed"] is None
        assert fp.report()["requests"] == len(calls)
    blocks = []
    for _, headers, _ in calls:
        start, end = map(int, headers["Range"][6:].split("-"))
        blocks.extend(range(start, end + 1, SECTOR))
    assert len(blocks) == len(set(blocks))
    assert all(h["If-Match"] == '"version-one"' for _, h, _ in calls[1:])
    count = len(calls)
    with reader(tmp_path, data, calls, cache_only=True) as fp:
        assert inspect(fp, task(data, format="iso9660"))["records"] == result["records"]
        assert fp.report()["cost"]["bytes"] == 0
    assert len(calls) == count
