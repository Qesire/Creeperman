"""A real pypdf /Prev traversal must work through the range-backed IO adapter."""
import io

import pytest

from creeperman.media_reader import RangeReader
from test_media_reader import transport_for, URL
from test_source_pdf_context import text_pdf


def incrementally_saved_pdf():
    """Two content pages and an incremental save, not a blank-page shortcut.

    pypdf emits /Prev in each appended cross-reference stream. Its reader
    returns that value as NumberObject and passes it unchanged to seek().
    """
    from pypdf import PdfWriter

    raw = text_pdf([
        ["Internet Directory", "1998 edition", "Entries and introductory notes",
         "http://first.example/path", "A reviewed site in this directory."],
        ["Second section", "http://second.example/path", "Another printed directory entry."]],
        annotation="http://first.example/path")
    writer = PdfWriter(io.BytesIO(raw), incremental=True)
    writer.add_metadata({"/Subject": "Saved directory revision 1"})
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


def test_incremental_pdf_cross_reference_chain_and_content_match_bytesio(tmp_path):
    from pypdf import PdfReader
    from pypdf.generic import NumberObject

    raw = incrementally_saved_pdf()
    assert b"/Prev " in raw
    expected = PdfReader(io.BytesIO(raw), strict=True)
    calls, pdf_offsets = [], []
    class TracedReader(RangeReader):
        def seek(self, offset, whence=io.SEEK_SET):
            if isinstance(offset, NumberObject):
                pdf_offsets.append(offset)
            return super().seek(offset, whence)
    with TracedReader(URL, len(raw), tmp_path / "range.sqlite", block_size=2048,
                      transport=transport_for(raw, calls), interval=0) as stream:
        actual = PdfReader(stream, strict=True)
        assert len(actual.pages) == len(expected.pages) == 2
        assert [page.extract_text() for page in actual.pages] == [page.extract_text() for page in expected.pages]
        assert "http://first.example/path" in actual.pages[0].extract_text()
        assert "http://second.example/path" in actual.pages[1].extract_text()
        assert actual.metadata.subject == "Saved directory revision 1"
        assert actual.pages[0]["/Annots"][0].get_object()["/A"]["/URI"] == "http://first.example/path"
        assert pdf_offsets
        assert type(stream.tell()) is int
        assert stream.report()["bytes"] <= len(raw)
        assert all(headers["Range"].startswith("bytes=") for _, headers, _ in calls)


def test_seek_accepts_integer_index_protocol_with_relative_and_end_offsets(tmp_path):
    class Offset:
        def __init__(self, value): self.value = value
        def __index__(self): return self.value
    raw = b"0123456789" * 300
    with RangeReader(URL, len(raw), tmp_path / "range.sqlite", block_size=2048,
                     transport=transport_for(raw, []), interval=0) as stream:
        assert stream.seek(Offset(10), Offset(io.SEEK_SET)) == 10
        assert stream.seek(Offset(-2), Offset(io.SEEK_CUR)) == 8
        assert stream.read(3) == b"890"
        assert stream.seek(Offset(-3), Offset(io.SEEK_END)) == len(raw) - 3
        assert stream.read() == b"789"
        assert stream.seek(Offset(5), Offset(io.SEEK_END)) == len(raw) + 5
        assert stream.read(1) == b""
        before = stream.tell()
        with pytest.raises(ValueError): stream.seek(-1)
        with pytest.raises(ValueError): stream.seek(0, 42)
        with pytest.raises(TypeError): stream.seek(1.5)
        with pytest.raises(TypeError): stream.seek(0, 1.0)
        assert stream.tell() == before
