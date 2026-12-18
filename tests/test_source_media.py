"""Synthetic original-byte fixtures; no production or qualification claims."""
import hashlib
import io
import json

import pytest

from creeperman.source_media import _ExtentReader, iso_records, json_records


def task(raw=b"", **extra):
    return {"source_id": "synthetic-fixture", "origin_family": "fixture-family",
            "source_url": "https://download.example.org/1997/original.iso",
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
            "publication_year": 1997, "observed_year": 1998, **extra}


def report(*args, **kwargs):
    pass


def test_classic_hfs_without_helper_gets_a_durable_inspection_error(monkeypatch):
    monkeypatch.delenv("CREEPERMAN_HFS_HELPER", raising=False)
    pytest.importorskip("pycdlib")
    from creeperman.media_reader import MediaError
    from creeperman.source_native_trial import inspect

    raw = bytearray(64 * 1024)
    raw[0:4] = b"ER\x02\x00"
    raw[512:528] = b"PM\0\0" + (1).to_bytes(4, "big") + (9).to_bytes(4, "big") + (100).to_bytes(4, "big")
    raw[560:569] = b"Apple_HFS"
    raw[5632:5634] = b"BD"
    with pytest.raises(MediaError, match="unsupported_optical_filesystem: classic Macintosh HFS"):
        inspect(io.BytesIO(raw), task(raw, format="iso9660"))


def json_rows(raw, **extra):
    pytest.importorskip("ijson")
    return list(json_records(io.BytesIO(raw), task(raw, **extra), report))


def iso_file(tmp_path, files, *, rock_ridge=False, joliet=False):
    pycdlib = pytest.importorskip("pycdlib")
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3, rock_ridge="1.09" if rock_ridge else None,
              joliet=3 if joliet else None)
    streams, directories = [], set()
    for path, raw in files:
        components = path.strip("/").split("/")
        for depth in range(1, len(components)):
            directory = "/" + "/".join(components[:depth])
            if directory not in directories:
                arguments = {"iso_path": directory}
                if rock_ridge:
                    arguments["rr_name"] = components[depth - 1]
                if joliet:
                    arguments["joliet_path"] = directory
                image.add_directory(**arguments)
                directories.add(directory)
        stream = io.BytesIO(raw)
        streams.append(stream)
        arguments = {"iso_path": path}
        if rock_ridge:
            arguments["rr_name"] = components[-1].split(";")[0]
        if joliet:
            arguments["joliet_path"] = path.split(";")[0]
        image.add_fp(stream, len(raw), **arguments)
    path = tmp_path / "1997-original.iso"
    image.write(str(path))
    image.close()
    return path


@pytest.mark.parametrize("borrowed", [True, False])
def test_empty_path_table_yields_to_classic_hfs(tmp_path, monkeypatch, borrowed):
    """A valid Apple partition can coexist with an ISO label and no ISO path table."""
    from creeperman import source_hfs, source_media

    path = iso_file(tmp_path, [])
    raw = bytearray(path.read_bytes())
    pvd = 16 * 2048
    assert raw[pvd + 1:pvd + 6] == b"CD001"
    raw[pvd + 132:pvd + 140] = bytes(8)  # path table size, both byte orders
    raw[:4] = b"ER\x02\x00"
    raw[512:528] = b"PM\0\0" + (1).to_bytes(4, "big") + (9).to_bytes(4, "big") + (32).to_bytes(4, "big")
    raw[560:569] = b"Apple_HFS"
    raw[5632:5634] = b"BD"
    path.write_bytes(raw)
    called = []

    def visit(original, size, view, *args, **kwargs):
        called.append(view["partition_offset"])
        yield "rejection", {"reason": "test_hfs_handoff"}

    monkeypatch.setattr(source_hfs, "reader_identity", lambda: {"available": True})
    monkeypatch.setattr(source_media, "_hfs_records", visit)
    stream = io.BytesIO(raw) if borrowed else None
    result = list(iso_records(path, task(raw), report, stream=stream))
    assert called == [9 * 512]
    assert [r["reason"] for _, r in result] == ["iso_view_unreadable", "test_hfs_handoff"]


def iso_rows(path, **kwargs):
    return list(iso_records(path, task(path.read_bytes()), report, **kwargs))


def test_json_pointer_escaping_and_duplicate_keys_preserve_each_actual_reference():
    rows = json_rows(b'{"a/b~c":[{"url":"http://www.one.example/","url":"http://two.example/"}],'
                     b'"http://key.example/":"relative.html","year":1999,"created":"2000-01-01"}')
    assert [kind for kind, _ in rows] == ["source_link"] * 3
    records = [row for _, row in rows]
    assert [row["url"] for row in records] == ["http://www.one.example/", "http://two.example/", "http://key.example/"]
    assert [row["json_pointer"] for row in records] == ["/a~1b~0c/0/url", "/a~1b~0c/0/url", "/http:~1~1key.example~1"]
    assert records[0]["json_scalar"] != records[1]["json_scalar"]
    assert records[2]["json_role"] == "key"
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False for row in records)


def test_json_unicode_escapes_doi_and_description_urls_are_literal_references():
    raw = (b'{"url":"http:\\/\\/www.example.org/\\u0061",'
           b'"doi":"10.1234/AbC","description":"1996 see (https://next.example.org/a) and 10.5678/Data.",'
           b'"relative":"../1998/list.cdx","blank":null,"flags":[true,false,2.9e3]}')
    records = [row for _, row in json_rows(raw)]
    assert [row["url"] for row in records] == ["http://www.example.org/a", "https://doi.org/10.1234/abc",
                                                "https://next.example.org/a", "https://doi.org/10.5678/data"]
    assert all(row["source_date_semantics"] == "undated_json_metadata_reference" for row in records)


@pytest.mark.parametrize("raw", [b'{"url":"http://ok.example/",}', b'{"a":NaN}',
                                 b'{"a":01}', b'["http://ok.example/"] []',
                                 b'{"a":"bad\\q"}', b'{"a":"unclosed}'])
def test_malformed_json_never_succeeds_as_a_partial_document(raw):
    pytest.importorskip("ijson")
    with pytest.raises(ValueError):
        json_rows(raw)


def test_json_streaming_yields_before_eof_without_read_all_or_building_the_tree():
    pytest.importorskip("ijson")
    raw = b'["http://first.example/",' + b'"unused",' * 100000 + b'null]'

    class BoundedReads(io.BytesIO):
        def read(self, size=-1):
            assert size >= 0, "the JSON adapter must request bounded reads"
            return super().read(size)

    stream = BoundedReads(raw)
    parsed = json_records(stream, task(raw), report)
    assert next(parsed)[1]["url"] == "http://first.example/"
    assert stream.tell() < len(raw)
    assert list(parsed) == []


def test_json_deep_arrays_have_no_adapter_depth_cutoff():
    rows = json_rows(b'[' * 600 + b'"http://deep.example/"' + b']' * 600)
    assert rows[0][1]["json_pointer"] == "/0" * 600


def test_iso_member_identity_is_separate_from_the_download_url_and_recording_date(tmp_path):
    path = iso_file(tmp_path, [("/WEB/INDEX.HTM;1", b'<a href="relative.html">local</a>'
                              b'<a href="http://www.real.example/path">1999 link</a>'),
                               ("/WEB/IMAGE.GIF;1", b'GIF89ahttp://not-a-text.example/')])
    rows = iso_rows(path)
    links = [row for kind, row in rows if kind == "source_link"]
    observations = [row for kind, row in rows if kind == "observation"]
    rejected = [row for kind, row in rows if kind == "rejection"]
    assert [r["url"] for r in links] == ["http://www.real.example/path"]
    assert [r["hostname"] for r in observations] == ["www.real.example"]
    assert len(rejected) == 1 and rejected[0]["reason"] == "unsupported_iso_member_format"
    member = links[0]["media_member"]
    assert member["member_path"] == "/WEB/INDEX.HTM;1"
    assert member["iso_namespace"] == "iso_path" and member["iso_recording_date_raw"]
    assert member["container_input"] == task(path.read_bytes())["input"]
    assert member["container_source_url"] == task()["source_url"]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False
               for kind, row in rows if kind != "rejection")
    raw = path.read_bytes()
    assert b"".join(raw[start:start + size] for start, size in member["byte_ranges"]) == (
        b'<a href="relative.html">local</a><a href="http://www.real.example/path">1999 link</a>')


def test_iso_absolute_base_resolves_references_but_never_supplies_a_page_year(tmp_path):
    path = iso_file(tmp_path, [("/INDEX.HTM;1", b'<base href="http://base.example/old/">'
                              b'<a href="next.htm">1999</a>')])
    rows = iso_rows(path)
    assert [r["url"] for kind, r in rows if kind == "source_link"] == ["http://base.example/old/next.htm"]
    assert all(r["observed_year"] is None for kind, r in rows if kind != "rejection")


def test_iso_native_headers_are_retained_without_equating_them_with_warc_or_webkb(tmp_path):
    raw = (b'HTTP/1.0 200 OK\r\nContent-Type: text/html; charset=iso-8859-1\r\n'
           b'Content-Location: http://www.page.example/original/\r\n'
           b'Date: Fri, 01 Jan 1999 12:00:00 GMT\r\nLast-Modified: Tue, 01 Dec 1998 00:00:00 GMT\r\n\r\n'
           b'<a href="child.htm">caf\xe9</a>')
    path = iso_file(tmp_path, [("/PAGE.HTM;1", raw)])
    rows = iso_rows(path)
    page = next(row for kind, row in rows if kind == "observation" and row["kind"] == "source_page_hint")
    assert page["original_url"] == "http://www.page.example/original/"
    assert page["observed_year"] is None
    assert page["capture_status"] == "200" and page["header_complete"] is True
    assert page["time_envelope"] == {"source_kind": "media_http", "original_url": "http://www.page.example/original/",
                                     "header_complete": True, "http_date": "Fri, 01 Jan 1999 12:00:00 GMT",
                                     "last_modified": "Tue, 01 Dec 1998 00:00:00 GMT"}
    assert page["body_offset"] == raw.index(b"\r\n\r\n") + 4
    link = next(row for kind, row in rows if kind == "source_link")
    assert link["url"] == "http://www.page.example/original/child.htm"
    assert link["context"] == "café"
    assert link["native_media_headers"]["date_claims"] == page["date_claims"]
    assert link["year_evidence_for_target"] is False


def test_iso_conflicting_original_urls_and_incomplete_headers_do_not_bind_pages(tmp_path):
    first = (b'HTTP/1.0 200 OK\nContent-Location: http://one.example/\n'
             b'Content-Location: http://two.example/\nDate: Fri, 01 Jan 1999 12:00:00 GMT\n\n'
             b'<a href="relative.htm">relative</a><a href="http://actual.example/">actual</a>')
    second = (b'HTTP/1.0 200 OK\nContent-Location: http://unbound.example/\n'
              b'Date: Fri, 01 Jan 1999 12:00:00 GMT\n<a href="http://body.example/">body</a>')
    rows = iso_rows(iso_file(tmp_path, [("/FIRST.HTM;1", first), ("/SECOND.HTM;1", second)]))
    assert not any(row.get("kind") == "source_page_hint" for _, row in rows)
    # A malformed envelope is unbound visible text. Its literal URL is still
    # a discovery clue, but cannot certify a captured page or website year.
    assert {row["url"] for kind, row in rows if kind == "source_link"} == {
        "http://actual.example/", "http://body.example/", "http://unbound.example/"}
    assert all(row["observed_year"] is None for kind, row in rows if kind != "rejection")



def test_native_headers_keep_folded_latin1_and_exact_body_position():
    from creeperman.source_media import _native_headers

    headers = (b"HTTP/1.0 200 OK\r\n"
               b"Content-Type: text/html;\r\n\tcharset=iso-8859-1\r\n"
               b"Content-Location: http://bound.example/\r\n"
               b"X-Comment: caf\xe9\r\n\r\n")
    remainder = b"<html>body</html>"
    stream = io.BytesIO(headers + remainder)
    parsed = _native_headers(stream)
    assert parsed["native_headers"][-1] == ["X-Comment", "caf\N{LATIN SMALL LETTER E WITH ACUTE}"]
    assert parsed["charset"] == "iso-8859-1"
    assert parsed["source_original_url"] == "http://bound.example/"
    assert parsed["body_offset"] == len(headers)
    assert stream.read() == remainder


@pytest.mark.parametrize("invalid", [b"X-Long: " + b"z" * 65536, b"X-Bad: x\rInjected: value"])
def test_native_headers_require_a_valid_bounded_envelope(invalid):
    from creeperman.source_media import _native_headers

    stream = io.BytesIO(b"Content-Location: http://unbound.example/\n" + invalid + b"\n\ncontent")
    parsed = _native_headers(stream)
    assert parsed["header_complete"] is False
    assert parsed["source_original_url"] is None
    assert stream.tell() == 0

def test_iso_json_and_text_members_share_streaming_adapters(tmp_path):
    pytest.importorskip("ijson")
    path = iso_file(tmp_path, [("/META.JSON;1", b'{"url":"http://json.example/","year":1999}'),
                               ("/INDEX.LIS;1", b'ITEM//00000001.HTM http://listed.example/\n')])
    rows = iso_rows(path)
    assert {r["url"] for kind, r in rows if kind == "source_link"} == {"http://json.example/", "http://listed.example/"}
    assert all(row["year_evidence_for_target"] is False for _, row in rows)
    json_link = next(row for _, row in rows if row["url"] == "http://json.example/")
    assert json_link["json_pointer"] == "/url" and json_link["media_member"]["member_path"] == "/META.JSON;1"


@pytest.mark.parametrize("rock_ridge,joliet,namespace", [(True, True, "rr_path"), (False, True, "joliet_path")])
def test_iso_alias_namespaces_do_not_parse_the_same_members_repeatedly(tmp_path, rock_ridge, joliet, namespace):
    path = iso_file(tmp_path, [("/LINK.TXT;1", b'http://one.example/')], rock_ridge=rock_ridge, joliet=joliet)
    rows = iso_rows(path)
    assert [kind for kind, _ in rows] == ["observation", "source_link"]
    assert rows[0][1]["media_member"]["iso_namespace"] == namespace
    assert rows[0][1]["media_member"]["member_path"] == "/LINK.TXT"


def test_iso_walk_has_no_file_count_or_depth_cutoff(tmp_path):
    prefix = "/" + "/".join("D" + str(n) for n in range(12))
    path = iso_file(tmp_path, [(prefix + f"/P{n}.TXT;1", f"http://host{n}.example/".encode()) for n in range(73)],
                    rock_ridge=True)
    links = [r for kind, r in iso_rows(path) if kind == "source_link"]
    assert {row["url"] for row in links} == {f"http://host{n}.example/" for n in range(73)}


def test_iso_does_not_copy_binary_members_or_impose_legacy_16mib_text_limit(tmp_path):
    content = b"x" * (17 * 1024 * 1024)
    path = iso_file(tmp_path, [("/LARGE.TXT;1", content), ("/UNUSED.BIN;1", b'not-text')])
    seen = []

    def consume(stream, member, progress):
        size = 0
        while chunk := stream.read(65536):
            size += len(chunk)
        seen.append((member["media_member"]["member_path"], size))
        yield "source_link", {"url": "http://real.example/", "raw_url": "http://real.example/"}

    before = set(tmp_path.iterdir())
    list(iso_records(path, task(path.read_bytes()), report, parse_member=consume))
    assert seen == [("/LARGE.TXT;1", len(content))]
    assert set(tmp_path.iterdir()) == before


def test_extent_reader_spans_noncontiguous_ranges_and_reports_truncation():
    original = io.BytesIO(b"abc--def----ghi")
    with io.BufferedReader(_ExtentReader(original, [(0, 3), (5, 3), (12, 2)], 14)) as stream:
        assert stream.read(5) == b"abcde"
        stream.seek(-3, io.SEEK_END)
        assert stream.read() == b"fgh"
    assert not original.closed
    with pytest.raises(ValueError, match="outside"):
        _ExtentReader(original, [(12, 3)], 14)
    short = _ExtentReader(io.BytesIO(b"abc"), [(0, 5)], 5)
    with pytest.raises(OSError, match="short read"):
        short.read()


def test_iso_multiextent_member_is_parsed_through_every_physical_range(tmp_path):
    pycdlib = pytest.importorskip("pycdlib")
    prefix = b"http://multi."
    first = b" " * (2048 - len(prefix)) + prefix
    second = b"example/after-first-extent\n"
    path = iso_file(tmp_path, [("/FIRST.TXT;1", first), ("/LATER.TXT;1", second)])
    image = pycdlib.PyCdlib()
    image.open(str(path))
    root = image.get_record(iso_path="/")
    start, size = root.extent_location() * image.logical_block_size, root.data_length
    image.close()
    data = bytearray(path.read_bytes())
    position, changed = start, 0
    while position < start + size:
        length = data[position]
        if not length:
            position += 2048 - ((position - start) % 2048)
            continue
        identifier = bytes(data[position + 33:position + 33 + data[position + 32]])
        if identifier == b"FIRST.TXT;1":
            data[position + 25] |= 0x80  # Native ISO9660 multi-extent flag.
            changed += 1
        elif identifier == b"LATER.TXT;1":
            data[position + 33:position + 33 + len(identifier)] = b"FIRST.TXT;1"
            changed += 1
        position += length
    assert changed == 2
    path.write_bytes(data)
    rows = iso_rows(path)
    assert [kind for kind, _ in rows] == ["observation", "source_link"]
    assert rows[0][1]["original_url"] == rows[1][1]["url"] == "http://multi.example/after-first-extent"
    assert len(rows[0][1]["media_member"]["byte_ranges"]) == 2
    assert rows[0][1]["media_member"]["member_bytes"] == len(first) + len(second)


def test_iso_parser_errors_are_not_reported_as_success(tmp_path):
    pytest.importorskip("ijson")
    path = iso_file(tmp_path, [("/BROKEN.JSON;1", b'{"url":"http://partial.example/",}')])
    with pytest.raises(ValueError):
        iso_rows(path)


def test_iso_symlinks_are_not_followed_outside_the_original(tmp_path):
    pycdlib = pytest.importorskip("pycdlib")
    path = tmp_path / "symlink.iso"
    image = pycdlib.PyCdlib()
    image.new(rock_ridge="1.09")
    image.add_symlink(symlink_path="/LINK.TXT;1", rr_symlink_name="LINK.TXT", rr_path="../../outside.txt")
    image.write(str(path))
    image.close()
    rows = iso_rows(path)
    assert len(rows) == 1 and rows[0][0] == "rejection"
    assert rows[0][1]["reason"] == "iso_symlink_not_followed"


def test_json_execution_checks_the_original_and_never_publishes_a_partial_suffix(tmp_path):
    pytest.importorskip("ijson")
    from creeperman.source_execution import parse_to_file

    raw = b'{"url":"http://reference.example/","date":"1999-01-01"}'
    source, output = tmp_path / "original", tmp_path / "result.jsonl"
    source.write_bytes(raw)
    bound = task(raw, schema="source-execution-v1", format="json-metadata")
    manifest = parse_to_file(bound, source, output)
    published = output.read_bytes()
    row = json.loads(published)
    assert row["input"] == bound["input"] and row["record_type"] == "source_link"
    assert row["record"]["observed_year"] is None
    assert manifest["qualified_new_eed"] is None
    assert manifest["stats"] == {"records": 1, "observations": 0, "source_links": 1, "rejected": 0}
    bad = raw + b' {"invalid_extra_document":true}'
    source.write_bytes(bad)
    with pytest.raises(ValueError, match="invalid JSON metadata"):
        parse_to_file(task(bad, schema="source-execution-v1", format="json-metadata"), source, output)
    assert output.read_bytes() == published


def test_iso_execution_keeps_container_binding_and_member_evidence_separate(tmp_path):
    from creeperman.source_execution import parse_to_file

    path = iso_file(tmp_path, [("/INDEX.HTM;1", b'<a href="http://www.actual.example/">actual</a>')])
    bound = task(path.read_bytes(), schema="source-execution-v1", format="iso9660")
    output = tmp_path / "result.jsonl"
    manifest = parse_to_file(bound, path, output)
    rows = [json.loads(line) for line in output.read_bytes().splitlines()]
    assert manifest["stats"] == {"records": 2, "observations": 1, "source_links": 1, "rejected": 0}
    assert manifest["observation_profile"]["core_year_records"] == 0
    assert manifest["qualified_new_eed"] is None
    assert all(row["input"] == bound["input"] and row["source_url"] == bound["source_url"] for row in rows)
    assert {row["record"]["media_member"]["member_path"] for row in rows} == {"/INDEX.HTM;1"}
    assert rows[0]["record"]["hostname"] == "www.actual.example"


def test_native_iso_recovers_member_with_exact_byte_range(tmp_path, monkeypatch):
    import shutil

    from creeperman import source_media

    exceptions = pytest.importorskip("pycdlib.pycdlibexception")

    if not shutil.which("xorriso"):
        pytest.skip("xorriso not installed")
    raw = b'<a href="http://recovered.example/item">example</a>'
    path = iso_file(tmp_path, [("/WEB/INDEX.HTM;1", raw)], joliet=True)

    class UnreadableDirectory:
        directory_issues = []

        def open_fp(self, source):
            raise exceptions.PyCdlibInvalidISO("fixture forces native recovery")

    monkeypatch.setattr(source_media, "_iso_image", lambda prefetch: UnreadableDirectory())
    metadata = {}
    rows = list(iso_records(path, task(path.read_bytes()), lambda phase, counters: metadata.update(counters)))
    link, = [row for kind, row in rows if kind == "source_link"]
    binding = link["media_member"]
    start, length = binding["byte_ranges"][0]
    assert path.read_bytes()[start:start + length] == raw
    assert binding["member_path"] == "/WEB/INDEX.HTM"
    assert link["url"] == "http://recovered.example/item"
    assert link["observed_year"] is None
    assert "iso_recording_date_raw" not in binding
    assert metadata["iso_metadata"]["directory_parser"] == "xorriso"
    assert metadata["iso_walk_complete"] is False



def test_structural_pycdlib_error_uses_native_reader_only_for_local_files(tmp_path, monkeypatch):
    import struct

    from creeperman import source_media

    pytest.importorskip("pycdlib")
    raw = b'<a href="http://recovered.example/item">example</a>'
    path = iso_file(tmp_path, [("/INDEX.HTM;1", raw)])
    original = path.read_bytes()

    class InvalidDirectory:
        directory_issues = []

        def open_fp(self, source):
            raise struct.error("malformed directory record")

    def native_catalog(file, size):
        assert file == path and size == len(original)
        return {"/INDEX.HTM": [(original.index(raw), len(raw))]}, ""

    monkeypatch.setattr(source_media, "_iso_image", lambda prefetch: InvalidDirectory())
    monkeypatch.setattr(source_media, "xorriso_members", native_catalog)
    metadata = {}
    rows = list(iso_records(path, task(original), lambda phase, counters: metadata.update(counters)))
    assert [row["url"] for kind, row in rows if kind == "source_link"] == [
        "http://recovered.example/item"]
    assert metadata["iso_metadata"]["primary_parser_error"]["type"] == "error"
    with pytest.raises(struct.error, match="malformed directory"):
        list(iso_records(None, task(original), report, stream=io.BytesIO(original)))


def test_native_iso_validates_sections_and_decodes_quoted_path():
    from creeperman.source_native_iso import NativeISOError, _section_ranges

    first = rb"File data lba: 0, 1, 1, 2048, '/un\\usual/na\303\257ve.txt'"
    second = rb"File data lba: 1, 4, 1, 22, '/un\\usual/na\303\257ve.txt'"
    assert _section_ranges([first, second], 10240) == {
        "/un\\usual/naïve.txt": [(2048, 2048), (8192, 22)]}
    with pytest.raises(NativeISOError, match="outside"):
        _section_ranges([first, second], 8192)
    with pytest.raises(NativeISOError, match="ambiguous"):
        _section_ranges([first, first], 10240)
