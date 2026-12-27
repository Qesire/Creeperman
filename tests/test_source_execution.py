"""Synthetic parser fixtures; these do not claim any production host-years."""
import gzip
import hashlib
import io
import json
import os
import tarfile
import zipfile

import pytest

from creeperman.core import canonical
from creeperman.source_execution import FORMATS, parse_bytes, parse_to_file
from creeperman.sources import FORMATS as SOURCE_FORMATS


def task(raw, fmt, **extra):
    return {"schema": "source-execution-v1", "source_id": "synthetic-fixture",
            "origin_family": "fixture-family", "source_url": "https://source.example.org/original",
            "source_document_id": "fixture-document", "format": fmt,
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}, **extra}


def parse(raw, fmt, **extra):
    manifest, data = parse_bytes(task(raw, fmt, **extra), raw)
    assert manifest["result"] == {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
    assert manifest["qualified_new_host_years"] is None
    assert manifest["qualified_new_eed"] is None
    return manifest, [json.loads(line) for line in data.splitlines()]


def test_output_expansion_near_capacity_does_not_reserve_written_bytes_twice(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman import source_execution, source_storage_space

    raw = b"http://example.org/\n"
    original = tmp_path / "original"
    original.write_bytes(raw)
    destination = tmp_path / "result.jsonl"
    quantum = source_storage_space.UPDATE_BYTES
    rows = [
        ("observation", {"hostname": "example.org", "observed_year": None, "payload": "a" * (quantum - 2048)}),
        ("observation", {"hostname": "other.example.org", "observed_year": None, "payload": "b" * 4096}),
    ]
    monkeypatch.setattr(source_execution, "_parsed", lambda *args, **kwargs: iter(rows))

    def disk_usage(path):
        written = sum(item.stat().st_size for item in tmp_path.glob(".result.jsonl.*.tmp"))
        return SimpleNamespace(free=9 * 1024 * 1024 - written)

    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", disk_usage)
    pool = source_storage_space.SpaceReservations(tmp_path, group="synthetic-output")
    result = parse_to_file(task(raw, "urls"), original, destination,
                           workspace_reserve=lambda size: pool.reserve("result", size, kind="result"))
    assert quantum < result["result"]["bytes"] < 9 * 1024 * 1024
    assert result["result"]["bytes"] == destination.stat().st_size
    assert result["stats"]["observations"] == 2
    assert pool.snapshot()["reserved_remaining_bytes"] == 0


def test_known_member_reclaims_unused_output_quantum_without_false_storage_wait(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman import source_execution, source_storage_space

    raw = b"http://example.org/\n"
    original = tmp_path / "original"
    original.write_bytes(raw)
    destination = tmp_path / "result.jsonl"
    pool = source_storage_space.SpaceReservations(tmp_path, group="synthetic-member")

    def parsed_rows(*args, workspace_reserve, **kwargs):
        yield "observation", {"hostname": "example.org", "observed_year": None, "payload": "a" * 1000}
        # 8 MiB of speculative output + 9 MiB member exceeds 16 MiB,
        # while the real output plus that member fits comfortably.
        with workspace_reserve(9 * 1024 * 1024):
            yield "observation", {"hostname": "other.example.org", "observed_year": None}

    def disk_usage(path):
        written = sum(item.stat().st_size for item in tmp_path.glob(".result.jsonl.*.tmp"))
        return SimpleNamespace(free=16 * 1024 * 1024 - written)

    monkeypatch.setattr(source_execution, "_parsed", parsed_rows)
    monkeypatch.setattr(source_storage_space.shutil, "disk_usage", disk_usage)
    result = parse_to_file(task(raw, "urls"), original, destination,
                           workspace_reserve=lambda size: pool.reserve(
                               "result" if size is None else "member", size,
                               kind="result" if size is None else "workspace"))
    assert result["stats"]["observations"] == 2
    assert pool.snapshot()["reserved_remaining_bytes"] == 0


def test_cdxj_preserves_evidence_and_rejections_without_qualification():
    raw = (b'org,example)/ 19990101000000 {"url":"http://example.org/","status":"200","mime":"text/html","digest":"SHA1:old","offset":"12"}\n' * 66
           + b'org,example,www)/ 19990101000000 {"url":"http://www.example.org/","status":"302"}\n'
           + b'broken index row\n')
    manifest, rows = parse(raw, "cdxj")
    assert manifest["stats"] == {"records": 68, "observations": 67, "source_links": 0, "rejected": 1}
    assert {(r["record"]["hostname"], r["record"]["observed_year"]) for r in rows[:-1]} == {
        ("example.org", 1999), ("www.example.org", 1999)}
    assert rows[0]["record"]["archive_digest"] == "SHA1:old"
    assert rows[0]["record"]["index_payload"]["offset"] == "12"
    assert rows[0]["record"]["date_semantics"] == "archive_capture_timestamp"
    assert rows[-1]["record_type"] == "rejection"
    assert rows[-1]["record"]["input_record_line"] == 68
    assert all(r["input"] == task(raw, "cdxj")["input"] for r in rows)


@pytest.mark.parametrize("suffix", ["100", "- 50 archive.arc.gz", "- - 50 archive.arc.gz", "- - 100 50 archive.arc.gz"])
def test_classic_cdx_layouts_preserve_original_host_date_and_location(suffix):
    raw = f'com,example)/ 19990102030405 http://www.example.com/ text/html 200 ABC {suffix}\n'.encode()
    manifest, rows = parse(raw, "cdx")
    record = rows[0]["record"]
    assert record["hostname"] == "www.example.com"  # Never derived from folded SURT.
    assert record["observed_year"] == 1999 and record["capture_timestamp"] == "19990102030405"
    assert record["index_format"] == "cdx" and record["locator"] == "line:1"
    assert record["capture_status"] == "200" and record["capture_mimetype"] == "text/html"
    assert manifest["observation_profile"]["core_year_records"] == 1


def test_classic_cdx_declared_columns_gzip_and_invalid_rows():
    raw = (b' CDX a b N s m k\n'
           b'http://www.example.com/ 19990102030405 com,example)/ 200 text/html ABC\n'
           b'http://example.com/ 19990102030405 com,example)/ 200 text/html DEF\n'
           b'http://bad.example.com/ 19990231000000 com,example,bad)/ 200 text/html XXX\n'
           b' CDX N b b a\n'
           b'com,example)/ 19990102030405 19990102030405 http://example.com/\n')
    manifest, rows = parse(gzip.compress(raw, mtime=0), "cdx")
    assert manifest["stats"] == {"records": 5, "observations": 2, "source_links": 0, "rejected": 3}
    assert [r["record"]["hostname"] for r in rows[:2]] == ["www.example.com", "example.com"]
    assert [r["record"]["locator"] for r in rows[:2]] == ["line:2", "line:3"]
    assert rows[0]["record"]["index_columns"] == ["a", "b", "N", "s", "m", "k"]
    assert [r["record"]["input_record_line"] for r in rows[2:]] == [4, 5, 6]


def test_classic_cdx_unknown_layout_cannot_become_a_dated_observation():
    _, rows = parse(b'com,example)/ 19990102030405 http://example.com/ text/html 200 ABC\n', "cdx")
    assert rows[0]["record_type"] == "rejection"
    assert rows[0]["record"]["reason"] == "unsupported CDX column layout"


def test_current_html_never_uses_paper_year_or_year_mentions():
    raw = b'''<h1>1997 web corpus</h1><ul><li><a href="/dataset.cdxj.gz">Download 1997</a></li></ul>
        <img src="http://images.example.net/logo.gif"><base href="https://cdn.example.org/archives/">
        <meta name="citation_doi" content="10.1234/fixture">'''
    manifest, rows = parse(raw, "html", year_mentions=[1997], publication_year=1997, observed_year=1997)
    observations = [r["record"] for r in rows if r["record_type"] == "observation"]
    assert len(observations) == 2
    assert all(r["observed_year"] is None and r["source_observed_year"] is None
               and r["year_evidence_for_target"] is False for r in observations)
    links = [r["record"] for r in rows if r["record_type"] == "source_link"]
    assert links[0]["url"] == "https://cdn.example.org/dataset.cdxj.gz"
    assert links[0]["section_headings"] == ["1997 web corpus"]
    assert links[0]["primary_item_link"] is True
    assert links[1]["url"] == "https://doi.org/10.1234/fixture"
    assert manifest["source_document_id"] == "fixture-document"


@pytest.mark.parametrize("fmt", ["html", "text"])
def test_obscured_ftp_example_cannot_discard_other_document_references(fmt):
    # A publisher masks an address in an FTP tutorial with a nonbreaking
    # space. The scanned URL then ends halfway through a bracketed label.
    address = "ftp://username:[email\xa0protected]/docs"
    body = (f"<p>&lt;{address}&gt;</p>" if fmt == "html" else f"<{address}>")
    _, rows = parse((body+"\nhttps://ok.example.org/report").encode(), fmt)
    assert [r["record"]["url"] for r in rows if r["record_type"] == "source_link"] == [
        "https://ok.example.org/report"]
    observed, = [r["record"] for r in rows if r["record_type"] == "observation"]
    assert observed["hostname"] == "ok.example.org" and observed["year_evidence_for_target"] is False


@pytest.mark.parametrize("bad", [
    '<a href="https://[invalid">broken authority</a>',
    '<a href="//bad／host.example">invalid normalized authority</a>',
    '<a href="https://user:pass@bad.example/">credentials</a>',
    '<base href="https://[invalid">',
])
def test_invalid_html_link_or_base_preserves_valid_relative_links(bad):
    _, rows = parse((bad+'<a href="good">Good</a>').encode(), "html")
    assert [r["record"]["url"] for r in rows if r["record_type"] == "source_link"] == [
        "https://source.example.org/good"]


def test_invalid_tei_target_does_not_suppress_next_target_or_valid_ipv6():
    _, rows = parse(b'<TEI><ref target="https://[oops https://[2001:db8::1]/ok">Test</ref></TEI>', "tei")
    assert [r["record"]["url"] for r in rows if r["record_type"] == "source_link"] == [
        "https://[2001:db8::1]/ok"]


def test_observation_keeps_original_page_binding_separate_from_aggregate_input():
    record = {"hostname": "www.example.org", "original_url": "http://www.example.org/",
              "observed_year": 1998, "source_sha256": "1" * 64,
              "source_ref": {"sha256": "1" * 64, "bytes": 123},
              "index_source_ref": {"sha256": "2" * 64, "bytes": 12},
              "source_id": "old-task-id", "origin_family": "old-family", "locator": "record:9"}
    raw = canonical(record)
    _, rows = parse(raw, "observations", source_locator={"member": "original.jsonl"})
    result = rows[0]["record"]
    for key in ("source_sha256", "source_ref", "index_source_ref", "locator"):
        assert result[key] == record[key]
    assert result["source_id"] == "synthetic-fixture"
    assert rows[0]["source_locator"] == {"member": "original.jsonl"}
    assert rows[0]["input"]["sha256"] != result["source_sha256"]


@pytest.mark.parametrize("fmt, raw, hosts, year", [
    ("hosts", b"www.example.org\n", ["www.example.org"], None),
    ("urls", b"http://example.org/path\n", ["example.org"], None),
    ("mbox", b"From sender Sat Jan 1 00:00:00 2000\nDate: Sat, 1 Jan 2000 00:00:00 +0000\n\nhttp://mail.example.org/\n", ["mail.example.org"], 2000),
    ("jisc", b"1999|source.example.org|target.example.org\t2\n", ["source.example.org", "target.example.org"], 1999),
    ("dmoz-rdf", b'<RDF xmlns:r="urn:r"><ExternalPage r:about="http://directory.example.org/"/></RDF>', ["directory.example.org"], None),
    ("pages-jsonl", canonical({"source_original_url": "http://page.example.org/", "observed_year": 1998, "html": '<a href="http://target.example.org/">target</a>'}), ["page.example.org", "target.example.org"], 1998),
    ("text-jsonl", canonical({"text": "http://text.example.org/", "observed_year": 1997}), ["text.example.org"], 1997),
])
def test_existing_streaming_formats_and_gzip_without_a_filename_suffix(tmp_path, fmt, raw, hosts, year):
    compressed = gzip.compress(raw, mtime=0)
    original = tmp_path / hashlib.sha256(compressed).hexdigest()
    original.write_bytes(compressed)
    output = tmp_path / "result.jsonl"
    manifest = parse_to_file(task(compressed, fmt), original, output)
    records = [json.loads(line)["record"] for line in output.read_bytes().splitlines()]
    assert [r["hostname"] for r in records] == hosts
    assert all(r["observed_year"] == year for r in records)
    assert manifest["compression"] == "gzip"


def test_existing_archive_adapters_have_no_baseline_dependency(tmp_path):
    assert set(SOURCE_FORMATS) <= set(FORMATS)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("fixture.txt", "From 123\nDate: Sat, 1 Jan 2000 00:00:00 +0000\n\nhttp://usenet.example.org/\n")
    _, rows = parse(buffer.getvalue(), "usenet-zip")
    assert rows[0]["record"]["hostname"] == "usenet.example.org"
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        page = b'Date: Wed, 01 Jan 1997 00:00:00 GMT\nContent-Type: text/html\n\n<a href="http://target.example.org/">target</a>'
        member = tarfile.TarInfo("misc/http:^^webkb.example.org^index.html")
        member.size = len(page)
        archive.addfile(member, io.BytesIO(page))
    _, rows = parse(buffer.getvalue(), "webkb-tar")
    assert rows[0]["record"]["hostname"] == "webkb.example.org"
    assert rows[0]["record"]["observed_year"] == 1997
    assert rows[1]["record"]["year_evidence_for_target"] is False


@pytest.mark.parametrize("compressed", [False, True])
def test_warc_preserves_capture_time_and_target_reference_distinction(compressed):
    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter
    buffer = io.BytesIO()
    writer = WARCWriter(buffer, gzip=compressed)
    headers = StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.1")
    record = writer.create_warc_record("http://capture.example.org/", "response",
            payload=io.BytesIO(b'<a href="http://outlink.example.org/">outlink</a>'), http_headers=headers,
            warc_headers_dict={"WARC-Date": "1999-01-01T00:00:00Z"})
    writer.write_record(record)
    _, rows = parse(buffer.getvalue(), "warc")
    source, reference = [r["record"] for r in rows]
    assert source["capture_date"] == "1999-01-01T00:00:00Z"
    assert source["record_id"] == record.rec_headers.get_header("WARC-Record-ID")
    assert source["observed_year"] == 1999
    assert reference["year_evidence_for_target"] is False
    assert reference["source_date_semantics"] == "WARC-Date"


@pytest.mark.parametrize("compressed", [False, True])
def test_arc_native_headers_are_deterministic_and_do_not_date_outlinks(compressed):
    payload = b'HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n<a href="http://outlink.example.org/">link</a>'
    raw = b'http://www.capture.example.org/ 192.0.2.1 19990102030405 text/html ' + str(len(payload)).encode() + b'\n' + payload + b'\n'
    if compressed:
        raw = gzip.compress(raw, mtime=0)
    first, rows = parse(raw, "arc")
    second, again = parse(raw, "arc")
    assert first == second and rows == again
    source, reference = [r["record"] for r in rows]
    assert source["hostname"] == "www.capture.example.org" and source["observed_year"] == 1999
    assert source["capture_date"] == "19990102030405" and source["date_semantics"] == "ARC-archive-date"
    assert source["time_envelope"]["source_kind"] == "arc"
    assert source["time_envelope"]["archive_date"] == "19990102030405"
    assert "record_id" not in source  # ARC has no original WARC UUID.
    assert reference["year_evidence_for_target"] is False
    assert reference["source_date_semantics"] == "ARC-archive-date"


def test_missing_archive_dependency_excludes_arc_but_keeps_cdx(monkeypatch):
    from creeperman import source_execution
    lookup = source_execution.importlib.util.find_spec
    monkeypatch.setattr(source_execution.importlib.util, "find_spec",
                        lambda name: None if name.startswith("warcio") else lookup(name))
    capabilities = source_execution.parser_capabilities()
    assert "cdx" in capabilities["formats"] and "cdxj" in capabilities["formats"]
    assert "arc" not in capabilities["formats"] and "warc" not in capabilities["formats"]
    assert set(capabilities["unavailable_formats"]) == {"arc", "warc", "iso9660", "archive-tar", "archive-zip"}


def test_text_boundaries_long_tokens_and_tei_element_provenance():
    raw = ("a" * 65528 + " http://boundary.example.org/; next 10.1234/fixture\n"
           + "http://too-long.example.org/" + "x" * 9000 + "\n"
           + "z" * 70000 + "http://suffix.example.org/ ").encode()
    _, rows = parse(raw, "text")
    assert [r["record"]["url"] for r in rows if r["record_type"] == "source_link"] == [
        "http://boundary.example.org/", "https://doi.org/10.1234/fixture", "http://suffix.example.org/"]
    assert [r["record"]["hostname"] for r in rows if r["record_type"] == "observation"] == [
        "boundary.example.org", "suffix.example.org"]
    assert [r["record"]["reason"] for r in rows if r["record_type"] == "rejection"] == [
        "literal_url_limit_exceeded"]
    assert rows[0]["record"]["position"] == ["character", 65529]
    raw = b'<TEI><text><ref target="http://tei.example.org/"><hi>Fixture</hi> link</ref><idno type="DOI">10.1234/tei</idno></text></TEI>'
    _, rows = parse(raw, "tei")
    assert rows[0]["record"]["context"] == "Fixture link"
    assert rows[0]["record"]["position"] == ["element", 2]
    assert rows[1]["record"]["url"] == "https://doi.org/10.1234/tei"


def test_repeat_is_deterministic_and_streaming_is_not_store_object_limited(tmp_path, monkeypatch):
    from creeperman import store
    monkeypatch.setattr(store, "MAX_OBJECT", 1)
    raw = b"http://example.org/\n"
    original = tmp_path / "original"
    original.write_bytes(raw)
    first, second = tmp_path / "one", tmp_path / "two"
    events = []
    one = parse_to_file(task(raw, "urls"), original, first, progress=lambda phase, stats: events.append((phase, stats)))
    two = parse_to_file(task(raw, "urls"), original, second)
    memory, result = parse_bytes(task(raw, "urls"), raw)
    assert one == two == memory
    assert first.read_bytes() == second.read_bytes() == result
    assert events[-1][0] == "output_ready"


def test_bad_binding_or_failed_parse_preserves_previous_result(tmp_path):
    original, output = tmp_path / "original", tmp_path / "result"
    raw = b"http://example.org/\n"
    original.write_bytes(raw)
    output.write_bytes(b"previous result")
    invalid = task(raw, "urls")
    invalid["input"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="mismatch"):
        parse_to_file(invalid, original, output)
    original.write_bytes(b"not-json\n")
    with pytest.raises(ValueError):
        parse_to_file(task(original.read_bytes(), "pages-jsonl"), original, output)
    assert output.read_bytes() == b"previous result"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["original", "result"]


def test_mutation_during_parse_does_not_publish(tmp_path):
    original, output = tmp_path / "original", tmp_path / "result"
    raw = b"http://example.org/\n"
    original.write_bytes(raw)
    denied = []
    def mutate(phase, counters):
        if phase == "input_verified":
            try:
                original.write_bytes(b"http://changed.org/\n")
            except PermissionError as exc:
                if os.name != "nt":
                    raise
                denied.append(exc)
    if os.name == "nt":
        manifest = parse_to_file(task(raw, "urls"), original, output, progress=mutate)
        assert denied and original.read_bytes() == raw
        assert manifest["input"] == task(raw, "urls")["input"]
        assert json.loads(output.read_bytes())["record"]["hostname"] == "example.org"
    else:
        with pytest.raises(ValueError, match="changed during parsing"):
            parse_to_file(task(raw, "urls"), original, output, progress=mutate)
        assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="native Windows sharing semantics")
@pytest.mark.parametrize("phase", ["input_verified", "output_ready", "verification"])
@pytest.mark.parametrize("operation", ["write", "replace"])
def test_windows_input_guard_does_not_depend_on_fingerprint_ticks(tmp_path, monkeypatch, phase, operation):
    from creeperman import source_execution
    raw, changed = b"http://example.org/\n", b"http://changed.org/\n"
    assert len(raw) == len(changed)
    original, replacement, output = tmp_path / "original", tmp_path / "replacement", tmp_path / "result"
    original.write_bytes(raw)
    replacement.write_bytes(changed)
    fixed = source_execution._fingerprint(original.stat())
    monkeypatch.setattr(source_execution, "_fingerprint", lambda _: fixed)
    denied = []
    def attempt():
        with pytest.raises(PermissionError):
            if operation == "write":
                original.write_bytes(changed)
            else:
                replacement.replace(original)
        denied.append(operation)
        assert original.read_bytes() == raw
    def progress(current, counters):
        if current == phase:
            attempt()
    class Verification(dict):
        def update(self, *args, **kwargs):
            if phase == "verification":
                attempt()
            super().update(*args, **kwargs)
    verification = Verification()
    manifest = parse_to_file(task(raw, "urls"), original, output,
                             progress=progress, verification=verification)
    assert denied == [operation]
    assert manifest["input"] == verification["original"]["ref"] == task(raw, "urls")["input"]
    assert json.loads(output.read_bytes())["record"]["hostname"] == "example.org"
    # Protection has ended only after output and proof publication, so normal
    # cache maintenance can subsequently write or replace the original again.
    if operation == "write":
        original.write_bytes(changed)
    else:
        replacement.replace(original)
    assert original.read_bytes() == changed


@pytest.mark.skipif(os.name != "nt", reason="native Windows sharing semantics")
def test_windows_input_guard_rejects_an_existing_writer_and_releases_on_failure(tmp_path):
    raw = b"http://example.org/\n"
    original, output = tmp_path / "original", tmp_path / "result"
    original.write_bytes(raw)
    with original.open("r+b"):
        with pytest.raises(OSError) as failure:
            parse_to_file(task(raw, "urls"), original, output)
        assert failure.value.winerror == 32  # ERROR_SHARING_VIOLATION.
    assert not output.exists()
    def interrupted(phase, counters):
        if phase == "output_ready":
            raise RuntimeError("fixture interrupted before publication")
    with pytest.raises(RuntimeError, match="fixture interrupted"):
        parse_to_file(task(raw, "urls"), original, output, progress=interrupted)
    assert not output.exists()
    original.write_bytes(raw)  # A failed parse must release its read guard.
    assert parse_to_file(task(raw, "urls"), original, output)["input"] == task(raw, "urls")["input"]


@pytest.mark.parametrize("change", [
    {"schema": "wrong"}, {"format": "zip"}, {"input": {"sha256": "a" * 64, "bytes": True}},
    {"source_url": "https://data.commoncrawl.org/input.warc.gz"}, {"origin_family": "Common_Crawl"},
])
def test_invalid_or_excluded_source_binding_rejected(change):
    raw = b"example.org\n"
    with pytest.raises(ValueError):
        parse_bytes({**task(raw, "hosts"), **change}, raw)



def test_nested_dot_arc_html_yields_only_undated_references():
    from creeperman.source_execution import _member_parsed

    raw = b'<HTML><a href="https://example.org/1996">Archive link</a></HTML>'
    member = task(raw, "arc", media_member={"member_path": "/mirror/33.arc;1"},
                  record_locator="iso:joliet_path:/mirror/33.arc;1")
    with io.BufferedReader(io.BytesIO(raw)) as stream:
        rows = list(_member_parsed(stream, member, lambda *args: None))
    observation, = [row for kind, row in rows if kind == "observation"]
    assert observation["observed_year"] is None
    assert observation["year_evidence_for_target"] is False
    assert observation["member_format_detection"]["parsed_as"] == "html"



def test_binary_cdx_and_legacy_host_comments_do_not_abort_other_disc_members():
    from creeperman.source_execution import _member_parsed

    member = {"format": "cdx", "source_url": "", "media_member": {"member_path": "/APP.CDX;1"},
              "record_locator": "iso:iso_path:/APP.CDX;1"}
    with io.BufferedReader(io.BytesIO(b"\x00\xe0\x00\x00binary")) as stream:
        (kind, row), = _member_parsed(stream, member, lambda *args: None)
        assert kind == "rejection" and row["reason"] == "source_index_member_unreadable"
    with io.BufferedReader(io.BytesIO(b"# Copyright \xa9 1994\nexample.org\n")) as stream:
        (kind, row), = _member_parsed(stream, {**member, "format": "hosts"}, lambda *args: None)
        assert kind == "observation" and row["hostname"] == "example.org"
        assert row["observed_year"] is None



def test_nested_software_arc_is_rejected_without_aborting_the_container():
    pytest.importorskip("warcio")
    from creeperman.source_execution import _member_parsed

    member = {"format": "arc", "source_url": "", "media_member": {"member_path": "/FONTS.ARC;1"},
              "record_locator": "iso:iso_path:/FONTS.ARC;1"}
    with io.BufferedReader(io.BytesIO(b"\x1a\x08BlitzFonts\x00\xa9\x00")) as stream:
        (kind, record), = _member_parsed(stream, member, lambda *args: None)
    assert kind == "rejection" and record["reason"] == "source_index_member_unreadable"
    assert record["member_format"] == "arc"
