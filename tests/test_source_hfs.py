"""Synthetic classic-HFS checks, including the real pinned DiskArc bridge."""
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import zlib

import pytest

from creeperman import source_hfs
from creeperman.media_reader import UnsupportedOpticalFilesystem
from creeperman.source_media import iso_records


@pytest.fixture(scope="module")
def fixture():
    data = json.loads((Path(__file__).parent / "fixtures/classic_hfs.json").read_text())
    raw = zlib.decompress(base64.b64decode(data["zlib_base64"], validate=True))
    assert len(raw) == data["bytes"]
    assert hashlib.sha256(raw).hexdigest() == data["sha256"]
    return raw, data


@pytest.fixture
def real_reader():
    if not source_hfs.reader_identity()["available"]:
        pytest.skip("build the pinned classic HFS helper and set CREEPERMAN_HFS_HELPER")


def with_apm(hfs, prefix=b""):
    """A test carrier map, not a filesystem writer; ISO system area is unused."""
    offset = max(16 * 1024, (len(prefix) + 511) // 512 * 512)
    raw = bytearray(prefix.ljust(offset, b"\0") + hfs)
    raw[:8] = b"ER\x02\x00" + (len(raw) // 512).to_bytes(4, "big")
    for index, (start, count, name, kind) in enumerate([
            (1, 2, b"Partition map", b"Apple_partition_map"),
            (offset // 512, len(hfs) // 512, b"Synthetic HFS", b"Apple_HFS")], 1):
        entry = (b"PM\0\0" + (2).to_bytes(4, "big") + start.to_bytes(4, "big") +
                 count.to_bytes(4, "big") + name.ljust(32, b"\0") + kind.ljust(32, b"\0"))
        raw[index * 512:index * 512 + 80] = entry
    return bytes(raw), offset


def iso_prefix():
    pycdlib = pytest.importorskip("pycdlib")
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3)
    body = b'<a href="https://iso.example.org/">ISO view</a>'
    image.add_fp(io.BytesIO(body), len(body), iso_path="/INDEX.HTM;1")
    output = io.BytesIO()
    image.write_fp(output)
    image.close()
    return output.getvalue()


def parse(raw):
    task = {"source_id": "synthetic-hfs", "origin_family": "synthetic-fixture",
            "source_url": "https://download.example.org/1997/source.iso",
            "format": "iso9660", "publication_year": 1997, "observed_year": 1998,
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}
    reports = []
    stream = io.BytesIO(raw)
    rows = list(iso_records(None, task, lambda phase, counters: reports.append(counters), stream=stream))
    assert not stream.closed
    return rows, reports


def test_bare_and_apm_probe_use_original_offsets(fixture):
    raw, _ = fixture
    bare = source_hfs.probe_views(io.BytesIO(raw), len(raw))
    assert len(bare) == 1
    assert bare[0]["filesystem"] == "classic_hfs"
    assert bare[0]["partition_offset"] == 0 and bare[0]["partition_index"] is None
    mapped, offset = with_apm(raw)
    view, = source_hfs.probe_views(io.BytesIO(mapped), len(mapped))
    assert view["partition_index"] == 2 and view["partition_offset"] == offset
    assert view["partition_bytes"] == len(raw)


@pytest.mark.parametrize("signature,kind", [(b"H+", "hfs_plus"), (b"HX", "hfsx")])
def test_hfs_plus_is_not_misreported_as_classic(fixture, signature, kind):
    raw = bytearray(fixture[0])
    raw[1024:1026] = signature
    assert source_hfs.probe_views(io.BytesIO(raw), len(raw))[0]["filesystem"] == kind
    raw[1024:1026] = b"BD"
    raw[1148:1150] = signature
    assert source_hfs.probe_views(io.BytesIO(raw), len(raw))[0]["filesystem"] == "hfs_plus_wrapper"


@pytest.mark.parametrize("damage", ["offset", "count", "block"])
def test_invalid_apm_offsets_and_counts_are_rejected(fixture, damage):
    raw = bytearray(with_apm(fixture[0])[0])
    if damage == "offset":
        raw[1032:1036] = (2 ** 32 - 1).to_bytes(4, "big")
    elif damage == "count":
        raw[516:520] = (5000).to_bytes(4, "big")
    else:
        raw[2:4] = (1).to_bytes(2, "big")
    with pytest.raises(ValueError, match="partition"):
        source_hfs.probe_views(io.BytesIO(raw), len(raw))


def test_missing_helper_is_typed_and_revision_is_stable(fixture, monkeypatch):
    monkeypatch.delenv("CREEPERMAN_HFS_HELPER", raising=False)
    identity = source_hfs.reader_identity()
    assert identity["available"] is False and identity["revision"]
    assert source_hfs.reader_identity() == identity
    with pytest.raises(UnsupportedOpticalFilesystem) as captured:
        parse(fixture[0])
    assert captured.value.capability_id == "classic_hfs"
    assert captured.value.backend_revision == identity["revision"]


def test_installing_runtime_reprobes_unchanged_dotnet_host(tmp_path, monkeypatch):
    helper = tmp_path / "Creeperman.Hfs.dll"
    helper.write_bytes(b"synthetic DLL for capability-probe control test")
    runner = tmp_path / ("dotnet.exe" if os.name == "nt" else "dotnet")
    runner.write_bytes(b"synthetic unchanged dotnet host")
    runner.chmod(0o755)
    initial_stat = runner.stat()
    runtime = tmp_path / "shared/Microsoft.NETCore.App/10.0.16/System.Private.CoreLib.dll"
    monkeypatch.setenv("CREEPERMAN_HFS_HELPER", str(helper))
    monkeypatch.setenv("CREEPERMAN_DOTNET", str(runner))
    monkeypatch.setattr(source_hfs.time, "monotonic", lambda: 60.0)
    calls = []
    def handshake(command, **kwargs):
        calls.append(command)
        assert kwargs["timeout"] == 5 and command[-1] == "--identity"
        if not runtime.is_file():
            return source_hfs.subprocess.CompletedProcess(command, 150, stdout=b"")
        payload = {"protocol": source_hfs.PROTOCOL, "revision": source_hfs.BRIDGE_REVISION,
                   "read_only": True, "runtime": "10.0.16", "architecture": "X64"}
        return source_hfs.subprocess.CompletedProcess(command, 0, stdout=json.dumps(payload).encode())
    monkeypatch.setattr(source_hfs.subprocess, "run", handshake)
    absent = source_hfs.reader_identity()
    assert absent["available"] is False
    assert source_hfs.reader_identity() == absent and len(calls) == 1
    runtime.parent.mkdir(parents=True)
    runtime.write_bytes(b"synthetic installed .NET runtime")
    installed = source_hfs.reader_identity()
    assert installed["available"] is True and installed["revision"] != absent["revision"]
    assert runner.stat().st_mtime_ns == initial_stat.st_mtime_ns
    assert runner.stat().st_size == initial_stat.st_size
    assert source_hfs.reader_identity() == installed and len(calls) == 2
    copied = tmp_path / "another-installation/Creeperman.Hfs.dll"
    copied.parent.mkdir()
    shutil.copy2(helper, copied)
    monkeypatch.setenv("CREEPERMAN_HFS_HELPER", str(copied))
    assert source_hfs.reader_identity() == installed and len(calls) == 3
    monkeypatch.setattr(source_hfs.time, "monotonic", lambda: 120.0)
    assert source_hfs.reader_identity() == installed and len(calls) == 4


def test_mixed_view_without_hfs_helper_preserves_iso_and_visible_gap(fixture, monkeypatch):
    monkeypatch.delenv("CREEPERMAN_HFS_HELPER", raising=False)
    rows, reports = parse(with_apm(fixture[0], iso_prefix())[0])
    assert {r["hostname"] for k, r in rows if k == "observation"} == {"iso.example.org"}
    assert any(k == "rejection" and r["reason"] == "hfs_reader_unavailable" for k, r in rows)
    optical = next(r["optical_metadata"] for r in reports if "optical_metadata" in r)
    assert optical["complete"] is False
    assert [v["state"] for v in optical["views"]] == ["complete", "unsupported"]


def test_real_reader_reads_both_forks_and_macroman_filename(fixture, real_reader):
    raw, data = fixture
    expected = {m["path"]: m for m in data["members"]}
    class Borrowed(io.BytesIO):
        ranges = []
        def read(self, amount=-1):
            assert 0 <= amount <= source_hfs.MAX_READ
            self.ranges.append((self.tell(), amount))
            return super().read(amount)
        def write(self, data):
            pytest.fail("the borrowed original must not be modified")
    source = Borrowed(raw)
    view, = source_hfs.probe_views(source, len(raw))
    with source_hfs.Reader(source, len(raw), view) as reader:
        assert reader.volume["read_only"] is True
        seen = set()
        for member in reader.members():
            if member["directory"]:
                continue
            seen.add(member["path"])
            wanted = expected[member["path"]]
            assert member["cnid"] == wanted["cnid"]
            for part in ("data", "resource"):
                with reader.open_fork(member, part) as stream:
                    assert stream.read() == base64.b64decode(wanted[part + "_base64"])
                    stream.seek(0)
                    assert stream.read(3) == base64.b64decode(wanted[part + "_base64"])[:3]
                    with pytest.raises(io.UnsupportedOperation):
                        stream.write(b"unsafe")
        assert seen == expected.keys()
    assert not source.closed
    assert source.ranges and max(length for _, length in source.ranges) <= 65536


@pytest.mark.parametrize("carrier", ["bare", "apm", "hybrid"])
def test_formal_hfs_parser_extracts_typed_text_and_keeps_date_scope(fixture, real_reader, carrier):
    raw = fixture[0]
    if carrier != "bare":
        raw, _ = with_apm(raw, iso_prefix() if carrier == "hybrid" else b"")
    rows, reports = parse(raw)
    observations = [r for k, r in rows if k == "observation"]
    hosts = {r["hostname"] for r in observations}
    assert {"hfs.example.org", "www.literal.example.org", "html.hfs.example.org"} <= hosts
    assert ("iso.example.org" in hosts) == (carrier == "hybrid")
    for row in observations:
        assert row["observed_year"] is None and row["year_evidence_for_target"] is False
    text = next(r for r in observations if r["hostname"] == "hfs.example.org")
    binding = text["media_member"]
    assert binding["member_path"] == "/Directory/Répertoire"
    assert binding["file_type"] == int.from_bytes(b"TEXT", "big")
    assert binding["creator"] == int.from_bytes(b"ttxt", "big")
    assert binding["hfs_cnid"] == 17 and binding["hfs_fork"] == "data"
    assert binding["date_semantics"] == "filesystem_dates_not_website_years"
    assert bytes.fromhex(binding["raw_filename_hex"]).decode("mac_roman") == "Répertoire"
    assert text["locator"].startswith(f"hfs:{binding['partition_offset']}:17:data")
    assert any(k == "rejection" and r["reason"] == "hfs_resource_fork_unparsed" for k, r in rows)
    metadata = next(r["hfs_metadata"] for r in reports if "hfs_metadata" in r)
    assert metadata["state"] == "complete"
    assert metadata["coverage_complete"] is False  # resource format is explicitly not decoded
    assert metadata["member_parse_outcomes"]["parsed"] == 2
    assert next(r["optical_metadata"] for r in reports if "optical_metadata" in r)["complete"] is False


def test_corrupt_hfs_does_not_hide_valid_iso_view(fixture, real_reader):
    corrupt = bytearray(len(fixture[0]))
    corrupt[1024:1026] = b"BD"
    raw, _ = with_apm(bytes(corrupt), iso_prefix())
    rows, reports = parse(raw)
    assert {r["hostname"] for k, r in rows if k == "observation"} == {"iso.example.org"}
    assert any(k == "rejection" and r["reason"] == "hfs_view_unreadable" for k, r in rows)
    optical = next(r["optical_metadata"] for r in reports if "optical_metadata" in r)
    assert optical["complete"] is False and optical["views"][1]["state"] == "corrupt"


def test_corrupt_iso_does_not_hide_valid_hfs_view(fixture, real_reader):
    corrupt = bytearray(65536)
    corrupt[32768:32775] = b"\x01CD001\x01"
    raw, _ = with_apm(fixture[0], bytes(corrupt))
    rows, reports = parse(raw)
    assert {r["hostname"] for k, r in rows if k == "observation"} == {
        "hfs.example.org", "www.literal.example.org", "html.hfs.example.org"}
    assert any(k == "rejection" and r["reason"] == "iso_view_unreadable" for k, r in rows)
    optical = next(r["optical_metadata"] for r in reports if "optical_metadata" in r)
    assert optical["complete"] is False and optical["views"][0]["state"] == "unreadable"


@pytest.mark.parametrize("source_error", [OSError, BrokenPipeError])
def test_original_budget_exception_closes_helper_and_is_not_corruption(fixture, real_reader, monkeypatch, source_error):
    raw = fixture[0]
    class BudgetExceeded(source_error):
        pass
    failure = BudgetExceeded("original Range grant exhausted")
    class BudgetSource(io.BytesIO):
        def read(self, amount=-1):
            raise failure
    source = BudgetSource(raw)
    view, = source_hfs.probe_views(io.BytesIO(raw), len(raw))
    opened = []
    real_popen = source_hfs.subprocess.Popen
    def launch(*args, **kwargs):
        process = real_popen(*args, **kwargs)
        opened.append(process)
        return process
    monkeypatch.setattr(source_hfs.subprocess, "Popen", launch)
    with pytest.raises(BudgetExceeded) as captured:
        with source_hfs.Reader(source, len(raw), view):
            pytest.fail("opening the volume must read original bytes")
    assert captured.value is failure
    assert len(opened) == 1 and opened[0].poll() is not None
    assert not source.closed


def test_fragmented_data_and_resource_forks_follow_overflow_extents(real_reader):
    fixture = json.loads((Path(__file__).parent / "fixtures/classic_hfs_fragmented.json").read_text())
    raw = zlib.decompress(base64.b64decode(fixture["zlib_base64"], validate=True))
    assert len(raw) == fixture["bytes"] and hashlib.sha256(raw).hexdigest() == fixture["sha256"]
    assert len(fixture["extents"]["16:data"]) > 3
    assert len(fixture["extents"]["16:rsrc"]) > 3
    source = io.BytesIO(raw)
    view, = source_hfs.probe_views(source, len(raw))
    with source_hfs.Reader(source, len(raw), view) as reader:
        for member in reader.members():
            if member["path"] != "Fragmented":
                continue
            assert member["cnid"] == 16
            for fork in ("data", "resource"):
                with reader.open_fork(member, fork) as stream:
                    assert hashlib.sha256(stream.read()).hexdigest() == fixture[fork + "_sha256"]
                    stream.seek(2048 * 63)
                    tail = stream.read()
                    if fork == "data":
                        assert tail.startswith(b"chunk-63 https://fragment-63.example.org/\r")
                    else:
                        assert tail == bytes([63]) * 2048
            break
        else:
            pytest.fail("fragmented member absent")
    rows, _ = parse(raw)
    observations = [r for k, r in rows if k == "observation"]
    assert {r["hostname"] for r in observations} == {f"fragment-{i:02}.example.org" for i in range(64)}
    assert all(r["media_member"]["filesystem_created"].startswith("1998-") for r in observations)
    assert all(r["observed_year"] is None and r["year_evidence_for_target"] is False for r in observations)


def test_classic_hfs_document_metadata_keeps_native_locator_and_never_assigns_edition(fixture, monkeypatch):
    """A title or copyright used to abort the entire HFS result with KeyError('iso_namespace')."""
    from creeperman import source_document_metadata
    from creeperman.core import canonical

    bodies = {"Cover.htm": b"<title>1997 edition</title>",
              "Readme.txt": b"Copyright 1998, publisher. https://directory.example.org/item"}

    class Reader:
        volume = {}

        def __init__(self, stream, size, view):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def members(self):
            for cnid, (name, body) in enumerate(bodies.items(), 20):
                yield {"directory": False, "path": name, "cnid": cnid,
                       "raw_name": base64.b64encode(name.encode()).decode(),
                       "file_type": 0, "creator": 0, "created": None, "modified": None,
                       "data_length": len(body), "resource_length": 0, "damaged": False, "dubious": False}

        def open_fork(self, member):
            return io.BytesIO(bodies[member["path"]])

    monkeypatch.setattr(source_hfs, "Reader", Reader)
    monkeypatch.setattr(source_hfs, "reader_identity", lambda: {"available": True})
    image, offset = with_apm(fixture[0])
    rows, reports = parse(image)
    view, = [report["hfs_metadata"] for report in reports if "hfs_metadata" in report]
    assert view["state"] == "complete" and view["member_parse_outcomes"]["parsed"] == 2
    summary = view["document_members"]
    assert len(summary["members"]) == 2 and summary["omitted_members"] == 0
    assert sum(len(canonical(entry)) for entry in summary["members"]) == summary["retained_bytes"]
    for cnid, entry in enumerate(summary["members"], 20):
        member = entry["media_member"]
        assert member["filesystem"] == "classic_hfs" and member["hfs_cnid"] == cnid
        assert member["partition_offset"] == offset and member["partition_index"] == 2
        assert member["hfs_fork"] == "data" and entry["member_locator"] == f"hfs:{offset}:{cnid}:data"
        assert member["member_bytes"] == len(bodies[member["member_path"][1:]])
        assert "iso_namespace" not in member and "byte_ranges" not in member
        assert entry["document"]["year_evidence_for_target"] is False
    observed, = [record for kind, record in rows if kind == "observation"]
    assert observed["hostname"] == "directory.example.org" and observed["observed_year"] is None
    monkeypatch.setattr(source_document_metadata, "MEMBER_METADATA_BYTES", 1)
    bounded, reports = parse(image)
    assert bounded == rows
    cap, = [report["hfs_metadata"]["document_members"] for report in reports if "hfs_metadata" in report]
    assert not cap["members"] and cap["omitted_members"] == 2
