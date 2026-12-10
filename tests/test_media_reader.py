"""Selective media acquisition contracts; no network or competition originals."""
import hashlib
import io
import json
import sqlite3

import pytest

from creeperman.media_reader import RangeReader, ISOReader, MediaError, main, validate_range_headers

URL = "https://archive.example.org/original.iso"


def transport_for(data, calls, *, etag='"version-one"'):
    def fetch(url, headers, cap):
        start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
        calls.append((url, headers, cap))
        raw = data[start:end + 1]
        return 206, {"content-range": f"bytes {start}-{end}/{len(data)}", "etag": etag}, raw
    return fetch


def reader(tmp_path, data, calls, **kwargs):
    return RangeReader(URL, len(data), tmp_path / "cache.sqlite", block_size=2048,
                       transport=transport_for(data, calls), interval=0, **kwargs)


def test_exact_seek_and_persistent_cache_resume(tmp_path):
    data = bytes(range(256)) * 40; calls = []
    with reader(tmp_path, data, calls) as fp:
        fp.seek(2000)
        assert fp.read(200) == data[2000:2200]
        fp.seek(-50, io.SEEK_END)
        assert fp.read(80) == data[-50:]
        assert fp.read() == b""
        assert len(calls) == 2 and calls[1][1]["If-Match"] == '"version-one"'
    with reader(tmp_path, data, calls) as fp:
        fp.seek(2000)
        assert fp.read(200) == data[2000:2200]
        assert fp.report()["cost"]["requests"] == 0
        assert fp.report()["cost"]["bytes"] == 0
        assert len(calls) == 2


def test_directory_prefetch_combines_only_adjacent_known_blocks(tmp_path):
    block = 2048
    data = b"a" * (8 * block)
    calls = []
    with reader(tmp_path, data, calls, max_bytes=4 * block, max_requests=2) as fp:
        fp.prefetch_directory_blocks([4 * block, 5 * block, block, 2 * block, block + 1])
        assert [call[1]["Range"] for call in calls] == ["bytes=2048-6143", "bytes=8192-12287"]
        assert calls[1][1]["If-Match"] == '"version-one"'
        assert fp.report()["bytes"] == 4 * block
        assert [chunk["start"] for chunk in fp.report()["chunks"]] == [block, 2 * block, 4 * block, 5 * block]


def test_range_receipt_and_all_cache_blocks_roll_back_together(tmp_path):
    data = b"a" * 8192
    calls = []
    with reader(tmp_path, data, calls) as fp:
        fp.db.execute("""
            CREATE TRIGGER fail_second_cache_block BEFORE INSERT ON media_chunks
            WHEN NEW.start=2048 BEGIN SELECT RAISE(ABORT, 'fixture cache failure'); END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="fixture cache failure"):
            fp.read(4096)
        assert calls[0][1]["Range"] == "bytes=0-4095"
        assert fp.meta("unresolved_request") is not None
        assert fp.meta("etag") is None
        assert fp.db.execute("SELECT status,bytes FROM media_requests").fetchone()[:] == (None, 0)
        assert fp.db.execute("SELECT count(*) FROM media_chunks").fetchone()[0] == 0
    with reader(tmp_path, data, calls) as fp:
        with pytest.raises(MediaError, match="previous request did not finish"):
            fp.read(1)
        assert len(calls) == 1


def test_changed_etag_rejected_without_mixing_chunks(tmp_path):
    data = b"a" * 8192; calls = []
    with reader(tmp_path, data, calls) as fp:
        assert fp.read(1) == b"a"
    with RangeReader(URL, len(data), tmp_path / "cache.sqlite", block_size=2048,
                     transport=transport_for(data, calls, etag='"different"'), interval=0) as fp:
        fp.seek(2048)
        with pytest.raises(MediaError, match="ETag changed"): fp.read(1)
        assert fp.db.execute("SELECT count(*) FROM media_chunks").fetchone()[0] == 1
        assert fp.report()["requests"] == 2


@pytest.mark.parametrize("status,headers,body,error", [
    (200, {}, b"ignored range", "expected HTTP 206"),
    (206, {"content-range": "bytes 1-2048/4096", "etag": '"x"'}, b"x" * 2048, "range bounds"),
    (206, {"content-range": "bytes 0-2047/4096", "etag": '"x"'}, b"short", "range bounds"),
    (206, {"content-range": "bytes 0-2047/4096", "etag": 'W/"weak"'}, b"x" * 2048, "strong ETag"),
])
def test_response_contract_never_caches_wrong_bytes(tmp_path, status, headers, body, error):
    calls = []
    def fetch(*args):
        calls.append(args); return status, headers, body
    with RangeReader(URL, 4096, tmp_path / "c.sqlite", block_size=2048, transport=fetch) as fp:
        with pytest.raises(MediaError, match=error): fp.read(1)
        report = fp.report()
        assert len(calls) == 1 and not report["chunks"]
        assert report["bytes"] == len(body)


def test_first_range_with_unknown_size_can_end_at_object_boundary():
    headers = {"content-range": "bytes 0-2047/2048", "etag": '"small-object"'}
    assert validate_range_headers(headers, 0, 65535) == ('"small-object"', 2048)
    assert validate_range_headers(headers, 0, 2047, size=2048) == ('"small-object"', 2048)
    with pytest.raises(MediaError, match="range bounds"):
        validate_range_headers(headers, 0, 65535, size=65536)


def test_redirect_cost_budget_and_scope(tmp_path):
    calls = []
    def fetch(url, headers, cap):
        calls.append(url)
        return 302, {"location": "https://outside.example.net/object.iso"}, b"redirect"
    with RangeReader(URL, 4096, tmp_path / "c.sqlite", transport=fetch) as fp:
        with pytest.raises(MediaError, match="outside approved"): fp.read(1)
        assert len(calls) == 1 and fp.report()["bytes"] == 8
    data = b"a" * 4096
    with RangeReader(URL, len(data), tmp_path / "d.sqlite", block_size=2048,
                     max_requests=1, transport=transport_for(data, []), interval=0) as fp:
        fp.read(1); fp.seek(2048)
        with pytest.raises(MediaError, match="budget exhausted"): fp.read(1)
        assert fp.report()["requests"] == 1


def test_cached_redirect_is_rechecked_against_narrowed_hosts_after_restart(tmp_path):
    mirror = "https://mirror.example.org/original.iso"
    data = b"a" * 4096
    calls = []
    def fetch(url, headers, cap):
        calls.append(url)
        if url == URL:
            return 302, {"location": mirror}, b"redirect"
        assert url == mirror
        return transport_for(data, [])(url, headers, cap)
    cache = tmp_path / "redirect.sqlite"
    with RangeReader(URL, len(data), cache, block_size=2048, transport=fetch, interval=0,
                     allowed_hosts=("archive.example.org", "mirror.example.org")) as fp:
        assert fp.read(1) == b"a"
        assert fp.meta("final_url") == mirror
        assert fp.report()["requests"] == 2
    def must_not_request(*args):
        raise AssertionError("previously allowed mirror must not receive a new request")
    with RangeReader(URL, len(data), cache, block_size=2048, transport=must_not_request,
                     allowed_hosts=("archive.example.org",), interval=0) as fp:
        assert fp.read(1) == b"a"  # Already verified bytes remain reusable offline.
        fp.seek(2048)
        with pytest.raises(MediaError, match="outside approved"):
            fp.read(1)
        assert fp.report()["cost"]["requests"] == 0
        assert fp.report()["requests"] == 2
    assert calls == [URL, mirror]


def test_same_etag_on_new_final_uri_cannot_mix_resources_after_restart(tmp_path):
    mirror = "https://mirror.example.org/original.iso"
    moved = "https://mirror.example.org/another.iso"
    data = b"a" * 4096
    calls = []
    def initial(url, headers, cap):
        calls.append(url)
        if url == URL:
            return 302, {"location": mirror}, b"initial redirect"
        return transport_for(data, [])(url, headers, cap)
    cache = tmp_path / "uri-pinned.sqlite"
    allowed = ("archive.example.org", "mirror.example.org")
    with RangeReader(URL, len(data), cache, block_size=2048, transport=initial,
                     allowed_hosts=allowed, interval=0) as fp:
        assert fp.read(1) == b"a"
        assert fp.meta("validator_url") == mirror
    later = []
    def changed(url, headers, cap):
        later.append(url)
        if url == mirror:
            return 302, {"location": moved}, b"moved"
        # This different resource reuses the same strong ETag and total size.
        # The URI boundary must stop the request before this branch is reached.
        return transport_for(b"b" * len(data), [])(url, headers, cap)
    with RangeReader(URL, len(data), cache, block_size=2048, transport=changed,
                     allowed_hosts=allowed, interval=0) as fp:
        fp.seek(2048)
        with pytest.raises(MediaError, match="validator URI changed"):
            fp.read(1)
        assert fp.report()["cost"]["requests"] == 1  # Only the already bound URI.
        assert fp.report()["cost"]["bytes"] == len(b"moved")
        assert len(fp.report()["chunks"]) == 1
        assert fp.meta("validator_url") == fp.meta("final_url") == mirror
        fp.seek(0)
        assert fp.read(1) == b"a"
    assert calls == [URL, mirror] and later == [mirror]


def test_legacy_cache_requires_one_provenance_uri_before_extension(tmp_path):
    data = b"a" * 6144
    calls = []
    with reader(tmp_path, data, calls) as fp:
        fp.read(1)
        with fp.db:
            fp.db.execute("DELETE FROM media_meta WHERE key='validator_url'")
    with reader(tmp_path, data, calls) as fp:
        fp.seek(2048)
        assert fp.read(1) == b"a"
        assert fp.meta("validator_url") == URL
        with fp.db:
            fp.db.execute("DELETE FROM media_meta WHERE key='validator_url'")
            fp.db.execute("UPDATE media_requests SET url=? WHERE start=0", ("https://archive.example.org/other.iso",))
    with reader(tmp_path, data, calls) as fp:
        assert fp.read(1) == b"a"  # Do not discard or re-fetch original cached bytes.
        fp.seek(4096)
        with pytest.raises(MediaError, match="ambiguous validator URI"):
            fp.read(1)
        assert fp.report()["cost"]["requests"] == 0


def test_rate_limit_persists_and_does_not_retry(tmp_path):
    calls = []
    def fetch(*args):
        calls.append(args); return 429, {"retry-after": "600"}, b"slow down"
    for attempt in range(2):
        with RangeReader(URL, 4096, tmp_path / "c.sqlite", transport=fetch) as fp:
            with pytest.raises(MediaError): fp.read(1)
    assert len(calls) == 1


def test_cache_corruption_and_identity_reuse_are_rejected(tmp_path):
    data = b"a" * 4096
    with reader(tmp_path, data, []) as fp: fp.read(1)
    with sqlite3.connect(tmp_path / "cache.sqlite") as db:
        db.execute("UPDATE media_chunks SET body=?", (b"corrupted",))
    with reader(tmp_path, data, []) as fp:
        with pytest.raises(MediaError, match="hash mismatch"): fp.read(1)
    with pytest.raises(MediaError, match="different original"):
        RangeReader(URL, 8192, tmp_path / "cache.sqlite", block_size=2048)


def iso_fixture():
    pycdlib = pytest.importorskip("pycdlib")
    iso = pycdlib.PyCdlib(); iso.new(interchange_level=3)
    iso.add_directory(iso_path="/SITE")
    contents = {"/SITE/INDEX.LIS;1": b"example.org//00000001.htm http://example.org/\n",
                "/SITE/00000001.HTM;1": b"<title>Fixture original</title>"}
    streams = []
    for path, raw in contents.items():
        stream = io.BytesIO(raw); streams.append(stream)
        iso.add_fp(stream, len(raw), iso_path=path)
    unrelated = io.BytesIO(b"u" * (2 * 1024 * 1024)); streams.append(unrelated)
    iso.add_fp(unrelated, len(unrelated.getvalue()), iso_path="/UNUSED.BIN;1")
    out = io.BytesIO(); iso.write_fp(out); iso.close()
    return out.getvalue(), contents


def issue_iso(page_counts):
    """Make one ordered HTML directory per issue with sector-aligned file extents."""
    pycdlib = pytest.importorskip("pycdlib")
    iso = pycdlib.PyCdlib()
    iso.new(interchange_level=3)
    expected = {}
    for section, count in enumerate(page_counts):
        directory = f"/D{section:02}"
        iso.add_directory(iso_path=directory)
        for number in range(count):
            name = f"{directory}/P{number:04}.HTM;1"
            raw = (name + "\n").encode() + b"h" * (4096 + number % 7 * 600)
            expected[name] = raw
            iso.add_fp(io.BytesIO(raw), len(raw), iso_path=name)
    output = io.BytesIO()
    iso.write_fp(output)
    iso.close()
    return output.getvalue(), expected


@pytest.mark.parametrize("xa", [False, True])
def test_selected_member_runs_join_only_required_blocks_including_cache_islands(tmp_path, xa):
    from creeperman.media_xa import XAForm1Reader

    cooked, expected = issue_iso([20])
    data = xa_wrap(cooked) if xa else cooked
    paths = list(expected)
    # A skipped member leaves a hole. A repeated member changes neither the
    # content nor the order in the exported manifest.
    selected = paths[:8] + paths[9:] + [paths[0]]
    reference = []
    for mode in ("one", "batch"):
        with RangeReader(URL, len(data), tmp_path / mode, block_size=2048, interval=0,
                         max_requests=200, transport=transport_for(data, [])) as fp:
            reader = ISOReader(XAForm1Reader(fp, len(data)) if xa else fp)
            reader.read_file(paths[4])  # Previously cached island during a batch.
            results = (reader.read_files(selected) if mode == "batch"
                       else ((path, reader.read_file(path)) for path in selected))
            assert list(results) == [(p, expected[p]) for p in selected]
            reference.append(fp.report())
    old, new = reference
    assert new["bytes"] == old["bytes"] and new["chunks"] == old["chunks"]
    assert new["requests"] < old["requests"] // 2
    assert new["used_chunk_starts_this_open"] == old["used_chunk_starts_this_open"]


def test_selected_member_batch_retains_prefix_and_budget(tmp_path):
    data, expected = issue_iso([3])
    first, second, third = expected
    # Keep only enough budget for the directory and the first member.
    with reader(tmp_path, data, []) as fp:
        iso = ISOReader(fp)
        assert iso.read_file(first) == expected[first]
        budget = fp.report()["bytes"]
    with RangeReader(URL, len(data), tmp_path / "bounded", block_size=2048, interval=0,
                     max_bytes=budget, transport=transport_for(data, [])) as fp:
        selected = ISOReader(fp).read_files([first, second, third])
        assert next(selected) == (first, expected[first])
        with pytest.raises(MediaError, match="budget"):
            next(selected)
        assert fp.report()["bytes"] == budget
    # A selection error must not hide earlier successes, or fetch a later member.
    with RangeReader(URL, len(data), tmp_path / "missing", block_size=2048, interval=0,
                     transport=transport_for(data, [])) as fp:
        selected = ISOReader(fp).read_files([first, "/D00/MISSING;1", third])
        assert next(selected) == (first, expected[first])
        with pytest.raises(FileNotFoundError):
            next(selected)
        assert fp.report()["bytes"] == budget


def test_xa_directory_batch_profile_matches_recorded_page_counts(tmp_path):
    from creeperman.media_xa import XAForm1Reader

    # Synthetic physical layout, production page counts from the seven scopes
    # in audit/pcuser_software_20261201.json. Both readers use a cold cache.
    counts = [32, 35, 108, 24, 12, 98, 105]
    data, expected = issue_iso(counts)
    raw = xa_wrap(data)
    for block_size in (256 * 1024, 32 * 1024):
        reports = []
        for mode in ("one", "batch"):
            with RangeReader(URL, len(raw), tmp_path / f"{mode}-{block_size}", block_size=block_size,
                             interval=0, max_requests=500, transport=transport_for(raw, [])) as fp:
                iso = ISOReader(XAForm1Reader(fp, len(raw)))
                members = iso.read_files(expected) if mode == "batch" else ((p, iso.read_file(p)) for p in expected)
                for item, original in zip(members, expected.items(), strict=True):
                    assert item == original
                reports.append(fp.report())
        old, new = reports
        assert new["chunks"] == old["chunks"] and new["bytes"] == old["bytes"]
        assert new["requests"] < old["requests"]
        print(f"414 XA pages, block={block_size}: {old['requests']} -> {new['requests']} requests, {new['bytes']} bytes")


def test_selective_iso_matches_mature_full_parser_and_avoids_full_object(tmp_path):
    pycdlib = pytest.importorskip("pycdlib")
    data, expected = iso_fixture(); calls = []
    with reader(tmp_path, data, calls) as fp:
        selective = ISOReader(fp)
        assert [r["member_path"] for r in selective.list_dir("/SITE")] == sorted(expected)
        full = pycdlib.PyCdlib(); full.open_fp(io.BytesIO(data))
        for path, value in expected.items():
            oracle = io.BytesIO(); full.get_file_from_iso_fp(oracle, iso_path=path)
            assert selective.read_file(path) == oracle.getvalue() == value
        full.close()
        assert fp.report()["bytes"] < len(data) // 20
        with pytest.raises(MediaError, match="extraction bound"):
            selective.read_file("/UNUSED.BIN;1", max_bytes=1024)
        with pytest.raises(ValueError): selective.read_file("/SITE/../UNUSED.BIN;1")


def test_local_cli_members_are_bound_to_actual_bytes(tmp_path):
    data, expected = iso_fixture(); path = tmp_path / "original.iso"; path.write_bytes(data)
    out = tmp_path / "selected"
    assert main(["--local", str(path), "--source-id", "fixture", "--origin-family", "fixture",
                 "--directory", "/SITE", "--member", "/SITE/INDEX.LIS;1", "--out", str(out),
                 "--declared-sha1", "1" * 40]) == 0
    manifest = json.loads((out / "members.json").read_text())
    assert manifest["complete"] is True
    assert manifest["container"]["declared_sha1"] == "1" * 40
    assert "full_container_hash_verified" not in manifest["container"]
    member = manifest["members"][0]
    raw = (out / member["local_path"]).read_bytes()
    assert raw == expected["/SITE/INDEX.LIS;1"]
    assert hashlib.sha256(raw).hexdigest() == member["sha256"]
    assert "observed_year" not in member


def test_partial_http_failure_retains_received_bytes_and_never_caches(tmp_path, monkeypatch):
    from http.client import IncompleteRead
    from creeperman import media_reader
    class Response:
        code = 206
        headers = {"Content-Range": "bytes 0-2047/4096", "ETag": '"x"'}
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, limit): raise IncompleteRead(b"partial", 2041)
    class Opener:
        def open(self, *args, **kwargs): return Response()
    monkeypatch.setattr(media_reader, "build_opener", lambda *args: Opener())
    with RangeReader(URL, 4096, tmp_path / "partial.sqlite", block_size=2048) as fp:
        with pytest.raises(MediaError, match="IncompleteRead"): fp.read(1)
        report = fp.report()
        assert report["cost"]["bytes"] == 7
        assert report["attempts"][0]["status"] == 206
        assert "IncompleteRead" in report["attempts"][0]["error"]
        assert report["chunks"] == []

def test_coalesces_only_requested_uncached_spans_and_keeps_block_hashes(tmp_path):
    data = bytes(range(251)) * 60
    calls = []
    with reader(tmp_path, data, calls) as fp:
        fp.seek(3 * 2048)
        fp.read(1)
        fp.seek(504)
        target = bytearray(len(data) - 504)
        assert fp.readinto(target) == len(target)
        assert target == data[504:]
        assert [h["Range"] for _, h, _ in calls] == [
            "bytes=6144-8191", "bytes=0-6143", f"bytes=8192-{len(data)-1}"]
        report = fp.report()
        assert report["bytes"] == len(data)
        for row in report["chunks"]:
            block = data[row["start"]:row["start"] + 2048]
            assert row["sha256"] == hashlib.sha256(block).hexdigest()
    def no_network(*args):
        pytest.fail("unexpected transport call")
    with RangeReader(URL, len(data), tmp_path / "cache.sqlite", block_size=2048,
                     transport=no_network, cache_only=True) as fp:
        assert fp.read() == data
        assert fp.report()["cost"]["requests"] == 0


def test_offline_cli_reads_original_members_and_records_misses(tmp_path):
    data, expected = iso_fixture()
    with reader(tmp_path, data, []) as fp:
        source = ISOReader(fp)
        source.list_dir("/SITE")
        source.read_file("/SITE/INDEX.LIS;1")
    args = ["--url", URL, "--cache", str(tmp_path / "cache.sqlite"), "--size", str(len(data)),
            "--block-size", "2048", "--source-id", "fixture", "--origin-family", "fixture",
            "--directory", "/SITE"]
    out = tmp_path / "offline"
    assert main([*args, "--member", "/SITE/INDEX.LIS;1", "--out", str(out)]) == 0
    manifest = json.loads((out / "members.json").read_text())
    assert (out / manifest["members"][0]["local_path"]).read_bytes() == expected["/SITE/INDEX.LIS;1"]
    receipt = json.loads((out / "range-receipt.json").read_text())
    assert receipt["access_mode"] == "cache_only" and receipt["cost"]["requests"] == 0
    out = tmp_path / "miss"
    assert main([*args, "--member", "/SITE/00000001.HTM;1", "--out", str(out)]) == 1
    receipt = json.loads((out / "range-receipt.json").read_text())
    assert "cache miss" in receipt["error"] and receipt["cost"]["requests"] == 0


def test_witnessed_directory_is_bound_to_cache_and_never_reads_members(tmp_path):
    data, expected = iso_fixture()
    calls = []
    with reader(tmp_path, data, calls) as fp:
        iso = ISOReader(fp)
        root = iso.list_dir("/")
        assert any(row["member_path"] == "/SITE" for row in root)
        site = iso.records["/SITE"]
        offset, length = site.extent_location() * iso.block_size, site.data_length
        with pytest.raises(MediaError, match="witnessed extent"):
            iso.directory_extent("/SITE", byte_offset=offset + 2048, byte_length=length)
        assert offset not in fp.touched
        inventory = iso.directory_extent("/SITE", byte_offset=offset, byte_length=length)
        assert inventory["complete"] and offset in fp.touched
        assert {entry["member_path"] for entry in inventory["entries"]} == set(expected)
        assert all(entry["data_extent"]["byte_offset"] not in fp.touched for entry in inventory["entries"])

    scope_args = ["--source-id", "fixture", "--origin-family", "fixture", "--directory", "/SITE",
                  "--directory-extent", str(offset), str(length)]
    args = ["--url", URL, "--cache", str(tmp_path / "cache.sqlite"), "--size", str(len(data)),
            "--block-size", "2048", *scope_args]
    out = tmp_path / "exact"
    assert main([*args, "--directory-validator", '"version-one"', URL, "--out", str(out)]) == 0
    receipt = json.loads((out / "range-receipt.json").read_bytes())
    assert receipt["cost"]["requests"] == receipt["cost"]["bytes"] == 0
    assert receipt["directory_scope"]["receipt_sha256"] == hashlib.sha256((out / "directory-receipt.json").read_bytes()).hexdigest()
    assert json.loads((out / "directory-receipt.json").read_bytes()) == inventory
    assert inventory["member_reads"] == inventory["unmapped_member_extents"] == 0
    out = tmp_path / "changed"
    assert main([*args, "--directory-validator", '"version-one"', URL + "?other", "--out", str(out)]) == 1
    failed = json.loads((out / "range-receipt.json").read_bytes())
    assert "witnessed directory representation" in failed["error"]
    assert not failed["used_chunk_starts_this_open"] and not (out / "directory.json").exists()
    image = tmp_path / "image.iso"
    image.write_bytes(data)
    out = tmp_path / "local"
    assert main(["--local", str(image), *scope_args, "--out", str(out)]) == 0
    assert json.loads((out / "directory-receipt.json").read_bytes()) == inventory


def xa_wrap(data):
    sync = b"\0" + b"\xff" * 10 + b"\0"
    subheader = b"\x01\x00\x08\x00" * 2
    result = bytearray()
    for start in range(0, len(data), 2048):
        frame = start // 2048 + 150
        mm, sec = divmod(frame, 75 * 60)
        ss, ff = divmod(sec, 75)
        msf = bytes(((n // 10) << 4) + n % 10 for n in (mm, ss, ff))
        result.extend(sync + msf + b"\x02" + subheader + data[start:start+2048] + bytes(280))
    return bytes(result)


def test_mode2_cue_bin_local_and_cached_cli_match_cooked_iso(tmp_path):
    data, expected = iso_fixture()
    binary = tmp_path / "original.bin"
    raw = xa_wrap(data)
    binary.write_bytes(raw)
    cue = tmp_path / "original.cue"
    cue.write_text('FILE "original.bin" BINARY\n TRACK 01 MODE2/2352\n  INDEX 01 00:00:00\n')
    common = ["--cue", str(cue), "--directory", "/SITE", "--source-id", "fixture",
              "--origin-family", "fixture", "--member", "/SITE/INDEX.LIS;1"]
    local = tmp_path / "bin_local"
    assert main(["--local", str(binary), "--out", str(local), *common]) == 0
    inventory = tmp_path / "bin_tree"
    assert main(["--local", str(binary), "--out", str(inventory), "--walk-local", *common]) == 0
    rows = [json.loads(line) for line in (inventory / "inventory.jsonl").read_bytes().splitlines()]
    assert rows == ISOReader(io.BytesIO(data)).list_dir("/SITE")
    url = URL.removesuffix("iso") + "bin"
    cache = tmp_path / "bin.sqlite"
    from creeperman.media_xa import XAForm1Reader
    calls = []
    with RangeReader(url, len(raw), cache, block_size=8192, interval=0,
                     transport=transport_for(raw, calls)) as fp:
        remote = ISOReader(XAForm1Reader(fp, len(raw)))
        assert remote.read_file("/SITE/INDEX.LIS;1") == expected["/SITE/INDEX.LIS;1"]
        assert fp.report()["bytes"] < len(raw) // 10
    offline = tmp_path / "bin_offline"
    assert main(["--url", url, "--cache", str(cache), "--size", str(len(raw)), "--block-size", "8192",
                 "--out", str(offline), *common]) == 0
    for out in (local, offline):
        manifest = json.loads((out / "members.json").read_text())
        assert manifest["container"]["layout"]["cue_sha256"] == hashlib.sha256(cue.read_bytes()).hexdigest()
        assert (out / manifest["members"][0]["local_path"]).read_bytes() == expected["/SITE/INDEX.LIS;1"]
    assert json.loads((offline / "range-receipt.json").read_text())["cost"]["requests"] == 0


def test_cue_and_xa_layout_mismatch_are_explicit(tmp_path):
    from creeperman.media_xa import XAForm1Reader, cue_layout
    cue = tmp_path / "bad.cue"
    basic = 'FILE "original.bin" BINARY\nTRACK 01 MODE2/2352\nINDEX 01 00:00:00\n'
    for text, name in ((basic, "other.bin"), (basic + "TRACK 02 AUDIO", "original.bin"),
                       (basic.replace("00:00:00", "00:02:00"), "original.bin")):
        cue.write_text(text)
        with pytest.raises(ValueError):
            cue_layout(cue, name)
    data = bytes(range(256)) * 16
    raw = xa_wrap(data)
    fp = XAForm1Reader(io.BytesIO(raw), len(raw))
    fp.seek(2045)
    assert fp.read(9) == data[2045:2054]
    with pytest.raises(ValueError, match="whole number"):
        XAForm1Reader(io.BytesIO(raw), len(raw) - 1)
    for offsets in ((0,), (15,), (20,), (18, 22)):
        broken = bytearray(raw)
        for pos in offsets:
            broken[2352 + pos] ^= 0x20
        fp = XAForm1Reader(io.BytesIO(broken), len(raw))
        fp.seek(2048)
        with pytest.raises(ValueError, match="Form 1 at BIN sector 1"):
            fp.read(8)


def test_local_inventory_matches_selective_reader_and_skips_member_payloads(tmp_path):
    from creeperman.core import canonical
    data, expected = iso_fixture()
    image = tmp_path / "disc.iso"
    image.write_bytes(data)
    gather = ISOReader(io.BytesIO(data))
    wanted = [*gather.list_dir("/"), *gather.list_dir("/SITE")]
    member_ranges = [(record.extent_location() * 2048, record.data_length)
                     for record in gather.records.values() if not record.is_dir()]
    class DirectoryOnly(io.BytesIO):
        def read(self, n=-1):
            start = self.tell()
            end = start + n if n >= 0 else len(data)
            assert all(end <= offset or offset + length <= start for offset, length in member_ranges)
            return super().read(n)

    reader = ISOReader(DirectoryOnly(data))
    assert list(reader.walk()) == wanted
    assert set(reader.records) == {"/"} and not reader.directories

    out = tmp_path / "bundle"
    assert main(["--local", str(image), "--walk-local", "--source-id", "fixture", "--origin-family",
                 "fixture", "--out", str(out)]) == 0
    raw = (out / "inventory.jsonl").read_bytes()
    assert raw == b"".join(canonical(row) for row in wanted)
    manifest = json.loads((out / "members.json").read_bytes())
    assert manifest["members"] == [] and manifest["complete"]
    assert manifest["inventory"] == {"path": "inventory.jsonl", "root": "/", "files": 3, "directories": 1,
                                     "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                                     "scope": "iso9660_directory_records"}

    subtree = tmp_path / "subtree"
    selected = "/SITE/INDEX.LIS;1"
    assert main(["--local", str(image), "--walk-local", "--directory", "/SITE", "--member", selected,
                 "--source-id", "fixture", "--origin-family", "fixture", "--out", str(subtree)]) == 0
    assert (subtree / "inventory.jsonl").read_bytes() == b"".join(canonical(row) for row in gather.list_dir("/SITE"))
    manifest = json.loads((subtree / "members.json").read_bytes())
    assert (subtree / manifest["members"][0]["local_path"]).read_bytes() == expected[selected]


def test_local_inventory_reports_cycle_without_publishing_complete_list(tmp_path):
    data, _ = iso_fixture()
    reader = ISOReader(io.BytesIO(data))
    root = reader.records["/"]
    extent = root.extent_location()
    data = bytearray(data)
    pos = extent * 2048
    while data[pos + 33:pos + 33 + data[pos + 32]] != b"SITE":
        pos += data[pos]
    data[pos + 2:pos + 10] = extent.to_bytes(4, "little") + extent.to_bytes(4, "big")
    image = tmp_path / "cycle.iso"
    image.write_bytes(data)
    out = tmp_path / "output"
    assert main(["--local", str(image), "--walk-local", "--source-id", "fixture", "--origin-family",
                 "fixture", "--out", str(out)]) == 1
    manifest = json.loads((out / "members.json").read_bytes())
    assert not manifest["complete"] and "cyclic ISO" in manifest["error"]
    assert (out / "inventory.jsonl.part").exists() and not (out / "inventory.jsonl").exists()


def test_local_inventory_rejects_image_changed_during_scan(tmp_path, monkeypatch):
    import os

    data, _ = iso_fixture()
    image = tmp_path / "disc.iso"
    image.write_bytes(data)
    walk = ISOReader.walk

    def change_image(reader, root):
        yield from walk(reader, root)
        stat = image.stat()
        os.utime(image, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))

    monkeypatch.setattr(ISOReader, "walk", change_image)
    out = tmp_path / "output"
    assert main(["--local", str(image), "--walk-local", "--source-id", "fixture", "--origin-family",
                 "fixture", "--out", str(out)]) == 1
    manifest = json.loads((out / "members.json").read_bytes())
    assert not manifest["complete"] and "image changed" in manifest["error"]
    assert (out / "inventory.jsonl.part").exists() and not (out / "inventory.jsonl").exists()
