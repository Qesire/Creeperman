"""Selected synthetic help members; no public source requests in tests."""
import io
import json

import pytest

from creeperman import media_help
from creeperman.media_reader import RangeReader
from test_media_reader import URL, transport_for
from test_source_help import make_help


def fixture_iso(*, broken=False):
    pycdlib = pytest.importorskip("pycdlib")
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3)
    image.add_directory(iso_path="/MEDIA")
    members = {
        "/MEDIA/BOOK.M14;1": make_help(text=b"Type: world wide web\0Access: \0http://www.new.com/\0"
                                          b"Reference http://new.com/\0"),
        "/MEDIA/OTHER.HLP;1": b"bad help" if broken else make_help(text=b"http://not.selected.example/\0"),
        "/UNUSED.BIN;1": b"unused image data" * (128 * 1024),
    }
    streams = []
    for path, raw in members.items():
        stream = io.BytesIO(raw)
        streams.append(stream)
        image.add_fp(stream, len(raw), iso_path=path)
    out = io.BytesIO()
    image.write_fp(out)
    image.close()
    return out.getvalue(), members


def remote(monkeypatch, raw, calls):
    class SyntheticRanges(RangeReader):
        def __init__(self, *args, **kwargs):
            kwargs.update(transport=transport_for(raw, calls), interval=0)
            super().__init__(*args, **kwargs)
    monkeypatch.setattr(media_help, "RangeReader", SyntheticRanges)


def test_only_explicit_members_are_read_and_local_baseline_keeps_www_distinct(tmp_path):
    raw, contents = fixture_iso()
    image = tmp_path / "fixture.iso"
    image.write_bytes(raw)
    baseline = tmp_path / "annual.txt"
    baseline.write_bytes(b"www.new.com\n")
    out = tmp_path / "result"
    assert media_help.main(["--local", str(image), "--source-url", URL,
        "--member", "/MEDIA/BOOK.M14;1", "--member", "/MEDIA/BOOK.M14;1", "--source-id", "fixture",
        "--baseline", str(baseline), "--baseline-year", "1996", "--out", str(out)]) == 0
    result = json.loads((out / "extraction.json").read_bytes())
    assert result["complete"] and result["counts"]["selected_help_members"] == 1
    assert result["counts"]["observation_records"] == 2
    assert (out / "unique-hosts.txt").read_bytes() == b"new.com\nwww.new.com\n"
    assert (out / "outside-baseline-hosts.txt").read_bytes() == b"new.com\n"
    assert result["baseline_comparison"]["declared_year"] == 1996
    assert result["website_year_qualification"] == "not_performed" and result["new_eed"] is None
    rows = [json.loads(line)["record"] for line in (out / "references.jsonl").read_bytes().splitlines()]
    assert all(row["observed_year"] is None for row in rows)
    for row in rows:
        member = row["media_member"]
        assert raw[member["byte_offset"]:member["byte_offset"] + member["bytes"]] == contents[member["member_path"]]
        assert row["winhelp_topic"]["member_locator"] == member["locator"]
    assert not list(out.rglob("*.M14")) and not list(out.rglob("*.iso"))
    assert image.read_bytes() == raw  # The existing image remains caller-owned.


def test_range_recovery_reads_selected_streams_and_releases_owned_raw_cache(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    calls = []
    remote(monkeypatch, raw, calls)
    out = tmp_path / "result"
    assert media_help.main(["--url", URL, "--size", str(len(raw)), "--source-id", "fixture",
        "--member", "/MEDIA/BOOK.M14;1", "--allow-network", "--block-size", "2048", "--out", str(out)]) == 0
    result = json.loads((out / "extraction.json").read_bytes())
    receipt = json.loads((out / "range-receipt.json").read_bytes())
    assert receipt["cost"]["bytes"] < len(raw) // 50
    assert receipt["cost"]["requests"] == len(calls) > 0
    assert receipt["coverage"] == "partial-container" and not receipt["full_container_hash_verified"]
    assert result["container"]["etag"] == receipt["etag"] == '"version-one"'
    assert result["cache_disposition"] == "released"
    assert not (out / "range-cache.sqlite").exists()
    assert {path.name for path in out.iterdir()} == {
        "references.jsonl", "members.jsonl", "unique-hosts.txt", "range-receipt.json", "extraction.json",
        "range-cache.sqlite.lock"}


def test_preexisting_cache_can_be_reused_offline_without_another_request(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    calls = []
    remote(monkeypatch, raw, calls)
    cache = tmp_path / "existing.sqlite"
    with RangeReader(URL, len(raw), cache, block_size=2048):
        pass
    args = ["--url", URL, "--size", str(len(raw)), "--cache", str(cache), "--source-id", "fixture",
            "--member", "/MEDIA/BOOK.M14;1", "--block-size", "2048"]
    online, offline = tmp_path / "online", tmp_path / "offline"
    assert media_help.main([*args, "--allow-network", "--out", str(online)]) == 0
    before = len(calls)
    assert media_help.main([*args, "--out", str(offline)]) == 0
    assert len(calls) == before and cache.exists()
    result = json.loads((offline / "extraction.json").read_bytes())
    assert result["range_receipt"]["cost"]["requests"] == result["range_receipt"]["cost"]["bytes"] == 0
    assert result["cache_disposition"] == "preexisting_cache_preserved"
    assert (online / "references.jsonl").read_bytes() == (offline / "references.jsonl").read_bytes()


def test_bad_member_does_not_hide_good_member_or_report_complete(tmp_path):
    raw, _ = fixture_iso(broken=True)
    image = tmp_path / "fixture.iso"
    image.write_bytes(raw)
    out = tmp_path / "partial"
    assert media_help.main(["--local", str(image), "--source-id", "fixture",
        "--member", "/MEDIA/OTHER.HLP;1", "--member", "/MEDIA/BOOK.M14;1", "--out", str(out)]) == 1
    result = json.loads((out / "extraction.json").read_bytes())
    assert not result["complete"] and result["counts"]["help_parse_failures"] == 1
    assert result["counts"]["observation_records"] == 2
    members = [json.loads(line) for line in (out / "members.jsonl").read_bytes().splitlines()]
    assert {row["complete"] for row in members} == {False, True}
    assert result["new_eed"] is None


def test_cli_requires_explicit_members(tmp_path):
    out = tmp_path / "not-created"
    with pytest.raises(SystemExit):
        media_help.main(["--local", str(tmp_path / "not-read.iso"), "--source-id", "fixture", "--out", str(out)])
    assert not out.exists()
