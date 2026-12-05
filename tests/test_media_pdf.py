"""Selected synthetic ISO PDF extents; no archive.org or production originals."""
import io
import json
from pathlib import Path

import pytest

from creeperman import media_pdf
from creeperman.media_reader import ISOReader, RangeReader
from test_media_reader import URL, transport_for
from test_source_pdf import review_pdf


def fixture_iso():
    pycdlib = pytest.importorskip("pycdlib")
    image = pycdlib.PyCdlib()
    image.new(interchange_level=3)
    image.add_directory(iso_path="/CATALOG")
    image.add_directory(iso_path="/CATALOG/PUBFILES")
    contents = {
        "/CATALOG/PUBFILES/A.PDF;1": review_pdf(pages=2),
        "/CATALOG/PUBFILES/B.PDF;1": review_pdf(printed="http://www.review.example/other", uri="http://www.review.example/other"),
        "/CATALOG/PUBFILES/C.PDF;1": review_pdf(printed="http://review.example/", uri="http://review.example/"),
        "/CATALOG/MENU.PDF;1": review_pdf(printed="Categories", uri="PUBFILES/A.PDF"),
        "/UNUSED.BIN;1": b"u" * (8 * 1024 * 1024),
    }
    streams = []
    for path, raw in contents.items():
        stream = io.BytesIO(raw)
        streams.append(stream)
        image.add_fp(stream, len(raw), iso_path=path)
    output = io.BytesIO()
    image.write_fp(output)
    image.close()
    return output.getvalue(), contents


def remote(monkeypatch, raw, calls):
    class SyntheticRanges(RangeReader):
        def __init__(self, *args, **kwargs):
            kwargs.update(transport=transport_for(raw, calls), interval=0)
            super().__init__(*args, **kwargs)
    monkeypatch.setattr(media_pdf, "RangeReader", SyntheticRanges)


def test_seekable_iso_member_view_has_no_body_copy_and_preserves_offset():
    raw, members = fixture_iso()

    class Counted(io.BytesIO):
        def __init__(self, value):
            super().__init__(value)
            self.read_calls = 0
        def read(self, *args):
            self.read_calls += 1
            return super().read(*args)

    source = Counted(raw)
    reader = ISOReader(source)
    reader.list_dir("/CATALOG/PUBFILES")
    calls = source.read_calls
    path = "/CATALOG/PUBFILES/A.PDF;1"
    with reader.open_file(path) as member:
        assert source.read_calls == calls
        assert raw[member.info["byte_offset"]:member.info["byte_offset"] + member.info["bytes"]] == members[path]
        assert member.read(5) == b"%PDF-"
        member.seek(-12, io.SEEK_END)
        assert member.read() == members[path][-12:]
        assert member.read() == b""
    assert not source.closed


def test_local_pdf_directory_merges_links_and_screens_exact_hosts(tmp_path):
    raw, members = fixture_iso()
    image = tmp_path / "fixture.iso"
    image.write_bytes(raw)
    baseline = tmp_path / "annual.txt"
    baseline.write_bytes(b"unrelated.example\nwww.review.example\n")
    out = tmp_path / "result"
    assert media_pdf.main(["--local", str(image), "--source-url", URL, "--source-id", "fixture-v1.2",
        "--baseline", str(baseline), "--baseline-year", "1996", "--out", str(out)]) == 0
    result = json.loads((out / "extraction.json").read_bytes())
    assert result["complete"] and result["new_eed"] is None
    assert result["website_year_qualification"] == "not_performed"
    assert result["counts"] == {"selected_pdf_members": 3, "processed_pdf_members": 3,
        "observation_records": 3, "references_before_merge": 6, "references_after_merge": 3, "unique_hosts": 2}
    assert (out / "unique-hosts.txt").read_bytes() == b"review.example\nwww.review.example\n"
    assert (out / "outside-baseline-hosts.txt").read_bytes() == b"review.example\n"
    assert result["baseline_comparison"]["overlap_hosts"] == 1
    assert result["baseline_comparison"]["declared_year"] == 1996
    rows = [json.loads(line)["record"] for line in (out / "references.jsonl").read_bytes().splitlines()]
    assert all(row["observed_year"] is None and row["pdf_page"]["page_number"] == 1 for row in rows)
    assert all(row["reference_channels"] == ["text", "annotation"] for row in rows)
    for row in rows:
        member = row["media_member"]
        assert raw[member["byte_offset"]:member["byte_offset"] + member["bytes"]] == members[member["member_path"]]
    assert not list(out.rglob("*.pdf"))
    assert not result["container"]["full_container_hash_verified"]
    assert result["container"]["url"] == URL
    assert all(row["pdf_page"]["container_source_url"] == URL for row in rows)


def test_network_selective_recovery_releases_owned_cache_after_durable_results(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    calls = []
    remote(monkeypatch, raw, calls)
    out = tmp_path / "result"
    assert media_pdf.main(["--url", URL, "--size", str(len(raw)), "--source-id", "fixture-v1.2",
        "--allow-network", "--block-size", "2048", "--out", str(out)]) == 0
    result = json.loads((out / "extraction.json").read_bytes())
    receipt = json.loads((out / "range-receipt.json").read_bytes())
    assert receipt["cost"]["bytes"] < len(raw) // 100
    assert receipt["cost"]["requests"] == len(calls) > 0
    assert receipt["etag"] == result["container"]["etag"] == '"version-one"'
    assert receipt["coverage"] == "partial-container" and not receipt["full_container_hash_verified"]
    assert result["cache_disposition"] == "released"
    assert not [p for p in out.glob("range-cache.sqlite*") if p.suffix != ".lock"]
    assert {p.name for p in out.iterdir()} == {
        "references.jsonl", "members.jsonl", "unique-hosts.txt", "range-receipt.json", "extraction.json",
        "range-cache.sqlite.lock"}
    assert result["counts"]["unique_hosts"] == 2


def test_preexisting_cache_preserved_and_offline_recovery_sends_no_requests(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    calls = []
    remote(monkeypatch, raw, calls)
    cache = tmp_path / "existing.sqlite"
    with RangeReader(URL, len(raw), cache, block_size=2048):
        pass
    args = ["--url", URL, "--size", str(len(raw)), "--cache", str(cache), "--source-id", "fixture-v1.2", "--block-size", "2048"]
    online, offline = tmp_path / "online", tmp_path / "offline"
    assert media_pdf.main([*args, "--allow-network", "--out", str(online)]) == 0
    requests = len(calls)
    assert media_pdf.main([*args, "--out", str(offline)]) == 0
    assert len(calls) == requests
    assert cache.exists()
    result = json.loads((offline / "extraction.json").read_bytes())
    assert result["cache_disposition"] == "preexisting_cache_preserved"
    assert result["range_receipt"]["cost"]["requests"] == result["range_receipt"]["cost"]["bytes"] == 0
    assert (online / "references.jsonl").read_bytes() == (offline / "references.jsonl").read_bytes()


def test_explicit_budget_exhaustion_keeps_partial_cache_and_reports_incomplete(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    calls = []
    remote(monkeypatch, raw, calls)
    out = tmp_path / "partial"
    assert media_pdf.main(["--url", URL, "--size", str(len(raw)), "--source-id", "fixture-v1.2",
        "--allow-network", "--max-requests", "1", "--block-size", "2048", "--out", str(out)]) == 1
    result = json.loads((out / "extraction.json").read_bytes())
    assert not result["complete"] and "budget exhausted" in result["error"]
    assert result["cache_disposition"] == "retained_for_resume"
    assert (out / "range-cache.sqlite").exists()
    assert len(calls) == 1


def test_explicit_unlimited_ranges_have_no_old_probe_total_cap(tmp_path):
    raw = b"a" * (40 * 2048)
    calls = []
    with RangeReader(URL, len(raw), tmp_path / "ranges.sqlite", block_size=2048,
                     max_requests=None, max_bytes=None, interval=0,
                     transport=transport_for(raw, calls)) as reader:
        for block in range(40):
            reader.seek(block * 2048)
            assert reader.read(1) == b"a"
        assert reader.report()["cost"]["requests"] == 40


def test_baseline_stops_after_all_candidates_match_and_skips_an_empty_inventory(tmp_path):
    baseline = tmp_path / "large-annual.txt"
    baseline.write_bytes(b"www.review.example\n" + b"unrelated.example\n" * 200000)
    outside, report = media_pdf.subtract_baseline({"www.review.example"}, baseline)
    assert outside == set() and report["overlap_hosts"] == 1
    assert report["bytes_read"] == 1024 * 1024 < report["bytes"]
    assert not report["fully_scanned"] and "sha256" not in report
    outside, report = media_pdf.subtract_baseline(set(), tmp_path / "unused-missing.txt")
    assert outside == set() and report["bytes_read"] == 0


def test_memory_failure_does_not_become_successful_pdf_rejection(tmp_path, monkeypatch):
    raw, _ = fixture_iso()
    image = tmp_path / "fixture.iso"
    image.write_bytes(raw)

    def exhausted(*args, **kwargs):
        raise MemoryError("synthetic resource failure")

    monkeypatch.setattr(media_pdf, "pdf_records", exhausted)
    out = tmp_path / "failed"
    assert media_pdf.main(["--local", str(image), "--source-id", "fixture", "--out", str(out)]) == 1
    result = json.loads((out / "extraction.json").read_bytes())
    assert not result["complete"] and "MemoryError" in result["error"]
