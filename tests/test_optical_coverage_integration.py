"""Actual carrier outcomes survive formal manifests and native inspection."""
import base64
import hashlib
import io
import json
from pathlib import Path
import zlib

import pytest

from creeperman.source_execution import parse_bytes
from creeperman.source_hfs import reader_identity
from creeperman.source_native_trial import inspect
from test_source_hfs import iso_prefix, with_apm


def source():
    fixture = json.loads((Path(__file__).parent / "fixtures/classic_hfs.json").read_text())
    return zlib.decompress(base64.b64decode(fixture["zlib_base64"]))


def task(raw):
    return {"schema": "source-execution-v1", "source_id": "synthetic-hfs-coverage",
        "origin_family": "synthetic-fixture", "format": "iso9660",
        "source_url": "https://source.example.org/fixture.iso",
        "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}


def test_mixed_view_missing_reader_stays_visible_after_formal_parse_and_inspect(monkeypatch):
    monkeypatch.delenv("CREEPERMAN_HFS_HELPER", raising=False)
    raw, _ = with_apm(source(), iso_prefix())
    manifest, rows = parse_bytes(task(raw), raw)
    assert manifest["optical_metadata"]["complete"] is False
    assert manifest["qualified_new_eed"] is None
    assert b'"hfs_reader_unavailable"' in rows
    result = inspect(io.BytesIO(raw), task(raw))
    assert result["inspection_complete"] is True
    assert result["optical_views"]["complete"] is False
    assert result["coverage_gaps"]["optical_views_incomplete"] == 1
    assert result["qualified_new_eed"] is None


def test_real_hfs_retains_fork_coverage_and_no_website_year_in_both_paths():
    if not reader_identity()["available"]:
        pytest.skip("requires the pinned classic HFS helper")
    raw = source()
    manifest, encoded = parse_bytes(task(raw), raw)
    views = manifest["hfs_metadata"]["views"]
    assert len(views) == 1 and views[0]["state"] == "complete"
    assert views[0]["coverage_complete"] is False
    assert views[0]["member_parse_outcomes"]["unsupported_resource_forks"] == 1
    assert manifest["optical_metadata"]["complete"] is False
    rows = [json.loads(row) for row in encoded.splitlines()]
    observations = [row["record"] for row in rows if row["record_type"] == "observation"]
    hosts = {row["hostname"] for row in observations}
    assert hosts == {"hfs.example.org", "www.literal.example.org", "html.hfs.example.org"}
    assert all(row["observed_year"] is None for row in observations)
    result = inspect(io.BytesIO(raw), task(raw))
    assert {row["hostname"] for row in result["content_probe"]["leads"]} == hosts
    assert result["hfs_views"][0]["member_parse_outcomes"] == views[0]["member_parse_outcomes"]
    assert result["coverage_gaps"]["hfs_views_incomplete"] == 1
    assert result["coverage_gaps"]["optical_views_incomplete"] == 1
