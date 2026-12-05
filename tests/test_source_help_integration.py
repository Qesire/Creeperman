"""Real parser dispatch on synthetic help containers, with no source network."""
import json

import pytest

from creeperman import source_packages
from creeperman.source_execution import parse_bytes, parser_capabilities, stream_capable
from creeperman.source_intake import format_binding
from test_source_help import make_help
from test_source_media import iso_file, task
from test_source_package_members import bound, container


def test_help_member_dispatch_preserves_iso_topic_ranges_and_other_members(tmp_path):
    help_bytes = make_help()
    image = iso_file(tmp_path, [("/MEDIA/BOOK.M14;1", help_bytes),
                                ("/BAD.HLP;1", b"broken help"),
                                ("/INDEX.MDB;1", b"not a supported database")])
    raw = image.read_bytes()
    original = task(raw, schema="source-execution-v1", format="iso9660")
    manifest, result = parse_bytes(original, raw)
    rows = [json.loads(line) for line in result.splitlines()]
    observation, = [row["record"] for row in rows if row["record_type"] == "observation"]
    member = observation["media_member"]
    assert observation["hostname"] == "www.new.com"
    assert observation["observed_year"] is None and observation["year_evidence_for_target"] is False
    assert member["member_path"] == "/MEDIA/BOOK.M14;1"
    assert member["container_input"] == original["input"]
    assert member["format"] == "winhelp"
    assert b"".join(raw[start:start + size] for start, size in member["byte_ranges"]) == help_bytes
    topic = observation["winhelp_topic"]
    assert topic["member_locator"] == "iso:iso_path:/MEDIA/BOOK.M14;1"
    assert all(0 <= start < start + size <= len(help_bytes) for start, size in topic["member_byte_ranges"])
    assert {row["record"]["reason"] for row in rows if row["record_type"] == "rejection"} == {
        "winhelp_member_unreadable", "unsupported_iso_member_format"}
    help_metadata, = manifest["media_metadata"]["help_members"]
    assert help_metadata["member_locator"] == topic["member_locator"]
    assert help_metadata["document_fields"]["title"] == "Fixture Internet Directory 1996-97"
    assert help_metadata["references"] == 1
    assert "help_metadata" not in manifest
    assert manifest["observation_profile"]["core_year_records"] == 0
    outcomes = manifest["media_metadata"]["member_parse_outcomes"]
    assert (outcomes["attempted"], outcomes["completed"], outcomes["failed"], outcomes["partial_with_observations"]) == (2, 1, 1, 0)


@pytest.mark.parametrize("kind", ["tar", "tar.gz", "zip-stored", "zip-deflated"])
def test_help_in_packages_reuses_seekable_members_or_one_disposable_stage(tmp_path, monkeypatch, kind):
    original_stage = source_packages._staged_member
    stages = []

    def stage(*args, **kwargs):
        stages.append(args[2]["member_name"])
        return original_stage(*args, **kwargs)

    monkeypatch.setattr(source_packages, "_staged_member", stage)
    raw = container(kind, [("catalog/book.m14", make_help()), ("broken.hlp", b"not help")])
    manifest, result = parse_bytes(bound(raw, kind), raw)
    observations = [json.loads(line)["record"] for line in result.splitlines()
                    if json.loads(line)["record_type"] == "observation"]
    assert len(observations) == 1 and observations[0]["hostname"] == "www.new.com"
    assert observations[0]["archive_member"]["member_name"] == "catalog/book.m14"
    assert observations[0]["winhelp_topic"]["internal_stream"] == "|TOPIC"
    assert manifest["package_metadata"]["winhelp_members_parsed"] == 1
    assert manifest["package_metadata"]["winhelp_references"] == 1
    assert manifest["package_metadata"]["winhelp_members_failed"] == 1
    assert "help_metadata" not in manifest
    assert stages == ([] if kind in ("tar", "zip-stored") else ["catalog/book.m14", "broken.hlp"])


def test_standalone_help_binding_and_capability_require_a_seekable_original():
    raw = make_help()
    original = task(raw, schema="source-execution-v1", format="winhelp", source_url="https://fixture.example/BOOK.M14")
    assert format_binding({}, original["source_url"])["format"] == "winhelp"
    assert "winhelp" in parser_capabilities()["formats"]
    assert not stream_capable(original)
    manifest, result = parse_bytes(original, raw)
    assert manifest["help_metadata"]["references"] == 1
    assert b'"hostname":"www.new.com"' in result
    with pytest.raises(ValueError, match="WinHelp|MediaView|unpack"):
        parse_bytes(task(b"bad help", schema="source-execution-v1", format="winhelp"), b"bad help")


def test_late_help_member_failure_preserves_prefix_clues_with_explicit_partial_status(tmp_path):
    broken = make_help(cycle=True)
    image = iso_file(tmp_path, [("/BROKEN.M14;1", broken)])
    raw = image.read_bytes()
    manifest, result = parse_bytes(task(raw, schema="source-execution-v1", format="iso9660"), raw)
    assert manifest["stats"]["observations"] == 1
    assert b'"reason":"winhelp_member_unreadable"' in result
    outcomes = manifest["media_metadata"]["member_parse_outcomes"]
    assert (outcomes["attempted"], outcomes["completed"], outcomes["failed"], outcomes["partial_with_observations"]) == (1, 0, 1, 1)
    assert "help_members" not in manifest["media_metadata"]
    package = container("zip-deflated", [("broken.m14", broken)])
    manifest, _ = parse_bytes(bound(package, "zip-deflated"), package)
    assert manifest["stats"]["observations"] == 1
    assert manifest["package_metadata"]["winhelp_members_failed"] == 1
    assert manifest["package_metadata"]["winhelp_members_with_partial_observations"] == 1
    assert "winhelp_members_parsed" not in manifest["package_metadata"]
