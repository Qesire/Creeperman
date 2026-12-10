"""Synthetic ISO calendar bytes and explicitly reviewed directory editions."""
from copy import deepcopy
import hashlib
import json

import pytest

from creeperman import source_review
from creeperman.core import canonical
from creeperman.source_media_dates import recording_date, volume_date
from creeperman.source_review_status import inspect_parser_result, report
from test_source_media import iso_file
from test_source_review import fixture_config, parsed, review, rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def set_member_date(path, member, value):
    import pycdlib
    image = pycdlib.PyCdlib()
    image.open(str(path))
    try:
        entry = image.get_record(iso_path=member)
        block = image.pvd.logical_block_size()
        parent = entry.parent
        start = parent.extent_location() * block
        end = start + parent.data_length
        identity = entry.file_identifier()
    finally:
        image.close()
    raw = bytearray(path.read_bytes())
    position = start
    while position < end:
        length = raw[position]
        if not length:
            position += block - (position - start) % block
            continue
        if raw[position + 33:position + 33 + raw[position + 32]] == identity:
            raw[position + 18:position + 25] = value
            path.write_bytes(raw)
            return position + 18
        position += length
    raise AssertionError("fixture member was absent from its real directory extent")


def parts_from_iso(tmp_path, *, member_date=bytes([96, 12, 31, 23, 45, 0, 252]), other=True):
    files = [("/INDEX.HTM;1", b'<a href="http://www.new.com/">Listed website</a>'
              b'<img src="http://image.example.org/logo.gif">')]
    if other:
        files.append(("/OTHER.HTM;1", b'<a href="http://unreviewed.com/">Outside the reviewed directory</a>'))
    path = iso_file(tmp_path, files)
    offset = set_member_date(path, "/INDEX.HTM;1", member_date)
    raw = bytearray(path.read_bytes())
    # PVD creation says 2010; the member says 1996; the carrier filename says
    # 1997. Preserve these independent facts without picking a target year.
    raw[16 * 2048 + 813:16 * 2048 + 830] = b"2010010203040500\x00"
    path.write_bytes(raw)
    return parsed(tmp_path / "parsed", bytes(raw), "iso9660"), offset


def directory_rule(parts, **extra):
    sha = parts[0]["input"]["sha256"]
    return rule("dated_media_directory", input_sha256=sha, edition_sha256=sha,
        edition_year=1996, iso_namespace="iso_path", member_paths=["/INDEX.HTM;1"],
        date_semantics="reviewed_media_directory_edition",
        date_locator="synthetic reviewed publisher catalogue identifying this exact edition",
        year_semantics="synthetic contract: this exact member is the authoritative 1996 website directory", **extra)


def test_iso_decodes_member_and_volume_calendar_fields_without_inheriting_years(tmp_path):
    parts, offset = parts_from_iso(tmp_path)
    task, manifest, output, original, _ = parts
    metadata = manifest["media_metadata"]
    creation = metadata["primary_volume_descriptor"]["dates"]["creation"]
    assert creation["recorded_year"] == 2010
    start, length = creation["byte_range"]
    assert original.read_bytes()[start:start + length].hex() == creation["raw_hex"]
    rows = [json.loads(line) for line in output.read_bytes().splitlines()]
    rows = [r for r in rows if r["record"]["media_member"]["member_path"] == "/INDEX.HTM;1"]
    member = rows[0]["record"]["media_member"]
    assert bytes.fromhex(member["iso_recording_date_raw"]) == original.read_bytes()[offset:offset + 7]
    assert member["iso_recording_date"]["recorded_time"] == "1996-12-31T23:45:00-01:00"
    assert member["iso_recording_date"]["utc_time"] == "1997-01-01T00:45:00+00:00"
    assert member["iso_recording_date"]["recorded_year"] == 1996
    assert all(r["record"]["observed_year"] is None for r in rows)
    assert all(r["record"]["year_evidence_for_target"] is False for r in rows)
    assert manifest["observation_profile"]["core_year_records"] == 0
    assert metadata["member_recording_dates"]["members"] == 2
    assert metadata["member_recording_dates"]["by_recorded_year"]["1996"] == 1
    assert "primary_volume_descriptor" not in output.read_text()


@pytest.mark.parametrize("raw,status", [
    (bytes(7), "unspecified"), (bytes([0, 1, 1, 0, 0, 0, 0]), "valid"),
    (bytes([96, 13, 1, 0, 0, 0, 0]), "invalid"),
    (bytes([96, 2, 30, 0, 0, 0, 0]), "invalid"),
    (bytes([96, 1, 1, 0, 0, 0, 127]), "invalid"), (b"short", "invalid"),
])
def test_recording_calendar_unknown_and_invalid_are_distinct(raw, status):
    result = recording_date(raw)
    assert result["status"] == status and result["raw_hex"] == raw.hex()
    if status != "valid":
        assert "recorded_year" not in result


@pytest.mark.parametrize("raw,status", [
    (b"0" * 16 + b"\x00", "unspecified"), (b"1996022900000000\x00", "valid"),
    (b"1997022900000000\x00", "invalid"), (b"19960101000000xx\x00", "invalid"),
    (b"1996010100000000\x80", "invalid"), (bytes(17), "invalid"),
])
def test_volume_calendar_validation_retains_original_bytes(raw, status):
    result = volume_date(raw, "creation")
    assert result["status"] == status and result["raw_hex"] == raw.hex()


def test_invalid_member_metadata_does_not_discard_actual_links(tmp_path):
    parts, _ = parts_from_iso(tmp_path, member_date=bytes([96, 13, 1, 0, 0, 0, 0]), other=False)
    assert parts[1]["stats"]["observations"] == 2
    assert parts[1]["media_metadata"]["member_recording_dates"]["by_status"] == {"invalid": 1}
    assert parts[1]["observation_profile"]["without_observed_year"] == 2


def test_exact_reviewed_iso_directory_contract_can_qualify_old_reference_rows(tmp_path):
    parts, _ = parts_from_iso(tmp_path)
    config = fixture_config(tmp_path)
    before, rows = review(parts, config)
    assert before["stats"]["source_reviewable_keys"] == 0
    assert len(rows) == before["stats"]["evidence_gap_records"] == before["stats"]["undated_records"] == 3
    assert all(row["record_type"] == "evidence_gap" and row["year"] is None
               and row["review_status"] == "pending" and not row.get("decision") for row in rows)
    # Model a retained pre-upgrade parser stream: dates were raw hex only.
    envelopes = [json.loads(line) for line in parts[2].read_bytes().splitlines()]
    for row in envelopes:
        row["record"]["media_member"].pop("iso_recording_date", None)
    raw = b"".join(canonical(row) for row in envelopes)
    parts[2].write_bytes(raw)
    parts[1]["result"] = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    parts[1].pop("media_metadata", None)
    parts[4]["parsed"] = None  # Reverify this changed synthetic parser stream.
    config["source_review"]["rules"] = [directory_rule(parts)]
    result, rows = review(parts, config)
    assert result["stats"]["source_reviewable_keys"] == 1
    assert result["stats"]["undated_records"] == 2
    assert rows[0]["hostname"] == "www.new.com" and rows[0]["year"] == 1996
    evidence = rows[0]["decision"]["evidence"]
    assert evidence["observed_year"] is None and evidence["year_evidence_for_target"] is False
    assert evidence["media_member"]["member_path"] == "/INDEX.HTM;1"
    assert evidence["reference_role"] == "navigation" and evidence["position"] == [1, 0]
    assert rows[0]["decision"]["evidence_type"] == "historical_directory"


@pytest.mark.parametrize("change", [
    {"input_sha256": "0" * 64}, {"edition_sha256": "0" * 64}, {"edition_year": True},
    {"edition_year": 2010}, {"edition_year": "1996"}, {"date_locator": ""}, {"year_semantics": ""},
    {"member_paths": []}, {"member_paths": ["/OTHER.HTM;1"]}, {"member_paths": ["/*"]},
    {"member_paths": ["/"]}, {"member_paths": ["/../INDEX.HTM;1"]},
    {"iso_namespace": "joliet_path"}, {"date_semantics": "iso9660_extent_recording_time"},
])
def test_directory_contract_requires_exact_binding_paths_and_reviewed_edition(tmp_path, change):
    parts, _ = parts_from_iso(tmp_path, other=False)
    record = json.loads(parts[2].read_bytes().splitlines()[0])["record"]
    accepted = directory_rule(parts)
    assert source_review._qualification(parts[0], record, accepted)
    accepted.update(change)
    assert source_review._qualification(parts[0], record, accepted) is None


def test_directory_policy_does_not_accept_embedded_references_or_changed_member_identity(tmp_path):
    parts, _ = parts_from_iso(tmp_path, other=False)
    records = [json.loads(line)["record"] for line in parts[2].read_bytes().splitlines()
               if json.loads(line)["record_type"] == "observation"]
    accepted = directory_rule(parts)
    assert source_review._qualification(parts[0], records[0], accepted)
    assert source_review._qualification(parts[0], records[1], accepted) is None
    changes = [lambda r: r.update(hostname="invented.com"),
               lambda r: r.update(locator="another-member"),
               lambda r: r["media_member"].update(container_source_url="https://other.example/"),
               lambda r: r["media_member"].update(container_input={"sha256": "0" * 64, "bytes": 7}),
               lambda r: r["media_member"].update(byte_ranges=[[parts[0]["input"]["bytes"], 7]]),
               lambda r: r["media_member"].update(member_bytes=1)]
    for change in changes:
        modified = deepcopy(records[0])
        change(modified)
        assert source_review._qualification(parts[0], modified, accepted) is None
    assert source_review._qualification(parts[0], records[0], rule("native_page")) is None
    assert source_review._qualification(parts[0], records[0], rule("dated_directory")) is None


def test_old_iso_parser_inspection_decodes_raw_dates_without_rewriting_years(tmp_path):
    records = []
    for value in ("600c1f172d00fc", "00000000000000", "zz", None):
        records.append({"record_type": "observation", "record": {"kind": "html_reference", "observed_year": None,
            "year_evidence_for_target": False, "media_member": {"iso_recording_date_raw": value}}})
    path = tmp_path / "old-parser.jsonl"
    raw = b"".join(canonical(row) for row in records)
    path.write_bytes(raw)
    reference = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    result = inspect_parser_result(path, reference)
    assert result["status"] == "verified"
    assert result["iso_member_date_observations"]["by_status"] == {"valid": 1, "unspecified": 1, "invalid": 1, "not_recorded": 1}
    assert result["iso_member_date_observations"]["by_recorded_year"] == {"1996": 1}
    assert result["observation_profile"]["without_observed_year"] == 4
    assert result["observation_profile"]["core_year_records"] == 0
    assert path.read_bytes() == raw
    item = {"job": "synthetic-old-iso", "task": {"source_id": "synthetic-iso", "format": "iso9660",
                "origin_family": "synthetic", "source_url": "https://source.example/retained.iso", "input": reference},
            "parser": {"result": reference, "stats": {"observations": 4}}, "review": {},
            "parser_cache": {**reference, "path": str(path)}, "parser_local": True}
    summary = report([item], inspect_parser=True)
    assert summary["verified_iso_member_date_observations"]["by_recorded_year"] == {"1996": 1}
    assert summary["verified_iso_member_date_observations"]["by_status"] == result["iso_member_date_observations"]["by_status"]
    assert summary["parser_profile_statuses"] == {"unknown": 1}
    changed = inspect_parser_result(path, {**reference, "sha256": "0" * 64})
    assert changed["status"] == "unavailable_or_invalid" and "iso_member_date_observations" not in changed
