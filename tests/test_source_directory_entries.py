"""Reviewed edition entries retain exact spelling and exclude adjacent links."""
from copy import deepcopy
import json

import pytest

from creeperman import source_review
from creeperman.core import canonical, sha
from test_source_media import iso_file
from test_source_pdf import review_pdf
from test_source_review import fixture_config, parsed, review, rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def observations(parts):
    return [row["record"] for line in parts[2].read_bytes().splitlines()
            if (row := json.loads(line))["record_type"] == "observation"]


def directory_rule(parts, rows, *, pdf=False, selectors=True):
    profile = "dated_pdf_directory" if pdf else "dated_media_directory"
    result = rule(profile, input_sha256=parts[0]["input"]["sha256"],
        edition_sha256=parts[0]["input"]["sha256"], edition_year=1996,
        date_semantics="reviewed_pdf_directory_edition" if pdf else "reviewed_media_directory_edition",
        date_locator="synthetic verified edition imprint", year_semantics="synthetic reviewed website directory entries")
    if pdf:
        result["page_numbers"] = sorted({row["pdf_page"]["page_number"] for row in rows})
    else:
        result.update(iso_namespace=rows[0]["media_member"]["iso_namespace"],
            member_paths=sorted({row["media_member"]["member_path"] for row in rows}),
            entry_format="pdf_review_first_page" if "pdf_page" in rows[0] else "html_navigation")
    if selectors:
        result["entry_selectors"] = [source_review.directory_entry_selector(row) for row in rows]
    return result


def test_mixed_html_member_selects_exact_directory_entry_once_per_boundary(tmp_path, monkeypatch):
    image = iso_file(tmp_path, [("/INDEX.HTM;1", b'<a href="http://www.new.com/site">Directory entry</a>\n'
        b'<a href="http://publisher.com/">Publisher</a>\n'
        b'<a href="http://www.new.com/site">Unreviewed second mention</a>\n'
        b'<img src="http://asset.com/banner.png">')])
    parts = parsed(tmp_path / "parsed", image.read_bytes(), "iso9660")
    rows = observations(parts)
    accepted = directory_rule(parts, [rows[0]])
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    compilations = []
    compile_scope = source_review._directory_entry_scope

    def counted(policy):
        compilations.append(policy["id"])
        return compile_scope(policy)

    monkeypatch.setattr(source_review, "_directory_entry_scope", counted)
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["undated_records"] == 3
    assert [(row["hostname"], row["year"], row["records"]) for row in sidecar
            if row["record_type"] == "host_year"] == [("www.new.com", 1996, 1)]
    gaps = [row for row in sidecar if row["record_type"] == "evidence_gap"]
    assert {row["hostname"] for row in gaps} == {"publisher.com", "www.new.com", "asset.com"}
    assert all(row["year"] is None and not row.get("decision") for row in gaps)
    assert {row["hostname"] for row in gaps
            if row["qualification"].get("resolution") == "covered_by_independent_witness"} == {"www.new.com"}
    assert len(compilations) == 2  # One source review and one receiving validation.
    assert all(row["observed_year"] is None for row in rows)

    # All four selector dimensions bind the retained occurrence, not just host.
    for field, replacement in (("locator", "iso:iso_path:/OTHER.HTM;1"),
                               ("position", [50, 0]), ("hostname", "new.com"),
                               ("reference", "http://www.new.com/other")):
        changed = deepcopy(accepted)
        changed["entry_selectors"][0][field] = replacement
        assert source_review._qualification(parts[0], rows[0], changed) is None
    for selectors in ([], None, [{"hostname": "www.new.com"}]):
        assert source_review._qualification(parts[0], rows[0], {**accepted, "entry_selectors": selectors}) is None


def test_standalone_pdf_edition_qualifies_only_selected_page_entries_and_exact_hosts(tmp_path):
    raw = review_pdf(printed="www.new.com and http://same.org/", uri="https://publisher.com/", pages=2)
    parts = parsed(tmp_path / "parsed", raw, "pdf")
    original_parser = parts[2].read_bytes()
    rows = observations(parts)
    selected = [row for row in rows if row["pdf_page"]["page_number"] == 1
                and row["hostname"] != "publisher.com"]
    assert len(selected) == 2
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [directory_rule(parts, selected, pdf=True)]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 2
    assert manifest["stats"]["baseline_keys"] == manifest["stats"]["local_new_keys"] == 1
    assert manifest["stats"]["undated_records"] == 4
    by_host = {row["hostname"]: row for row in sidecar if row["record_type"] == "host_year"}
    assert set(by_host) == {"same.org", "www.new.com"}
    gaps = [row for row in sidecar if row["record_type"] == "evidence_gap"]
    assert len(gaps) == 4 and all(row["year"] is None and not row.get("decision") for row in gaps)
    assert by_host["same.org"]["disposition"] == "baseline"
    decision = by_host["www.new.com"]["decision"]
    assert decision["original_url"] is None
    assert decision["year"] == 1996 and decision["evidence_type"] == "historical_directory"
    assert decision["evidence"]["raw_reference"] == "www.new.com"
    assert decision["evidence"]["observed_year"] is None
    assert decision["evidence"]["year_evidence_for_target"] is False
    assert decision["evidence"]["pdf_page"]["page_number"] == 1
    assert parts[2].read_bytes() == original_parser


def test_standalone_pdf_contract_requires_original_edition_pages_and_entries(tmp_path):
    parts = parsed(tmp_path / "parsed", review_pdf(printed="www.new.com", uri="OTHER.PDF"), "pdf")
    entry, = observations(parts)
    accepted = directory_rule(parts, [entry], pdf=True)
    assert source_review._qualification(parts[0], entry, accepted)
    for changes in ({"input_sha256": "0" * 64}, {"edition_sha256": "0" * 64},
                    {"edition_year": 2026}, {"edition_year": True}, {"date_locator": ""},
                    {"year_semantics": ""}, {"date_semantics": "document_creation_time"},
                    {"page_numbers": [2]}, {"page_numbers": []}, {"page_numbers": [True]},
                    {"entry_selectors": []}):
        assert source_review._qualification(parts[0], entry, {**accepted, **changes}) is None
    without_entries = {key: value for key, value in accepted.items() if key != "entry_selectors"}
    assert source_review._qualification(parts[0], entry, without_entries) is None
    assert source_review._qualification({**parts[0], "format": "html"}, entry, accepted) is None
    for changes in ({"page_number": 2}, {"container_input": {"sha256": "0" * 64, "bytes": 1}},
                    {"container_source_url": "https://different.example/directory.pdf"},
                    {"member_locator": "iso:iso_path:/OTHER.PDF;1"}):
        changed = {**entry, "pdf_page": {**entry["pdf_page"], **changes}}
        assert source_review._qualification(parts[0], changed, accepted) is None


def test_iso_pdf_printed_www_requires_no_uri_and_never_repairs_ocr(tmp_path):
    image = iso_file(tmp_path, [("/CATALOG/PUBFILES/A.PDF;1",
        review_pdf(printed="www.new.com and www.yahoo.eom", uri="../MENU.PDF"))])
    parts = parsed(tmp_path / "parsed", image.read_bytes(), "iso9660")
    rows = observations(parts)
    accepted = directory_rule(parts, rows)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["excluded_records"] == 1
    assert sidecar[0]["hostname"] == "www.new.com"
    assert sidecar[0]["decision"]["original_url"] is None
    assert sidecar[1]["hostname"] == "www.yahoo.eom" and sidecar[1]["record_type"] == "exclusion"
    assert sidecar[1]["reason"] == "unrecognized_terminal_tld"

    # Even an explicit selector cannot silently turn .eom into .com.
    typo = next(row for row in rows if row["hostname"] == "www.yahoo.eom")
    corrected = {**typo, "hostname": "www.yahoo.com"}
    mistaken = directory_rule(parts, [corrected])
    assert source_review._qualification(parts[0], corrected, mistaken) is None
    no_text = {**rows[0], "reference_channels": ["annotation"]}
    assert source_review._qualification(parts[0], no_text, accepted) is None


def test_receiving_validator_reapplies_exact_entry_selection(tmp_path):
    parts = parsed(tmp_path / "parsed", review_pdf(printed="www.new.com", uri="MENU.PDF"), "pdf")
    rows = observations(parts)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [directory_rule(parts, rows, pdf=True)]
    manifest, sidecar = review(parts, config)
    sidecar[0]["decision"]["evidence"]["position"][-1] += 1
    path = parts[2].parent / "review.jsonl"
    path.write_bytes(b"".join(canonical(row) for row in sidecar))
    altered = {**manifest, "result": {"sha256": sha(path), "bytes": path.stat().st_size}}
    with pytest.raises(ValueError, match="evidence does not satisfy its declared rule"):
        source_review.validate_review_manifest(parts[0], parts[1], altered, path)


def test_selector_export_preserves_spelling_and_rejects_incomplete_entries():
    record = {"locator": "pdf:page:3:text:7:item:1", "position": ["pdf", 3, "text", 7, 1],
              "hostname": "www.new.com", "original_url": None, "raw_reference": "WWW.New.COM/path,"}
    selector = source_review.directory_entry_selector(record)
    assert selector["reference"] == "WWW.New.COM/path,"
    selector["position"][1] = 4
    assert record["position"][1] == 3
    url_only = {"locator": "member", "position": [2, 0], "hostname": "new.com", "original_url": "http://new.com/"}
    assert source_review.directory_entry_selector(url_only)["reference"] == "http://new.com/"
    with pytest.raises(ValueError, match="exact locator"):
        source_review.directory_entry_selector({**record, "position": None})
