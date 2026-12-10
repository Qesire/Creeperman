"""A synthetic CSV directory needs the same explicit edition contract as text."""
from copy import deepcopy
import json

import pytest

from creeperman import source_review
from test_source_review import fixture_config, parsed, review, rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


@pytest.mark.parametrize("spelling", ["https://www.new.com/catalog", "www.new.com/catalog",
                                    "<www.new.\ncom/catalog>"])
def test_only_exact_approved_csv_entry_obtains_directory_year(tmp_path, spelling):
    body = f'url,publication_date\n"{spelling}",1996-01-01\nhttps://outside.com/,1996-01-01\n'.encode()
    parts = parsed(tmp_path / "source", body, "text",
                   source_url="https://custodian.example.org/originals/edition.csv")
    task, _, path, _, _ = parts
    records = [json.loads(line)["record"] for line in path.read_bytes().splitlines()
               if json.loads(line)["record_type"] == "observation"]
    selected, = [row for row in records if row["hostname"] == "www.new.com"]
    config = fixture_config(tmp_path / "authority")
    pending, rows = review(parts, config)
    assert pending["stats"]["source_reviewable_keys"] == 0
    assert all(row["record_type"] == "evidence_gap" for row in rows)
    approved = rule("reviewed_directory", source_url=task["source_url"], source_format="text",
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic custodian edition statement", year_semantics="listed website in this edition",
        date_semantics="reviewed_directory_edition", source_authority="synthetic directory custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(selected)])
    config["source_review"]["rules"] = [approved]
    checked, rows = review(parts, config)
    decisions = [row for row in rows if row["record_type"] == "host_year"]
    assert [(row["hostname"], row["year"]) for row in decisions] == [("www.new.com", 1996)]
    assert checked["stats"]["source_reviewable_keys"] == 1
    assert [(row["hostname"], row["year"]) for row in rows if row["record_type"] == "evidence_gap"] == [
        ("outside.com", None)]
    assert selected["observed_year"] is None and selected["year_evidence_for_target"] is False

    for change in ({"csv_record": {**selected["csv_record"], "column_index": 7}},
                   {"reference_role": "unreviewed_text"},
                   {"extraction": {**selected["extraction"], "status": "ambiguous"}}):
        assert source_review._qualification(task, {**selected, **change}, approved) is None
    different = deepcopy(approved)
    different["edition_sha256"] = "0" * 64
    assert source_review._qualification(task, selected, different) is None


def test_shared_winhelp_www_can_use_an_exact_approved_entry_without_inventing_scheme(tmp_path):
    from test_source_help import make_help

    parts = parsed(tmp_path, make_help(text=b"Internet Directory 1996 edition\0www.new.com/catalog\0"), "winhelp")
    task = parts[0]
    selected, = [json.loads(line)["record"] for line in parts[2].read_bytes().splitlines()
                  if json.loads(line)["record_type"] == "observation"]
    assert selected["kind"] == "winhelp_reference" and selected["original_url"] is None
    assert selected["extraction"]["channel"] == "winhelp_text"
    approved = rule("reviewed_directory", source_url=task["source_url"], source_format="winhelp",
        input_sha256=task["input"]["sha256"], edition_sha256=task["input"]["sha256"], edition_year=1996,
        date_locator="synthetic reviewed edition statement", year_semantics="listed website in this edition",
        date_semantics="reviewed_directory_edition", source_authority="synthetic directory custodian",
        entry_relation="listed_website_entry", entry_selectors=[source_review.directory_entry_selector(selected)])
    assert source_review._qualification(task, selected, approved) == (
        1996, "historical_directory", selected["locator"], "reviewed_directory_edition")
    bad = {**selected, "extraction": {**selected["extraction"], "status": "ambiguous"}}
    assert source_review._qualification(task, bad, approved) is None
