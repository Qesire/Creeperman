import hashlib
from copy import deepcopy

import pytest

from creeperman import source_review as review
from creeperman.d140 import periodical_lists as pl
from test_d140_periodical_lists import EDITION, FIELD, FILE, URL, fixture


def model(*, cross_year=False, target_year=None):
    md, body, r = fixture(text="Power Play 1998/1999\n" + FIELD,
                          heading="Power Play Magazine 1998/1999") if cross_year else fixture()
    entry, = pl.inspect(EDITION, md, body, FILE, records=[r])["entries"]
    ref = dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    task = dict(format="text", input=ref, source_id="mock", origin_family="ia_periodical", source_url=URL,
                d140=dict(task=dict(format="periodical", edition=EDITION.copy()),
                          manifest=dict(binding=dict(input=ref.copy(), url=URL, proof="f"*64))))
    rule = dict(pl.spec(task, entry), date_semantics="reviewed_directory_edition",
                source_format="text", edition_sha256=ref["sha256"], entry_selectors=[entry["selector"]])
    if target_year is not None:
        rule["edition_year"] = target_year
    return task, r, rule


def test_exact_periodical_directory_position_only():
    task, row, rule = model()
    assert review.directory_entry_selector(row) == rule["entry_selectors"][0]
    assert review._qualification(task, row, review._prepared_rule(task, rule))[:2] == (1998, "historical_directory")
    assert review._qualification(task, row, dict(rule, entry_selectors=[])) is None
    assert review._qualification(task, row, dict(rule, profile="discovery_reference")) is None
    assert not row["year_evidence_for_target"] and row["observed_year"] is None


def test_reviewed_website_cannot_relabel_an_ordinary_text_reference():
    task, row, rule = model()
    plain = {k: v for k, v in row.items() if k not in ("ocr", "publication_year", "publication_date")}
    plain.update(kind="text_url", position=["byte", row["ocr"]["byte_offset"]])
    assert review._reviewed_directory_qualification(task, plain, review._prepared_rule(task, rule),
                                                   row["locator"]) is None
    listed = review._prepared_rule(task, dict(rule, entry_relation="listed_website_entry"))
    assert review._reviewed_directory_qualification(task, plain, listed, row["locator"]) is not None


@pytest.mark.parametrize("year", [1998, 1999])
def test_cross_year_rule_keeps_the_original_publication_year(year):
    task, row, rule = model(cross_year=True, target_year=year)
    assert review._qualification(task, row, review._prepared_rule(task, rule))[:2] == (
        year, "historical_directory")


@pytest.mark.parametrize("years", [0, [], [1998, 2000], [1999], ["1998", 1999]])
def test_invalid_issue_year_bindings_fail_closed(years):
    task, row, rule = model()
    rule.update(issue_years=years, publication_year=1998)
    assert review._qualification(task, row, review._prepared_rule(task, rule)) is None


@pytest.mark.parametrize("change", ["sha", "year", "missing", "url", "position", "repair", "edition", "edition_year",
                                    "relation", "rule_relation", "context", "context_locator"])
def test_publication_identity_and_field_must_match(change):
    task, row, rule = deepcopy(model())
    if change == "sha":
        row["ocr"]["sha256"] = "e" * 64
    if change == "year":
        rule["edition_year"] = 1997
    if change == "missing":
        del task["d140"]
    if change == "url":
        task["d140"]["manifest"]["binding"]["url"] = "https://example.org/"
    if change == "position":
        row["ocr"]["byte_offset"] += 1
    if change == "repair":
        row["ocr"]["repair"] = "dot-space-v1"
    if change == "edition":
        task["d140"]["task"]["edition"]["id"] = "another"
    if change == "edition_year":
        task["d140"]["task"]["edition"]["year"] = 1999
    if change == "relation":
        row["ocr"]["entry_relation"] = "listed_website_entry"
    if change == "rule_relation":
        rule["entry_relation"] = "listed_website_entry"
    if change == "context":
        row["ocr"]["entry_context"] = "ordinary reference without the address"
    if change == "context_locator":
        row["ocr"]["entry_context_locator"] = FILE + ":byte:0-1"
    assert review._qualification(task, row, review._prepared_rule(task, rule)) is None
