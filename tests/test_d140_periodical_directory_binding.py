import hashlib
from copy import deepcopy

import pytest

from creeperman import source_review as review
from creeperman.d140 import periodical_lists as pl
from test_d140_periodical_lists import EDITION, FILE, URL, fixture


def model():
    md, body, r = fixture()
    entry, = pl.inspect(EDITION, md, body, FILE, records=[r])["entries"]
    ref = dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    task = dict(format="text", input=ref, source_id="mock", origin_family="ia_periodical", source_url=URL,
                d140=dict(task=dict(format="periodical", edition=EDITION.copy()),
                          manifest=dict(binding=dict(input=ref.copy(), url=URL, proof="f"*64))))
    rule = dict(pl.spec(task, entry), date_semantics="reviewed_directory_edition",
                source_format="text", edition_sha256=ref["sha256"], entry_selectors=[entry["selector"]])
    return task, r, rule


def test_exact_periodical_directory_position_only():
    task, row, rule = model()
    assert review.directory_entry_selector(row) == rule["entry_selectors"][0]
    assert review._qualification(task, row, review._prepared_rule(task, rule))[:2] == (1998, "historical_directory")
    assert review._qualification(task, row, dict(rule, entry_selectors=[])) is None
    assert review._qualification(task, row, dict(rule, profile="discovery_reference")) is None
    assert not row["year_evidence_for_target"] and row["observed_year"] is None


@pytest.mark.parametrize("change", ["sha", "year", "missing", "url", "position", "repair", "edition", "edition_year"])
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
    assert review._qualification(task, row, review._prepared_rule(task, rule)) is None
