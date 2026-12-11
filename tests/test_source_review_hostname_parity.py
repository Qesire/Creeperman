"""Literal source hostnames survive shape warnings without invented evidence."""
from copy import deepcopy
import json
from pathlib import Path

import pytest

from creeperman import competition_export, source_review
from creeperman.core import canonical, sha
from test_source_review import cdx, fixture_config, parsed, review, rule


REPEATED = "same.org.same.org"
REPEATED_PRIOR = "prior.org.prior.org"
SHAPE_DIAGNOSTIC = ["immediately_duplicated_terminal_suffix"]


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def test_literal_repeated_suffix_keeps_exact_keys_through_review_and_export(tmp_path):
    config = fixture_config(tmp_path, prior=[(REPEATED_PRIOR, 1999)])
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "source", cdx("same.org") + cdx(REPEATED) * 2
                   + cdx("www." + REPEATED) + cdx(REPEATED, 2000)
                   + cdx(REPEATED_PRIOR) + cdx("prior.org"))
    manifest, rows = review(parts, config)
    keys = {(row["hostname"], row["year"]): row for row in rows}

    assert manifest["stats"]["source_reviewable_keys"] == 6
    assert manifest["stats"]["local_new_keys"] == 4
    assert manifest["stats"]["baseline_keys"] == 1
    assert manifest["stats"]["already_reviewed_keys"] == 1
    assert manifest["stats"]["duplicate_host_year_records"] == 1
    assert manifest["stats"]["excluded_records"] == manifest["stats"]["pending_keys"] == 0
    assert keys["same.org", 1999]["disposition"] == "baseline"
    assert keys[REPEATED_PRIOR, 1999]["disposition"] == "already_reviewed"
    assert keys["prior.org", 1999]["disposition"] == "local_new"
    for hostname, year in [(REPEATED, 1999), ("www." + REPEATED, 1999), (REPEATED, 2000)]:
        row = keys[hostname, year]
        assert row["disposition"] == "local_new"
        assert row["hostname_diagnostics"] == row["decision"]["hostname_diagnostics"] == SHAPE_DIAGNOSTIC
        assert row["decision"]["original_url"] == "http://" + hostname + "/"
        assert row["decision"]["evidence"]["hostname"] == hostname
    assert manifest["local_settlement"]["local_reviewed_new_eed"] == "2.8404"

    ledger = tmp_path / "decisions.jsonl"
    ledger.write_bytes(b"".join(canonical(row["decision"]) for row in rows))
    pointer = Path(config["reviewed_pointer"])
    accepted = pointer.parent / json.loads(pointer.read_bytes())["ledger"]
    out = tmp_path / "export"
    exported = competition_export.export([ledger], *(Path(config[key]) for key in ("baseline", "audit", "model")),
                                        out, accepted=accepted, review_config=config)
    assert exported["route_counts"] == {"evidence": 2, "main": 4}
    assert (out / "main" / "1999.txt").read_text().splitlines() == [
        "prior.org", REPEATED, "www." + REPEATED]
    assert (out / "main" / "2000.txt").read_text().splitlines() == [REPEATED]
    assert exported["by_year"]["1999"]["local_net_eed"] == "2.1303"
    assert exported["by_year"]["2000"]["local_net_eed"] == "0.7101"


def test_constructed_suffix_without_matching_original_url_stays_unqualified(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "source", cdx("same.org"))
    _, parser_manifest, parser_path, _, proof = parts
    envelope = json.loads(parser_path.read_bytes())
    # Model a parser construction error while retaining the actual source URL.
    envelope["record"]["hostname"] = REPEATED
    parser_path.write_bytes(canonical(envelope))
    parser_manifest["result"] = {"sha256": sha(parser_path), "bytes": parser_path.stat().st_size}
    proof["parsed"] = {"ref": parser_manifest["result"], "identity": source_review.identity(parser_path)}

    manifest, rows = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == manifest["stats"]["local_new_keys"] == 0
    gap = next(row for row in rows if row["record_type"] == "evidence_gap")
    assert gap["qualification"]["status"] == "conflict"
    assert gap["qualification"]["conflicts"] == ["exact_hostname_mismatch"]
    assert gap["qualification"]["hostname_diagnostics"] == SHAPE_DIAGNOSTIC
    assert all(row.get("decision") is None for row in rows)
    assert manifest["local_settlement"]["local_reviewed_new_eed"] == "0"


def test_repeated_suffix_reference_does_not_inherit_carrier_year(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "reference", f'<a href="http://{REPEATED}/">listed host</a>'.encode(),
                   fmt="html", publication_year=1999)
    manifest, rows = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == manifest["stats"]["unique_host_years"] == 0
    assert manifest["stats"]["undated_records"] == manifest["stats"]["evidence_gap_records"] == 1
    assert manifest["stats"]["excluded_records"] == 0
    gap = rows[0]
    assert gap["hostname"] == REPEATED and gap["year"] is None
    assert gap["qualification"]["hostname_diagnostics"] == SHAPE_DIAGNOSTIC
    assert gap["qualification"]["status"] == "evidence_required"
    assert gap["qualification"]["missing_facts"] == ["website_year_witness"]
    assert gap["qualification"]["next_actions"] == ["lookup_exact_host_year"]


def test_interpretation_revision_reopens_old_shape_exclusion_without_policy_change(tmp_path, monkeypatch):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    unchanged_config = deepcopy(config)
    parts = parsed(tmp_path / "source", cdx(REPEATED))
    original_sha, parser_sha = sha(parts[3]), sha(parts[2])
    integrity = source_review._integrity
    current_revision = source_review.INTERPRETATION_REVISION
    old_revision = "source-review-complete-text-rule-literals-20261210-v6"
    policy_cache = tmp_path / "policy-cache"

    with monkeypatch.context() as old:
        old.setattr(source_review, "INTERPRETATION_REVISION", old_revision)
        old.setattr(source_review, "_integrity", lambda hostname, year, context:
                    "immediately_duplicated_terminal_suffix" if hostname == REPEATED
                    else integrity(hostname, year, context))
        old_policy = source_review.review_policy_identity(config, cache=policy_cache)
        old_manifest, old_rows = review(parts, config)
        assert old_manifest["stats"]["excluded_records"] == 1
        assert old_rows[0]["record_type"] == "exclusion"
        assert review(parts, config)[0] == old_manifest

    new_policy = source_review.review_policy_identity(config, cache=policy_cache)
    new_manifest, new_rows = review(parts, config)
    assert new_manifest["interpretation_revision"] == current_revision != old_revision
    assert new_manifest["stats"]["source_reviewable_keys"] == new_manifest["stats"]["local_new_keys"] == 1
    assert new_manifest["stats"]["excluded_records"] == 0
    assert new_rows[0]["hostname_diagnostics"] == SHAPE_DIAGNOSTIC
    assert old_manifest["policy_sha256"] == new_manifest["policy_sha256"]
    assert old_manifest["authority"] == new_manifest["authority"]
    assert old_manifest["review_policy"] == new_manifest["review_policy"]
    assert old_policy == {**new_policy, "interpretation_revision": old_revision}
    old_capability = source_review.review_capability_identity(old_manifest)
    new_capability = source_review.review_capability_identity(new_manifest)
    assert old_capability == {**new_capability, "interpretation_revision": old_revision}
    assert old_capability != new_capability
    assert new_capability == {key: new_policy[key] for key in new_capability}
    assert config == unchanged_config and sha(parts[3]) == original_sha and sha(parts[2]) == parser_sha
    # Once reinterpreted, the same committed parser and policy use the new cache.
    monkeypatch.setattr(source_review, "qualification_report", lambda *args, **kwargs:
                        pytest.fail("unchanged review unexpectedly re-read parser records"))
    assert review(parts, config)[0] == new_manifest
