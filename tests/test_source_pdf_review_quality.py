"""Actual PDF text failure shapes and representative evidence across checkpoints."""
from copy import deepcopy
import io

import pytest

from creeperman import source_pdf, source_review
from test_source_directory_entries import directory_rule, observations
from test_source_pdf import review_pdf
from test_source_pdf_context import text_pdf
from test_source_review import fixture_config, parsed, review
from test_source_review_efficiency import count_reads


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def legacy_parts(tmp_path, raw, monkeypatch):
    """Generate bound fixtures with the retained parser's original text fields."""
    with monkeypatch.context() as old:
        old.setattr(source_pdf, "_text_reference_issues", lambda *_: [])
        old.setattr(source_pdf, "_text_context", lambda lines, index, *_a, **_k: {"context": lines[index]})
        return parsed(tmp_path, raw, "pdf")


@pytest.mark.parametrize("text,hostname", [
    ("http://falcon.cc. ukans.edu:80/~nsween/", "falcon.cc"),
    ("http://www.csv.warwick.ac. uk:8000Y", "www.csv.warwick.ac"),
])
def test_legacy_split_hostname_is_excluded_even_under_an_explicit_directory_rule(
        tmp_path, monkeypatch, text, hostname):
    parts = legacy_parts(tmp_path / "parsed", text_pdf([[text]]), monkeypatch)
    record, = observations(parts)
    original_parser = parts[2].read_bytes()
    assert record["hostname"] == hostname
    assert "text_issues" not in record["pdf_references"][0]
    assert "context_line_range" not in record
    accepted = directory_rule(parts, [record], pdf=True)
    # Both worker and receiver use this predicate; a selector grants no bypass.
    assert source_review._qualification(parts[0], record, accepted) is None
    assert source_review._qualification(parts[0], record, source_review._prepared_rule(parts[0], accepted)) is None
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 0
    assert manifest["stats"]["excluded_records"] == 1
    assert sidecar[0]["record_type"] == "exclusion"
    assert sidecar[0]["hostname"] == hostname
    assert sidecar[0]["reason"] == "pdf_hostname_split_after_dot"
    assert sidecar[0]["normalization"] == "quarantined_without_hostname_rewrite"
    assert sidecar[0]["year"] is None
    assert parts[2].read_bytes() == original_parser


def test_same_hostname_annotation_preserves_a_qualified_independent_witness(tmp_path, monkeypatch):
    raw = review_pdf(printed="http://falcon.cc. ukans.edu:80/~nsween/", uri="http://falcon.cc")
    parts = legacy_parts(tmp_path / "parsed", raw, monkeypatch)
    record, = observations(parts)
    assert record["reference_channels"] == ["text", "annotation"]
    assert source_review._pdf_reference_problem(record) is None
    accepted = directory_rule(parts, [record], pdf=True)
    assert source_review._qualification(parts[0], record, accepted)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["excluded_records"] == 0
    assert sidecar[0]["hostname"] == "falcon.cc"
    evidence = sidecar[0]["decision"]["evidence"]
    assert evidence["raw_reference"] == "http://falcon.cc."
    assert evidence["pdf_references"][1]["raw_reference"] == "http://falcon.cc"
    assert evidence["observed_year"] is None


def test_different_hostname_annotation_cannot_rescue_the_split_text_hostname(tmp_path, monkeypatch):
    raw = review_pdf(printed="http://falcon.cc. ukans.edu:80/~nsween/", uri="http://other.new.com/")
    parts = legacy_parts(tmp_path / "parsed", raw, monkeypatch)
    records = observations(parts)
    split = next(row for row in records if row["hostname"] == "falcon.cc")
    independent = next(row for row in records if row["hostname"] == "other.new.com")
    accepted = directory_rule(parts, records, pdf=True)
    assert source_review._qualification(parts[0], split, accepted) is None
    # Even a mixed witness list must relate its URI to this exact hostname.
    mixed = deepcopy(split)
    mixed["pdf_references"].append(independent["pdf_references"][0])
    mixed["reference_channels"].append("annotation")
    assert source_review._pdf_reference_problem(mixed) == "pdf_hostname_split_after_dot"
    assert source_review._qualification(parts[0], mixed, accepted) is None
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["excluded_records"] == 1
    assert [(row["record_type"], row["hostname"]) for row in sidecar] == [
        ("host_year", "other.new.com"), ("exclusion", "falcon.cc")]


@pytest.mark.parametrize("separator", ["\n", " "])
def test_independent_printed_urls_do_not_become_hostname_continuations(tmp_path, separator):
    text = "http://example.com." + separator + "www.other.org"
    parts = parsed(tmp_path / "parsed", text_pdf([text.splitlines()]), "pdf")
    records = observations(parts)
    assert {row["hostname"] for row in records} == {"example.com", "www.other.org"}
    first = next(row for row in records if row["hostname"] == "example.com")
    assert text in first["context"]
    assert not first["pdf_references"][0].get("text_issues")
    accepted = directory_rule(parts, records, pdf=True)
    for record in records:
        assert source_review._pdf_reference_problem(record) is None
        assert source_review._qualification(parts[0], record, accepted)
    stale = deepcopy(first)
    stale["pdf_references"][0]["text_issues"] = ["hostname_split_after_dot"]
    assert source_review._pdf_reference_problem(stale) is None
    assert source_review._qualification(parts[0], stale, accepted)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, sidecar = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 2
    assert manifest["stats"]["excluded_records"] == 0
    assert {row["hostname"] for row in sidecar} == {"example.com", "www.other.org"}


def ranked_pdf():
    pypdf = pytest.importorskip("pypdf")
    from pypdf.annotations import Link

    # Increasing quality, equal strongest quality, and then a weaker duplicate.
    raw = text_pdf([["http://www.new.com/text"], ["Annotation-only directory entry"],
                    ["http://www.new.com/strong"], ["http://www.new.com/strong-later"],
                    ["http://www.new.com/last-text"]])
    writer = pypdf.PdfWriter()
    writer.append(pypdf.PdfReader(io.BytesIO(raw)))
    for page, target in ((1, "http://www.new.com/annotation"), (2, "http://www.new.com/strong"),
                         (3, "http://www.new.com/strong-later")):
        writer.add_annotation(page, Link(rect=(0, 0, 20, 20), url=target))
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


@pytest.mark.parametrize("checkpoint_records", [4096, 2, 1])
def test_review_prefers_dual_channel_pdf_evidence_across_flush_boundaries(
        tmp_path, monkeypatch, checkpoint_records):
    parts = parsed(tmp_path / "parsed", ranked_pdf(), "pdf")
    records = observations(parts)
    assert [source_review._evidence_preference(row) for row in records] == [1, 2, 3, 3, 1]
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [directory_rule(parts, records, pdf=True)]
    monkeypatch.setattr(source_review, "CHECKPOINT_RECORDS", checkpoint_records)
    manifest, sidecar = review(parts, config)
    row, = sidecar
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["duplicate_host_year_records"] == 4
    assert row["hostname"] == "www.new.com" and row["records"] == 5
    assert row["first_record_line"] == 1
    decision = row["decision"]
    assert decision["parser_record_line"] == 3
    assert decision["evidence_preference"] == 3
    assert decision["original_url"] == "http://www.new.com/strong"
    assert decision["evidence"]["pdf_page"]["page_number"] == 3
    assert decision["evidence"]["reference_channels"] == ["text", "annotation"]
    assert decision["record_locator"] == records[2]["locator"]


def test_interpretation_revision_recomputes_old_cached_pdf_review_without_policy_changes(
        tmp_path, monkeypatch):
    parts = legacy_parts(tmp_path / "parsed", text_pdf([
        ["http://falcon.cc. ukans.edu:80/~nsween/"],
        ["http://www.csv.warwick.ac. uk:8000Y"],
    ]), monkeypatch)
    records = observations(parts)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [directory_rule(parts, records, pdf=True)]
    unchanged_config = deepcopy(config)
    counts = count_reads(monkeypatch, parts[2])
    full_read = {"opens": 1, "bytes": parts[1]["result"]["bytes"]}
    policy_cache = tmp_path / "policy-cache"
    revision = source_review.INTERPRETATION_REVISION

    with monkeypatch.context() as old:
        # Reproduce the previous interpretation of these unchanged parser bytes.
        old.setattr(source_review, "INTERPRETATION_REVISION", None)
        old.setattr(source_review, "_pdf_reference_problem", lambda _: None)
        old_policy = source_review.review_policy_identity(config, cache=policy_cache)
        old_manifest, _ = review(parts, config)
        assert old_manifest["stats"]["source_reviewable_keys"] == 2
        assert old_manifest["stats"]["excluded_records"] == 0
        assert counts == full_read
        counts.update(opens=0, bytes=0)
        assert review(parts, config)[0] == old_manifest
        assert counts == {"opens": 0, "bytes": 0}

    new_policy = source_review.review_policy_identity(config, cache=policy_cache)
    new_manifest, sidecar = review(parts, config)
    assert counts == full_read
    assert new_manifest["interpretation_revision"] == revision
    assert new_manifest["stats"]["source_reviewable_keys"] == 0
    assert new_manifest["stats"]["excluded_records"] == 2
    assert {row["hostname"] for row in sidecar} == {"falcon.cc", "www.csv.warwick.ac"}
    assert all(row["record_type"] == "exclusion" and row["reason"] == "pdf_hostname_split_after_dot"
               for row in sidecar)
    assert config == unchanged_config
    assert old_manifest["policy_sha256"] == new_manifest["policy_sha256"]
    assert old_manifest["authority"] == new_manifest["authority"]
    assert old_manifest["review_policy"] == new_manifest["review_policy"]
    assert new_manifest["review_policy"]["rule_version"] == config["source_review"]["rule_version"]
    assert old_policy == {**new_policy, "interpretation_revision": None}

    # Actual pre-revision worker manifests have no field, rather than null.
    legacy_manifest = {key: value for key, value in old_manifest.items()
                       if key != "interpretation_revision"}
    old_capability = source_review.review_capability_identity(legacy_manifest)
    new_capability = source_review.review_capability_identity(new_manifest)
    assert old_capability == {**new_capability, "interpretation_revision": None}
    assert old_capability != new_capability
    assert new_capability == {key: new_policy[key] for key in new_capability}

    counts.update(opens=0, bytes=0)
    assert review(parts, config)[0] == new_manifest
    assert counts == {"opens": 0, "bytes": 0}
