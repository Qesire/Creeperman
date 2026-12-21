"""A book's publication year cannot select the capture index attached to it."""
import pytest

from creeperman import source_relevance as scope, source_semantics


def case(declared="Item CDX Index", **fields):
    catalog = {"kind": "collection_record", "provider": "ia", "identity": "medical",
               "url": "https://archive.org/details/medical", "catalog_record_complete": True,
               "title": "Medical Institutions Directory", "metadata_date": "1998"}
    record = {"kind": "file_descriptor", "provider": "ia", "record_id": "medical",
              "identity": "medical/record", "url": "https://archive.org/download/medical/record",
              "file_name": "record", "format": declared, "file_role": "original",
              "metadata_mtime": "1399596244", **fields}
    w = dict(parent="catalogue", resource_id="medical", locator="2",
             source_url="https://archive.org/metadata/medical", source_sha256="8"*64)
    prior = scope.historical_prior(record, catalog=catalog, witness=w)
    task = dict(candidate_kind="archive_index", metadata_witness=w, declared_format=declared,
                source_url=record["url"], source_semantics=source_semantics.describe(record, catalog=catalog))
    return task, prior


@pytest.mark.parametrize("fmt", ["Item CDX Index", "cdx", "cdxj"])
def test_bound_publisher_date_does_not_authorize_index(fmt):
    task, prior = case(fmt)
    assert prior["historical_basis"] == "publication_context"
    assert prior["carrier_publication_year"] == 1998
    for witness in (prior, {k: prior[k] for k in ("kind", "source_url", "historical_basis", "metadata_witness")}):
        result = scope.evaluate(task, historical_prior=witness)
        assert result["action"] == "defer" and not result["allowed"]
        assert result["reason"] == "capture_index_requires_independent_scope"
        assert not result["target_years"]


def test_use_capture_scope_even_when_metadata_and_publication_differ():
    task, prior = case(temporalCoverage="1999/2001")
    decision = scope.evaluate(task, historical_prior=prior)
    assert decision["action"] == "consume" and decision["target_years"] == [1999, 2000, 2001]
    task, prior = case(temporalCoverage="2014")
    assert scope.evaluate(task, historical_prior=prior)["reason"] == "outside_target_years"
    # A genuinely historical archive remains eligible for inspection.
    task, prior = case(description="An early web archive of collected websites.")
    assert scope.evaluate(task, historical_prior=prior)["action"] == "inspect"
    # The actual periodical text, unlike an index, can be inspected by imprint.
    task, prior = case("Text PDF")
    decision = scope.evaluate(task, historical_prior=prior)
    assert decision["action"] == "inspect" and not decision["target_years"]
