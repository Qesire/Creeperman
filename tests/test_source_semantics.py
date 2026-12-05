from contextlib import closing

import pytest

from creeperman import source_candidates, source_semantics
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, resource
from creeperman.source_intake import format_binding, pending_sources
from creeperman.source_queue import SourceQueue


def catalog(**fields):
    return {"kind": "dataset_record", "identity": "fixture:collection", "title": "Regional Web Archive", **fields}


def file(**fields):
    return {"kind": "file_descriptor", "identity": "fixture:file", "title": "",
            "record_id": "fixture:collection", "file_name": "capture-auk.tar.gz",
            "url": "https://example.org/capture-auk.tar.gz", **fields}


@pytest.mark.parametrize("fields", [
    {"title": "Regional Web Archive collected between 2013 and 2018"},
    {"description": "Regional Web Archive collected between 2013 and 2018."},
    {"date_fields": [{"dateType": "Collected", "date": "2013/2018"}]},
    {"temporalCoverage": "2013-01-01/2018-12-31"},
    {"dcterms:temporal": {"startDate": "2013", "endDate": "2018"}},
    {"dcterms:temporal": {"startDate": {"@value": "2013"}, "endDate": {"@value": "2018"}}},
])
def test_same_declared_period_does_not_depend_on_metadata_field(fields):
    parent = catalog(**fields)
    result = source_semantics.describe(file(), catalog=parent)
    assert result["state"] == "outside"
    assert source_candidates.initial_state(file(), file()["url"], parent)[0] == "deferred"
    assert not result["core_years"] and result["qualification"] == "not_evaluated"
    assert all("source_locator" in assertion for assertion in result["assertions"])


def test_modern_digitization_and_distinct_date_roles_preserve_historical_material():
    record = catalog(metadata_date=2024, date_fields=[
        {"dateType": "Coverage", "date": "1996/2001"},
        {"dateType": "Issued", "date": "2024-03-10"},
    ])
    result = source_semantics.describe(record)
    assert result["state"] == "overlap" and result["core_years"] == list(range(1996, 2002))
    assert {claim["time_role"] for claim in result["assertions"]} == {"publication", "content_coverage"}
    assert "observed_year" not in record and result["historical_year_verified"] is False
    assert source_candidates.initial_state(record, "https://example.org/collection")[0] == "pending"


@pytest.mark.parametrize("kind,state,role", [
    ("Collected", "overlap", "collected"),
    ("Coverage", "overlap", "content_coverage"),
    ("Issued", "unknown", "publication"),
    ("Created", "unknown", "created"),
    ("Updated", "unknown", "modified"),
    ("Saved", "unknown", "unknown"),
    ("Valid", "unknown", "validity"),
    ("Withdrawn", "unknown", "withdrawn"),
])
def test_native_zenodo_interval_preserves_date_role_and_raw_publisher_claim(kind, state, role):
    interval = {"start": "1998-01-01", "end": "2000-12-31", "type": kind,
                "description": "Synthetic publisher interval"}
    result = source_semantics.describe(catalog(date_fields=[interval]))
    assertion, = result["assertions"]
    assert result["state"] == state
    assert assertion["time_role"] == role and assertion["raw_value"] == interval
    assert assertion["source_field"] == "date_fields[0]"
    assert assertion["date_information"] == interval["description"]
    assert assertion["start_year"] == 1998 and assertion["end_year"] == 2000
    assert assertion["verification_state"] == "publisher_claim"
    assert result["historical_year_verified"] is False


@pytest.mark.parametrize("interval,state", [
    ({"start": "1998"}, "unknown"),
    ({"end": "2000"}, "unknown"),
    ({"start": "2013"}, "outside"),
    ({"start": "2000", "end": "1998"}, "unknown"),
    ({"start": "1998-02-30", "end": "2000"}, "unknown"),
])
def test_native_zenodo_open_or_invalid_interval_is_not_filled(interval, state):
    result = source_semantics.describe(catalog(date_fields=[{"type": "Collected", **interval}]))
    assert result["state"] == state and result["core_years"] == []


def test_conflicting_native_and_datacite_keys_do_not_override_declared_date_type():
    result = source_semantics.describe(catalog(date_fields=[{
        "dateType": "Issued", "date": "2026", "type": "Collected", "start": "1998", "end": "2000"}]))
    assert result["state"] == "unknown"
    assert {claim["time_role"] for claim in result["assertions"]} == {"publication"}


@pytest.mark.parametrize("kind,start,end,admitted", [
    ("Collected", "1998-01-01", "2000-12-31", True),
    ("Collected", "2013-01-01", "2018-12-31", False),
    ("Valid", "1998-01-01", "2000-12-31", False),
])
def test_native_zenodo_scope_reaches_member_candidate_and_queue(tmp_path, kind, start, end, admitted):
    source = tmp_path / "source.sqlite"
    response = {"id": 901, "metadata": {"title": "Regional web archive",
        "publication_date": "2026-01-01", "dates": [{"start": start, "end": end, "type": kind}]},
        "files": [{"key": "capture.cdxj", "links": {
            "self": "https://zenodo.org/api/records/901/files/capture.cdxj/content"},
            "checksum": "md5:" + "a" * 32, "size": 100}]}
    with closing(Frontier(source)) as frontier:
        frontier.init({"schema": "source-frontier-v1", "seeds": [{
            "family": "synthetic-provider-schema", "provider": "zenodo", "action": "detail", "key": "901"}]})
        frontier.run(providers=["zenodo"], limit=1, interval=0,
            fetch=lambda _: (200, {}, canonical(response)), sleeper=lambda _: None)
        selected = pending_sources(frontier)
        assert len(selected["tasks"]) == int(admitted)
        if admitted:
            task, = selected["tasks"]
            assert task["source_semantics"]["selection_basis"] == "catalog"
            assert task["source_semantics"]["core_years"] == [1998, 1999, 2000]
            assert task["metadata_witness"]["source_url"] == "https://zenodo.org/api/records/901"
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            assert queue.intake()["enqueued"] == int(admitted)
            assert len(queue.claim("fixture", 1, ["cdxj"], "scope")["items"]) == int(admitted)


def test_reference_and_publication_years_do_not_become_coverage():
    for description in ("Published in 2014–2018.", "References discuss web archives in 2014–2018.",
                        "Released in 2020; references an internet directory edition from 1998."):
        result = source_semantics.describe(catalog(description=description))
        assert result["state"] == "unknown" and result["core_years"] == []


def test_explicit_historical_edition_survives_modern_publication():
    result = source_semantics.describe(file(title="Internet directory edition 1998",
        metadata_date="2024-01-01", metadata_mtime="2025-01-01"))
    assert result["state"] == "overlap" and result["core_years"] == [1998]
    assert {claim["time_role"] for claim in result["assertions"]} == {"publication", "carrier_or_member", "edition"}
    assert result["subject_url"] == file()["url"]


@pytest.mark.parametrize("title", ["This is not the internet directory edition 1998",
                                    "No web archive 1996–2001"])
def test_negated_edition_or_implicit_archive_period_is_not_positive_scope(title):
    result = source_semantics.describe(file(title=title))
    assert result["state"] == "unknown" and result["core_years"] == []


@pytest.mark.parametrize("name", ["disk-1998.iso", "captures-1998.warc.gz", "archive-1996-2001.warc"])
def test_filename_copied_into_title_is_not_temporal_metadata(name):
    result = source_semantics.describe(file(title=name, file_name=name))
    assert result["state"] == "unknown" and result["core_years"] == []


@pytest.mark.parametrize("description", [
    "Contains captures from 1990 and 2010.",
    "Contains captures in 1990 and 2010.",
    "Contains captures from 1990, 2010.",
])
def test_separate_years_do_not_invent_an_intervening_interval(description):
    result = source_semantics.describe(catalog(description=description))
    assert result["state"] == "outside" and result["core_years"] == []
    assert {(claim["start_year"], claim["end_year"]) for claim in result["assertions"]} == {(1990, 1990), (2010, 2010)}


def test_between_and_names_an_actual_interval():
    result = source_semantics.describe(catalog(description="Contains captures collected between 1990 and 2010."))
    assert result["state"] == "overlap" and result["core_years"] == list(range(1996, 2002))


@pytest.mark.parametrize("fields", [
    {"kind": "locator_hint"}, {"kind": "file_locator_hint"},
    {"record_id": "another-record"}, {"metadata_relation": "citation"},
    {"metadata_relation": "dataset_landing"},
])
def test_unrelated_link_cannot_inherit_catalog_coverage(fields):
    result = source_semantics.describe(file(**fields), catalog=catalog(temporalCoverage="1996/2001"))
    assert result["state"] == "unknown" and result["catalog_binding"] is None
    assert not any(claim.get("inherited_from_catalog") for claim in result["assertions"])


def test_provider_file_and_typed_distribution_have_explicit_catalog_binding():
    parent = catalog(temporalCoverage="1996/2001")
    for relation in (None, "distribution_download"):
        result = source_semantics.describe(file(metadata_relation=relation), catalog=parent)
        assert result["state"] == "overlap" and result["selection_basis"] == "catalog"
        assert result["catalog_binding"]["record_id"] == parent["identity"]
        assert result["catalog_binding"]["target_url"] == file()["url"]


def test_distinct_collected_and_coverage_claims_remain_visible_when_they_disagree():
    result = source_semantics.describe(catalog(date_fields=[
        {"dateType": "Collected", "date": "2018"},
        {"dateType": "Coverage", "date": "1998"},
    ]))
    assert result["state"] == "conflict"
    assert {claim["time_role"] for claim in result["assertions"]} == {"collected", "content_coverage"}
    assert source_semantics.outside_reason(result) is None


@pytest.mark.parametrize("value", ["2018-02-30", "2018/2013", "unknown", "20XX", {"startDate": "2018-14"}])
def test_invalid_or_uncertain_coverage_does_not_exclude_source(value):
    record = catalog(date_fields=[{"dateType": "Collected", "date": "2013/2018"}],
                     temporalCoverage=value)
    result = source_semantics.describe(record)
    assert result["state"] == "unknown"
    assert source_candidates.initial_state(record, "https://example.org/collection")[0] == "pending"
    assert any(claim["verification_state"] == "unresolved" for claim in result["assertions"])


def test_negated_capture_claim_does_not_create_a_date_fact():
    result = source_semantics.describe(catalog(description="This collection does not contain captures from 1998–2000."))
    assert result["state"] == "unknown" and result["core_years"] == []
    result = source_semantics.describe(catalog(description="The collection was not originally captured in 2018."))
    assert result["state"] == "unknown"


@pytest.mark.parametrize("description", [
    "Includes examples captured in 2018.",
    "Some web pages were captured during 2018–2019.",
    "Crawled in 2018. Legacy captures are undated.",
    "Collected during 2013–2018. The earlier collection dates are unknown.",
])
def test_partial_examples_and_explicit_unknown_dates_do_not_exclude_a_collection(description):
    record = catalog(description=description)
    semantics = source_semantics.describe(record)
    assert semantics["state"] == "unknown"
    assert source_candidates.initial_state(record, "https://example.org/collection")[0] == "pending"
    assert any(claim["verification_state"] == "unresolved" for claim in semantics["assertions"])


def test_child_version_uses_own_period_without_inheriting_series_core_years():
    parent = catalog(kind="collection_record", temporalCoverage="1996/2020")
    record = file(temporalCoverage="2018/2019")
    result = source_semantics.describe(record, catalog=parent)
    assert result["state"] == "outside" and result["selection_basis"] == "object"
    inherited, = [claim for claim in result["assertions"] if claim.get("inherited_from_catalog")]
    assert inherited["applies_to"] == "collection" and inherited["subject"] == parent["identity"]
    assert result["core_years"] == []


def test_specific_historical_file_overrides_a_broad_parent_period():
    record = file(temporalCoverage="1998")
    result = source_semantics.describe(record, catalog=catalog(temporalCoverage="2018/2019"))
    assert result["state"] == "overlap" and result["core_years"] == [1998]
    assert source_candidates.initial_state(record, record["url"], catalog(temporalCoverage="2018/2019"))[0] == "pending"


def test_directory_pdf_is_retained_but_ordinary_scholarly_pdf_is_not():
    original = file(file_name="guide.pdf", url="https://example.org/guide.pdf", title="Internet directory 1998")
    proposal = source_candidates.classify(original)
    assert proposal[1] == "source_file"
    assert source_candidates.source_file_attachment(original)
    assert format_binding(original, original["url"]) == {
        "format": "pdf", "format_binding": "filename", "format_fallback": False}
    paper = {**original, "source_resource_type": {"resourceTypeGeneral": "JournalArticle"}}
    assert source_candidates.classify(paper) is None
    paper = {**original, "title": "A paper about Internet directory 1998"}
    assert source_candidates.classify(paper) is None


@pytest.mark.parametrize("declared,parser", [("application/x-cdx", "cdx"), ("application/warc", "warc"),
                                            ("application/x-tar", "archive-tar")])
def test_typed_archive_distribution_uses_declared_format_at_extensionless_endpoint(declared, parser):
    parent = catalog()
    original = file(file_name="get", url="https://example.org/get?id=3", format=declared,
                    metadata_relation="distribution_download")
    assert source_candidates.classify(original, parent["title"], catalog=parent)
    assert format_binding(original, original["url"])["format"] == parser
    # The same generic container attached to an unrelated scientific dataset
    # supplies no archival acquisition signal by itself.
    unrelated = catalog(title="Laboratory measurement samples")
    assert source_candidates.classify(original, unrelated["title"], catalog=unrelated) is None
    assert source_candidates.classify({**original, "metadata_relation": "citation"}, parent["title"], catalog=parent) is None


def test_real_archive_filename_survives_extensionless_content_locator():
    original = file(file_name="captures.warc.gz", url="https://example.org/get?id=3")
    assert source_candidates.classify(original)[1] == "archive_index"
    assert format_binding(original, original["url"])["format"] == "warc"
    # WARC fields alone are not a full WARC body.
    assert format_binding({"format": "application/warc-fields"}, "https://example.org/get") is None


def test_incompatible_witnesses_reopen_automatic_deferral_without_touching_manual_decisions(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        with f.db:
            # Observe descriptors directly because the generic manifest adapter
            # intentionally does not interpret temporal contract fields.
            for i, coverage in enumerate(("2013/2018", "1998/2000")):
                rec = resource("file_descriptor", str(i), title="Regional Web Archive",
                    url="https://example.org/capture-auk.tar.gz", file_name="capture-auk.tar.gz",
                    temporalCoverage=coverage)
                f.observe("fixture:" + str(i), "fixture", rec, 1)
                if i == 0:
                    assert len(source_candidates.pending(f, state="deferred")) == 1
        candidate, = source_candidates.pending(f)
        assert candidate["witnesses"] == 2
        source_candidates.set_disposition(f, candidate["id"], "deferred", "manual scope decision")
        with f.db:
            f.observe("fixture:3", "fixture", rec, 1)
        preserved, = source_candidates.pending(f, state="deferred")
        assert preserved["reason"] == "manual scope decision"


def test_semantic_upgrade_backfills_in_batches_without_deleting_receipts_or_manual_state(tmp_path):
    state = tmp_path / "legacy.sqlite"
    f = Frontier(state)
    with f.db:
        for i in range(3):
            rec = resource("file_descriptor", str(i), title="Regional Web Archive",
                description="Collected between 2013 and 2018.",
                url=f"https://example.org/{i}-auk.tar.gz", file_name=f"{i}-auk.tar.gz")
            f.observe("fixture", "fixture", rec, i)
        original_ids = [row[0] for row in f.db.execute("SELECT id FROM source_candidates ORDER BY id")]
        f.db.execute("DELETE FROM source_candidate_semantics")
        f.db.execute("UPDATE source_candidates SET state='pending',reason=NULL")
        f.db.execute("INSERT OR REPLACE INTO settings VALUES('source-candidates-backfill-v5','null')")
        f.db.execute("DELETE FROM settings WHERE key LIKE ?", (source_candidates.CURSOR + "%",))
        f.db.execute("INSERT INTO source_probe_receipts VALUES('fixture',?, 'preserved')", (original_ids[0],))
    source_candidates.set_disposition(f, original_ids[0], "deferred", "manual retained decision")
    f.close()
    f = Frontier(state)
    assert [row[0] for row in f.db.execute("SELECT id FROM source_candidates ORDER BY id")] == original_ids
    first = source_candidates.harvest(f, 1)
    assert first["scanned"] == 1 and not first["backfill_complete"]
    assert f.db.execute("SELECT count(*) FROM source_probe_receipts").fetchone()[0] == 1
    f.close()
    f = Frontier(state)
    while not source_candidates.harvest(f, 1)["backfill_complete"]:
        pass
    assert f.db.execute("SELECT reason FROM source_candidates WHERE id=?", (original_ids[0],)).fetchone()[0] == "manual retained decision"
    assert f.db.execute("SELECT count(*) FROM source_candidates WHERE state='deferred'").fetchone()[0] == 3
    assert source_candidates.harvest(f, 1)["scanned"] == 0
    assert not f.db.execute("SELECT 1 FROM source_candidates WHERE state='pending'").fetchone()
    f.close()
