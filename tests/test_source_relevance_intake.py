"""Retained-witness integration for acquisition relevance, without HTTP."""
from contextlib import closing
import hashlib

import pytest

from creeperman import source_candidates, source_intake, source_semantics
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, digest, resource
from creeperman.source_queue import SourceQueue
from test_source_intake import import_files


URL = "https://archive.example/captures.warc.gz"


def candidate_id(frontier, url=URL):
    return frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (url,)).fetchone()[0]


def observe(frontier, *records, label="metadata", retained=True):
    body = canonical(list(records))
    parent = digest([label, hashlib.sha256(body).hexdigest()])
    with frontier.db:
        if retained:
            sha = frontier.put_body(body)
            frontier.db.execute("INSERT INTO documents VALUES(?,?,?,?)",
                (parent, sha, "https://publisher.example/" + label, "file-descriptors"))
        frontier.policy.register("document:" + parent, kind="document", family="fixture-archive",
                                 url="https://publisher.example/" + label, context="", state="parsed")
        frontier.observe_many(parent, "fixture-provider", enumerate(records))
    return parent


def archive(coverage=None, **fields):
    return resource("file_descriptor", fields.pop("identity", URL), url=URL, file_name="captures.warc.gz",
                    **({"temporalCoverage": coverage} if coverage is not None else {}), **fields)


def attach_legacy_witness(frontier, parent, record, *, url=URL):
    identity = candidate_id(frontier, url)
    resource_id = digest(["fixture-provider", record["kind"], record["identity"]])
    with frontier.db:
        frontier.db.execute("INSERT OR IGNORE INTO source_candidate_witnesses VALUES(?,?,?,?,?)",
                            (identity, parent, resource_id, "0", "synthetic pre-upgrade witness"))
    return identity


def test_unknown_scope_stays_visible_without_becoming_a_download(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL}, coverage=None)
        result = source_intake.pending_sources(frontier)
        assert result["considered"] == 1 and result["tasks"] == []
        assert result["blocked"][0]["reasons"] == ["target_coverage_unknown"]
        assert frontier.db.execute("SELECT state FROM source_candidates").fetchone()[0] == "pending"
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


@pytest.mark.parametrize("manual_reopen", [False, True])
def test_old_or_explicit_pending_cannot_override_outside_scope(tmp_path, manual_reopen):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL, "temporalCoverage": "2013/2018"}, coverage=None)
        identity = candidate_id(frontier)
        if manual_reopen:
            source_candidates.set_disposition(frontier, identity, "pending", "synthetic old intake reopening")
        else:
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET state='pending',reason=NULL WHERE id=?", (identity,))
        decision = source_intake.candidate_admission(frontier.db, identity)
        assert not decision["allowed"] and decision["reason"] == "outside_target_years"
        assert source_intake.pending_sources(frontier)["tasks"] == []


def test_same_version_conflicting_witnesses_block_in_both_orders(tmp_path):
    for index, coverages in enumerate((("1998/2000", "2013/2018"), ("2013/2018", "1998/2000"))):
        with closing(Frontier(tmp_path / f"source-{index}.sqlite")) as frontier:
            for coverage in coverages:
                import_files(frontier, {"url": URL, "temporalCoverage": coverage}, coverage=None)
            identity = candidate_id(frontier)
            assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 1
            assert frontier.db.execute("SELECT count(*) FROM source_candidate_witnesses").fetchone()[0] == 2
            decision = source_intake.candidate_admission(frontier.db, identity)
            assert not decision["allowed"] and decision["reason"] == "conflicting_target_scope"


@pytest.mark.parametrize("known_first", [False, True])
def test_unknown_witness_does_not_mask_an_explicit_target_original(tmp_path, known_first):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        records = [{"url": URL}, {"url": URL, "temporalCoverage": "1998/2000"}]
        for record in reversed(records) if known_first else records:
            import_files(frontier, record, coverage=None)
        decision = source_intake.candidate_admission(frontier.db, candidate_id(frontier))
        assert decision["allowed"] and decision["target_years"] == [1998, 1999, 2000]
        assert len(decision["task"]["source_relevance_witnesses"]) == 2


def test_specific_file_dates_beat_parent_collection_coverage(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        catalog = resource("collection_record", "fixture:collection", title="Regional web archive",
            url="https://publisher.example/collection", temporalCoverage="1996/2020")
        own = archive("2018/2019", record_id="fixture:collection")
        observe(frontier, catalog, own)
        identity = candidate_id(frontier)
        with frontier.db:
            frontier.db.execute("UPDATE source_candidates SET state='pending',reason=NULL WHERE id=?", (identity,))
        decision = source_intake.candidate_admission(frontier.db, identity)
        assert decision["reason"] == "outside_target_years" and not decision["allowed"]


def test_modern_publication_does_not_remove_a_dated_original(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL, "metadata_date": "2026-01-01", "temporalCoverage": "1998/2000"}, coverage=None)
        task, = source_intake.pending_sources(frontier)["tasks"]
        assert task["source_semantics"]["state"] == "overlap"
        claims = task["source_semantics"]["witnesses"][0]["assertions"]
        assert {claim["time_role"] for claim in claims} == {"publication", "content_coverage"}
        assert not task["source_semantics"]["historical_year_verified"]


def test_explicit_historical_html_original_is_not_confused_with_a_finding_aid(tmp_path):
    url = "https://historical.example/edition-1998.html"
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": url, "format": "html", "source_role": "original",
            "title": "Internet directory edition 1998", "metadata_date": "2026-01-01"}, coverage=None)
        task, = source_intake.pending_sources(frontier)["tasks"]
        assert task["source_url"] == url and task["format"] == "html"
        assert task["source_semantics"]["core_years"] == [1998]


@pytest.mark.parametrize("extension", ["warc", "cdx"])
@pytest.mark.parametrize("coverage,allowed", [("2018/2019", False), ("1998/1999", True)])
def test_legacy_jsonld_access_waits_for_current_projection(tmp_path, extension, coverage, allowed):
    landing = "https://publisher.example/collection"
    target = "https://archive.example/captures." + extension
    title, description = "Web archive", "Web archive captures from 1996 to 2001"
    metadata = {"@context": "https://schema.org", "@type": "Dataset", "@id": "#dataset",
        "name": title, "description": description, "temporalCoverage": "1996/2001",
        "distribution": {"@type": "DataDownload", "accessURL": target, "temporalCoverage": coverage}}
    raw = b'<script type="application/ld+json">' + canonical(metadata) + b"</script>"
    locator = "jsonld:script:0:item:0"
    identity = landing + "#dataset"
    # Reconstruct the persisted v1 projection shape: accessURL copied the
    # parent title/description and omitted the child's temporalCoverage.
    parent_record = resource("dataset_record", identity, title=title, description=description, url=identity,
        record_id=identity, temporalCoverage="1996/2001", metadata_locator=locator,
        metadata_relation="dataset_landing", metadata_source_url=landing,
        metadata_extractor="source-jsonld-dataset-v1")
    old_access = resource("locator_hint", identity + "#access:" + target, title=title,
        description=description, url=target, anchor_text=title + " dataset access",
        metadata_relation="distribution_access", metadata_locator=locator + "/distribution/0/accessURL",
        metadata_source_url=landing, metadata_extractor="source-jsonld-dataset-v1")
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        with frontier.db:
            sha = frontier.put_body(raw)
            document = digest([sha, landing, "html"])
            frontier.db.execute("INSERT INTO documents VALUES(?,?,?,?)", (document, sha, landing, "html"))
            frontier.policy.register("document:" + document, kind="document", family="fixture-archive",
                                     url=landing, context="synthetic pre-upgrade JSON-LD", state="parsed")
            frontier.observe_many(document, "local_document", [("metadata:0", parent_record), ("metadata:1", old_access)])
            frontier.db.execute("INSERT INTO source_document_parses VALUES(?,?,?,?)",
                               (document, "source-document-v1:html", 2, 0))
            frontier.db.execute("INSERT INTO source_document_metadata VALUES(?,?,?,?)",
                               (document, "source-jsonld-dataset-v1", 2, 0))
        before = [tuple(row) for row in frontier.db.execute(
            "SELECT locator,body FROM observations WHERE parent=? ORDER BY locator", (document,))]
        candidate = candidate_id(frontier, target)
        decision = source_intake.candidate_admission(frontier.db, candidate)
        assert not decision["allowed"] and decision["reason"] == "metadata_projection_upgrade_required"
        with closing(SourceQueue(tmp_path / "hub", tmp_path / "source.sqlite")) as queue:
            assert queue.intake()["enqueued"] == 0
            assert queue.claim("fixture-worker", 1, [extension], "before-projection")["items"] == []
            assert frontier.refresh_document_metadata()["projected"] == 1
            decision = source_intake.candidate_admission(frontier.db, candidate)
            assert decision["allowed"] is allowed
            assert decision["reason"] == ("target_original" if allowed else "outside_target_years")
            assert queue.intake()["enqueued"] == int(allowed)
            claimed = queue.claim("fixture-worker", 1, [extension], "after-projection")["items"]
            assert len(claimed) == int(allowed)
        after = dict(frontier.db.execute("SELECT locator,body FROM observations WHERE parent=?", (document,)))
        assert all(after[locator] == body for locator, body in before)
        assert frontier.db.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone()[0] == raw
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


@pytest.mark.parametrize("kind,fields", [
    ("file_locator_hint", {"section_headings": ["Tools"], "anchor_text": "Web archive toolkit"}),
    ("locator_hint", {"html_region": "footer", "anchor_text": "About us"}),
])
def test_obsolete_tool_or_ordinary_link_witness_cannot_supply_an_original_scope(tmp_path, kind, fields):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL}, coverage=None)
        ordinary = resource(kind, "fixture:unrelated-link", url=URL, temporalCoverage="1998/2000", **fields)
        parent = observe(frontier, ordinary)
        identity = attach_legacy_witness(frontier, parent, ordinary)
        decision = source_intake.candidate_admission(frontier.db, identity)
        assert not decision["allowed"] and decision["reason"] == "target_coverage_unknown"


def test_unretained_legacy_positive_claim_cannot_upgrade_a_retained_undated_file(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL}, coverage=None)
        positive = archive("1998/2000", identity="fixture:legacy-scope")
        parent = observe(frontier, positive, retained=False)
        identity = attach_legacy_witness(frontier, parent, positive)
        decision = source_intake.candidate_admission(frontier.db, identity)
        assert not decision["allowed"] and decision["reason"] == "target_coverage_unknown"


def test_valid_outside_witness_blocks_even_without_a_supported_parser(tmp_path):
    url = "https://archive.example/historical-web-archive.zip"
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": url, "description": "Historical web archive",
            "format": "usenet-zip", "temporalCoverage": "1998/2000"}, coverage=None)
        import_files(frontier, {"url": url, "description": "Historical web archive",
            "temporalCoverage": "2013/2018"}, coverage=None)
        decision = source_intake.candidate_admission(frontier.db, candidate_id(frontier, url))
        assert not decision["allowed"] and decision["reason"] == "conflicting_target_scope"


@pytest.mark.parametrize("publication", [None, "2026-01-01"])
def test_manifest_can_supply_canonical_object_bound_semantics(tmp_path, publication):
    declared = source_semantics.describe({"kind": "file_descriptor", "identity": URL, "url": URL,
        "metadata_locator": "synthetic-fixture:retained-scope", "temporalCoverage": "1998/2000"})
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL, "source_role": "original", "format": "warc",
            "source_semantics": declared, "metadata_date": publication}, coverage=None)
        decision = source_intake.candidate_admission(frontier.db, candidate_id(frontier))
        assert decision["allowed"] and decision["target_years"] == [1998, 1999, 2000]
        assert not decision["task"]["source_semantics"]["historical_year_verified"]


@pytest.mark.parametrize("declared", [
    {"schema": source_semantics.SCHEMA, "state": "overlap", "core_years": [1998]},
    source_semantics.describe({"kind": "file_descriptor", "identity": "other", "url": "https://other.example/source.warc",
        "metadata_locator": "synthetic-fixture:other", "temporalCoverage": "1998"}),
])
def test_manifest_cannot_supply_a_summary_or_another_objects_scope(tmp_path, declared):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        import_files(frontier, {"url": URL, "source_role": "original", "format": "warc",
            "source_semantics": declared}, coverage=None)
        assert not source_intake.candidate_admission(frontier.db, candidate_id(frontier))["allowed"]
