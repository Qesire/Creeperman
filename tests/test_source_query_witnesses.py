"""Source-query gaps stay local to retained objects and their actual witnesses."""
from contextlib import closing
import json

import pytest

from creeperman.core import canonical
from creeperman.source_frontier import Frontier, digest, resource, spec
from creeperman.source_query_planner import plan_pending, named_subjects
from creeperman import source_semantics


def retain(frontier, marker, *, fields=None, files=(), parent=None, provider="datacite"):
    fields = {"title_fields": [{"title": "Northlake web archive"}], **(fields or {})}
    record = resource("dataset_record", "fixture:collection", title="Northlake web archive",
        url="https://northlake.example/collection", catalog_record_complete=True, **fields)
    parent = parent or digest(["synthetic fixture", marker, record, files])
    with frontier.db:
        sha = frontier.put_body(canonical({"record": record, "files": files}))
        frontier.db.execute("INSERT INTO documents VALUES(?,?,?,?)",
                           (parent, sha, "https://catalog.example/" + marker, "file-descriptors"))
        frontier.policy.register("document:" + parent, kind="document", family="fixture-archives",
                                 url=record["url"], context=record["title"], state="parsed")
        frontier.observe_many(parent, provider, enumerate([record, *files]))
    return record, parent


def original(**fields):
    return resource("file_descriptor", "fixture:file", title="Northlake web archive",
        url="https://northlake.example/download/captures.warc.gz", file_name="captures.warc.gz",
        record_id="fixture:collection", **fields)


@pytest.mark.parametrize("located_coverage", ["2015/2018", "1998/1999", None])
def test_located_file_on_one_witness_does_not_hide_missing_original_on_another(tmp_path, located_coverage):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        fields = {"temporalCoverage": located_coverage} if located_coverage else {}
        _, located = retain(f, "located", fields=fields, files=[original()])
        _, historical = retain(f, "historical", fields={"temporalCoverage": "1996/1997"})
        report = plan_pending(f, ["ia", "zenodo"])
        assert report["planned"] == 2
        expected = {historical, located} if located_coverage is None else {historical}
        assert {row[0] for row in f.db.execute("SELECT parent FROM source_query_plan_witnesses")} == expected
        if located_coverage == "2015/2018":
            assert {json.loads(row[0])["temporal_state"] for row in f.db.execute(
                "SELECT features FROM discovery_nodes WHERE kind='catalog'")} == {"conflict"}
        assert plan_pending(f, ["ia", "zenodo"])["considered"] == 0


def test_postcore_distribution_does_not_close_historical_collection_gap(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        retain(f, "historical", fields={"temporalCoverage": "1996/2001"},
               files=[original(temporalCoverage="2018/2019")])
        assert plan_pending(f, ["ia"])["planned"] == 1


def test_domain_aggregate_is_not_a_dated_capture_original(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        aggregate = resource("file_descriptor", "fixture:aggregate", title="Northlake web archive",
            url="https://northlake.example/domain-frequency.csv", file_name="domain-frequency.csv",
            record_id="fixture:collection")
        retain(f, "aggregate", files=[aggregate])
        assert plan_pending(f, ["ia"])["planned"] == 1


def test_legacy_detail_file_without_record_id_keeps_its_catalog_association(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        task = spec("datacite", "detail", "10.1234/northlake")
        with f.db:
            parent = f.enqueue(task, "fixture-archives", 0, 5, "fixture", "fixture detail")
        record = resource("dataset_record", task["key"], title="Northlake web archive",
            url="https://northlake.example/collection", catalog_record_complete=True,
            title_fields=[{"title": "Northlake web archive"}], temporalCoverage="1996/2001")
        file = original(temporalCoverage="1996/2001")
        del file["record_id"]
        with f.db:
            sha = f.put_body(canonical({"record": record, "file": file}))
            f.db.execute("INSERT INTO documents VALUES(?,?,?,?)",
                         (parent, sha, "https://catalog.example/detail", "file-descriptors"))
            f.observe_many(parent, "datacite", enumerate([record, file]))
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0 and report["reasons"]["original_already_located"] == 1


def test_multilingual_title_metadata_never_enters_the_literal_query_phrase(tmp_path):
    titles = [{"title": "Northlake web archive", "lang": "en"},
              {"title": "Archive Web de Northlake", "titleType": "TranslatedTitle", "lang": "fr"}]
    assert named_subjects({"title": titles}) == [item["title"] for item in titles]
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        retain(f, "titles", fields={"title_fields": titles})
        assert plan_pending(f, ["ia"])["planned"] == 2
        keys = {json.loads(row[0])["key"] for row in f.db.execute("SELECT spec FROM tasks")}
        assert keys == {'title:"Northlake web archive"', 'title:"Archive Web de Northlake"'}


def test_temporal_title_claim_keeps_structured_field_locator():
    record = {"kind": "dataset_record", "identity": "fixture", "title": "flattened display",
              "title_fields": [{"title": "Northlake web archive collected 2015–2018", "lang": "en"}]}
    semantics = source_semantics.describe(record)
    assert semantics["state"] == "outside"
    assertion, = semantics["assertions"]
    assert assertion["source_field"].startswith("title_fields[0].title[")
    assert "lang" not in assertion["raw_value"]


def test_query_temporal_prior_accumulates_without_last_witness_overwrite(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        retain(f, "known", fields={"temporalCoverage": "1996/2001"})
        assert plan_pending(f, ["ia"])["planned"] == 1
        feature = lambda: json.loads(f.db.execute(
            "SELECT features FROM discovery_nodes WHERE kind='catalog'").fetchone()[0])
        assert feature()["temporal_state"] == "overlap"
        retain(f, "unknown")
        assert plan_pending(f, ["ia"])["planned"] == 0
        assert feature()["temporal_state"] == "unknown"
        retain(f, "known-again", fields={"temporalCoverage": "1996/2001"})
        assert plan_pending(f, ["ia"])["planned"] == 0
        assert feature()["temporal_state"] == "unknown"
        assert feature()["query_temporal_states"] == ["overlap", "unknown"]


def test_old_datacite_titles_recover_from_shared_retained_response_once(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        rows = [{"id": "10.1234/northlake", "attributes": {"titles": [{"title": "Northlake web archive", "lang": "en"}]}},
                {"id": "10.1234/eastlake", "attributes": {"titles": [{"title": "Eastlake web archive", "lang": "en"}]}}]
        with f.db:
            sha = f.put_body(canonical({"data": rows}))
            parent = digest(["synthetic old DataCite fixture", sha])
            f.db.execute("INSERT INTO documents VALUES(?,?,?,?)", (parent, sha, "https://api.datacite.example/dois", "catalog"))
            records = [resource("dataset_record", row["id"], title=row["attributes"]["titles"],
                url="https://collection.example/" + row["id"], catalog_record_complete=True) for row in rows]
            f.observe_many(parent, "datacite", enumerate(records))
        # The old observation really contains flattened language metadata.
        assert all(record["title"].endswith(" en") and "title_fields" not in record for record in records)
        selects = []
        f.db.set_trace_callback(lambda statement: selects.append(statement)
            if statement.startswith("SELECT bytes FROM bodies WHERE sha=") else None)
        try:
            assert plan_pending(f, ["ia"])["planned"] == 2
        finally:
            f.db.set_trace_callback(None)
        assert len(selects) == 1
        keys = {json.loads(row[0])["key"] for row in f.db.execute("SELECT spec FROM tasks")}
        assert keys == {'title:"Northlake web archive"', 'title:"Eastlake web archive"'}
        assert all("title_fields" not in json.loads(row[0]) for row in f.db.execute("SELECT body FROM observations"))


def test_unrecoverable_old_datacite_title_is_explicitly_unknown(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        retain(f, "unrecoverable", fields={"title_fields": None})
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0 and report["reasons"]["literal_title_unknown"] == 1
        # A later retained literal witness reopens planning, without rewriting
        # or guessing the already retained ambiguous observation.
        retain(f, "recovered")
        assert plan_pending(f, ["ia"])["planned"] == 1
