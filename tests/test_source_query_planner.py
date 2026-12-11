"""Synthetic fixture catalogs: no production requests, sources or EED."""
from contextlib import closing
from datetime import timedelta
import json
import sqlite3
from urllib.parse import quote

import pytest

from creeperman.core import canonical
from creeperman.source_frontier import Frontier, digest, resource
from creeperman.source_query_planner import named_subject, plan_pending, query_for, snapshot
from creeperman import source_candidates, source_query_planner


def observe(frontier, *, identity="fixture:collection", provider="datacite", title="Northlake web archive",
            fields=None, files=(), witness="first", retained=True):
    record = resource("dataset_record", identity, title=title,
        url="https://northlake.example/collections/" + quote(witness),
        **{"resource_type": {"resourceTypeGeneral": "Dataset"}, "catalog_record_complete": True,
           "title_fields": [{"title": title}], **(fields or {})})
    parent = digest(["synthetic_fixture", witness, record, files])
    with frontier.db:
        if retained:
            sha = frontier.put_body(canonical({"record": record, "files": files}))
            frontier.db.execute("INSERT INTO documents VALUES(?,?,?,?)",
                               (parent, sha, "https://catalog.example/" + witness, "file-descriptors"))
        frontier.policy.register("document:" + parent, kind="document", family="fixture-archives",
                                 url=record["url"], context=title, state="parsed")
        frontier.observe_many(parent, provider, enumerate([record, *files]))
    return record, parent


def queries(frontier):
    return [(row[0], json.loads(row[1])["key"]) for row in frontier.db.execute(
        "SELECT provider,spec FROM tasks ORDER BY provider")]


def test_named_collection_generates_only_selected_peer_queries_and_keeps_witness(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        record, parent = observe(f, fields={"metadata_date": 2025, "temporalCoverage": "1997/2000"})
        report = plan_pending(f, ["datacite", "ia", "zenodo"], families=["fixture-archives"])
        assert report["planned"] == report["witnesses"] == 2
        assert queries(f) == [("ia", 'title:"Northlake web archive"'), ("zenodo", 'title:"Northlake web archive"')]
        assert {row[0] for row in f.db.execute("SELECT parent FROM source_query_plan_witnesses")} == {parent}
        assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
        assert not record["historical_year_verified"]


def test_catalog_reads_next_candidate_without_holding_previous_writer(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    file_gap = source_query_planner._catalog_file_gap
    probes = []

    with closing(Frontier(path)) as frontier, closing(sqlite3.connect(path, timeout=0)) as peer:
        observe(frontier, identity="fixture:first", title="Northlake web archive")
        observe(frontier, identity="fixture:second", title="Riverdale web archive", witness="second")

        def check_peer_writer(db, witness, record, cache):
            peer.execute("BEGIN IMMEDIATE")
            peer.rollback()
            probes.append(record["identity"])
            return file_gap(db, witness, record, cache)

        monkeypatch.setattr(source_query_planner, "_catalog_file_gap", check_peer_writer)
        assert plan_pending(frontier, ["ia"])["planned"] == 2
        assert set(probes) == {"fixture:first", "fixture:second"}
        assert plan_pending(frontier, ["ia"])["planned"] == 0


@pytest.mark.parametrize("fields,retained,expected_reason", [
    ({"catalog_record_complete": False}, True, "detail_route_pending"),
    ({"temporalCoverage": "2013/2018"}, True, "not_pending"),
    ({}, False, "metadata_witness_unavailable"),
])
def test_no_query_before_detail_or_without_provenance_or_outside_scope(tmp_path, fields, retained, expected_reason):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        observe(f, fields=fields, retained=retained)
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0
        # Outside candidates are absent from the pending-only probe feed.
        if expected_reason != "not_pending":
            assert report["reasons"].get(expected_reason)
        assert not queries(f)


def test_located_original_file_suppresses_redundant_searches(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        original = resource("file_descriptor", "fixture:file", title="Northlake web archive",
            url="https://northlake.example/download/collection.warc.gz", record_id="fixture:collection",
            file_name="collection.warc.gz")
        observe(f, fields={"temporalCoverage": "1996/2001"}, files=[original])
        report = plan_pending(f, ["ia", "zenodo"])
        assert report["planned"] == 0 and report["reasons"]["original_already_located"] == 1
        assert f.db.execute("SELECT count(*) FROM source_candidates WHERE kind='archive_index'").fetchone()[0] == 1


def test_late_unknown_file_uses_bound_context_for_inspection_without_requerying_sibling(tmp_path):
    from creeperman.source_intake import candidate_admission

    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        dated = resource("file_descriptor", "fixture:dated", title="Northlake web archive",
            url="https://northlake.example/dated.cdxj", record_id="fixture:collection", file_name="dated.cdxj")
        _, parent = observe(f, fields={"temporalCoverage": "1996/2001"}, files=[dated])
        assert plan_pending(f, ["ia", "crossref"])["planned"] == 0
        high = f.db.execute("SELECT max(seq) FROM source_probe_changes").fetchone()[0]
        unknown = resource("file_descriptor", "fixture:undated", title="Northlake web archive",
            url="https://northlake.example/undated.cdxj", record_id="fixture:collection", file_name="undated.cdxj",
            temporalCoverage="unknown")
        with f.db:
            f.observe(parent, "datacite", unknown, "late-file")
        candidate = f.db.execute("SELECT id FROM source_candidates WHERE url=?", (unknown["url"],)).fetchone()[0]
        decision = candidate_admission(f.db, candidate)
        assert decision["allowed"] and decision["action"] == "inspect"
        assert decision["target_years"] == []  # The own unknown scope still overrides parent coverage.
        assert f.db.execute("SELECT max(seq) FROM source_probe_changes").fetchone()[0] == high
        report = plan_pending(f, ["ia", "crossref"])
        assert report["planned"] == report["file_enrichment"]["catalogs_woken"] == 0
        assert queries(f) == []  # Inspecting actual content no longer needs another catalog lookup.
        assert plan_pending(f, ["ia", "crossref"])["considered"] == 0

        # A later dated witness resolves this file. Its older unknown witness
        # stays immutable but cannot keep the enrichment loop open.
        resolved = {**unknown, "temporalCoverage": "1997/1997"}
        observe(f, fields={"temporalCoverage": "1996/2001"}, files=[resolved], witness="resolved")
        resolved_permission = candidate_admission(f.db, candidate)
        assert resolved_permission["action"] == "consume" and resolved_permission["target_years"] == [1997]
        report = plan_pending(f, ["ia", "crossref"])
        assert report["planned"] == report["file_enrichment"]["catalogs_woken"] == 0
        assert plan_pending(f, ["ia", "crossref"])["considered"] == 0


@pytest.mark.parametrize("shared_unknown", [False, True])
def test_queued_enrichment_rechecks_current_file_scope_before_http(tmp_path, shared_unknown):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        file = resource("file_descriptor", "fixture:file", title="Northlake web archive",
            url="https://northlake.example/collection.cdxj", record_id="fixture:collection",
            file_name="collection.cdxj")
        observe(f, files=[file])
        if shared_unknown:
            sibling = {**file, "identity": "fixture:other-file", "record_id": "fixture:other",
                       "url": "https://northlake.example/other.cdxj", "file_name": "other.cdxj"}
            observe(f, identity="fixture:other", files=[sibling], witness="other")
        assert plan_pending(f, ["ia"])["planned"] == 1
        task = f.db.execute("SELECT id FROM tasks WHERE action='search'").fetchone()[0]

        # Resolve after planning, without running the planner again. The
        # actual request gate must notice even though discovery stays pending.
        observe(f, fields={"temporalCoverage": "1996/1998"}, files=[file], witness="dated")
        requests = []
        result = f.run(providers=["ia"], limit=1, interval=0,
            fetch=lambda url: (requests.append(url) or (200, {}, b'{"response":{"docs":[]}}')), summarize=False)
        assert len(requests) == result["attempted_this_run"] == int(shared_unknown)
        decision = f.review_catalog_task(task)
        assert decision["allowed"] is shared_unknown
        if not shared_unknown:
            assert decision["reason"] == "source_coverage_gap_resolved"
            # New real evidence may reopen the same unique operation. No
            # reset, new query spelling or repeated completed request is used.
            sibling = {**file, "identity": "fixture:later-file", "record_id": "fixture:later",
                       "url": "https://northlake.example/later.cdxj", "file_name": "later.cdxj"}
            observe(f, identity="fixture:later", files=[sibling], witness="later")
            reopened = plan_pending(f, ["ia"])
            assert reopened["planned"] == 0 and reopened["witnesses"] == 1
            from creeperman import catalog_relevance, source_retirement
            source_retirement.reconcile(f, catalog_relevance.evaluate_pending, limit=10)
            result = f.run(providers=["ia"], limit=1, interval=0,
                fetch=lambda url: (requests.append(url) or (200, {}, b'{"response":{"docs":[]}}')), summarize=False)
            assert result["attempted_this_run"] == len(requests) == 1


def test_repeated_metadata_restart_and_new_provider_do_not_repeat_searches(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as f:
        observe(f)
        assert plan_pending(f, ["ia"])["planned"] == 1
        assert plan_pending(f, ["ia"])["considered"] == 0
    with closing(Frontier(path)) as f:
        observe(f, witness="second")
        assert plan_pending(f, ["ia"])["planned"] == 0
        assert plan_pending(f, ["ia", "zenodo"])["planned"] == 1
        assert snapshot(f.db)["planned_queries"] == 2
        assert f.db.execute("SELECT count(*) FROM source_query_plan_witnesses").fetchone()[0] == 4


def test_manual_disposition_and_family_filter_remain_effective(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        observe(f)
        candidate = f.db.execute("SELECT id FROM source_candidates").fetchone()[0]
        assert plan_pending(f, ["ia"], families=["another-family"])["planned"] == 0
        source_candidates.set_disposition(f, candidate, "dismissed", "explicit fixture scope")
        assert plan_pending(f, ["ia"], families=["fixture-archives"])["planned"] == 0
        assert not queries(f)


def test_batch_window_drains_all_records_and_never_becomes_a_total_limit(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        for name in ("Northlake", "Westbridge", "Eastern Isles"):
            observe(f, identity=name, title=name + " web archive", witness=name)
        results = [plan_pending(f, ["ia"], limit=1) for _ in range(3)]
        assert [r["more"] for r in results] == [True, True, False]
        assert sum(r["planned"] for r in results) == 3
        assert plan_pending(f, ["ia"], limit=1)["considered"] == 0


def test_queries_use_observed_name_without_guessing_entities_or_truncating():
    assert named_subject({"title": "Historical web archive 1996–2001"}) is None
    assert named_subject({"title": "  Northlake &amp; <b>Westbridge</b> web archive "}) == "Northlake & Westbridge web archive"
    assert query_for("datacite", 'Northlake "Blue" archive') == 'titles.title:"Northlake \\"Blue\\" archive"'
    assert query_for("ia", "x" * 600) is None


def test_watch_executes_generated_query_through_existing_pause_and_request_receipt(tmp_path):
    from creeperman.source_watch import tick
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        observe(f)
        fetched = []
        def fetch(url):
            fetched.append(url)
            return 200, {}, b'{"response":{"docs":[]}}'
        options = dict(interval=0, refresh=timedelta(days=1), scan_limit=100, fetch=fetch)
        paused = tick(f, {}, ["ia"], daily_budget=0, **options)
        assert paused["query_planning"]["planned"] == 1
        assert paused["attempted"] == 0 and paused["idle_reason"] == "paused" and fetched == []
        resumed = tick(f, {}, ["ia"], daily_budget=1, **options)
        assert resumed["attempted"] == resumed["parsed_responses"] == 1
        assert len(fetched) == 1 and "title%3A%22Northlake" in fetched[0]
        assert f.db.execute("SELECT count(*) FROM discovery_cost_events WHERE stage='discover'").fetchone()[0] == 1
        assert tick(f, {}, ["ia"], daily_budget=1, **options)["attempted"] == 0
