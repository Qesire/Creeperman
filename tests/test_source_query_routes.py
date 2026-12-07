"""Exact observed platform details precede peer queries; all HTTP is mocked."""
from contextlib import closing
import json

import pytest

from creeperman.source_frontier import Frontier, digest, spec
from creeperman.source_query_planner import plan_pending


LANDING = "https://zenodo.org/records/42"


def observed_platform(frontier):
    record = {"@context": "https://schema.org", "@type": "Dataset", "@id": "#dataset",
              "name": "Northlake web archive", "url": LANDING}
    with frontier.db:
        return frontier.import_document_bytes(
            ("<script type='application/ld+json'>" + json.dumps(record) + "</script>").encode(),
            "html", "https://university.example.org/collections/northlake", "fixture-archives")


def complete(frontier, record_id=42, *, files=(), coverage=None):
    payload = {"id": record_id, "metadata": {"title": "Northlake web archive", "resource_type": {"type": "dataset"}},
               "files": list(files)}
    if coverage is not None:
        payload["metadata"]["temporal_coverage"] = coverage
    return frontier.run(providers=["zenodo"], limit=1, interval=0,
                        fetch=lambda _: (200, {}, json.dumps(payload).encode()), summarize=False)


def searches(frontier):
    return frontier.db.execute("SELECT provider,spec FROM tasks WHERE action='search'").fetchall()


def test_observed_pending_detail_is_not_duplicated_by_search_and_survives_restart(tmp_path):
    path = tmp_path / "source.db"
    with closing(Frontier(path)) as f:
        observed_platform(f)
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0 and report["reasons"]["detail_route_pending"] == 1
        assert not searches(f)
        assert f.db.execute("SELECT count(*) FROM source_query_detail_dependencies").fetchone()[0] == 1
    with closing(Frontier(path)) as f:
        statements = []
        f.db.set_trace_callback(statements.append)
        assert plan_pending(f, ["ia"])["considered"] == 0
        f.db.set_trace_callback(None)
        assert not any("FROM tasks" in statement for statement in statements)
        assert complete(f)["parsed_this_run"] == 1
        resumed = plan_pending(f, ["ia"])
        assert resumed["planned"] == 1
        assert len(searches(f)) == 1
        assert plan_pending(f, ["ia"])["considered"] == 0


@pytest.mark.parametrize("completed_before_first_plan", [False, True])
def test_file_located_by_exact_detail_suppresses_local_metadata_gap(tmp_path, completed_before_first_plan):
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        if not completed_before_first_plan:
            assert plan_pending(f, ["ia"])["planned"] == 0
        assert complete(f, coverage="1996/2001", files=[{"key": "captures.warc.gz", "size": 64,
                                  "links": {"self": "https://zenodo.org/records/42/files/captures.warc.gz"}}])["parsed_this_run"] == 1
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0 and report["reasons"]["original_already_located"] >= 1
        assert not searches(f)


def test_failed_detail_wakes_candidate_without_new_metadata_observation(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        plan_pending(f, ["ia"])
        before = f.db.execute("SELECT count(*) FROM observations").fetchone()[0]
        f.run(providers=["zenodo"], limit=1, interval=0, fetch=lambda _: (404, {}, b"missing"), summarize=False)
        assert f.db.execute("SELECT count(*) FROM observations").fetchone()[0] == before
        assert plan_pending(f, ["ia"])["planned"] == 1
        assert plan_pending(f, ["ia"])["planned"] == 0


def test_observed_redirect_waits_for_its_precise_successor_then_wakes(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        plan_pending(f, ["ia"])
        f.run(providers=["zenodo"], limit=1, interval=0,
              fetch=lambda _: (302, {"location": "https://zenodo.org/api/records/43"}, b""), summarize=False)
        report = plan_pending(f, ["ia"])
        assert report["planned"] == 0 and report["reasons"]["detail_route_pending"] == 1
        assert f.db.execute("SELECT count(*) FROM source_query_detail_dependencies").fetchone()[0] == 2
        complete(f, 43)
        assert plan_pending(f, ["ia"])["planned"] == 1


def test_explicitly_unselected_detail_provider_does_not_stall_selected_peer_queries(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        assert plan_pending(f, ["ia"], detail_providers=[])["planned"] == 1
        assert f.db.execute("SELECT state FROM tasks WHERE id=?", (digest(spec("zenodo", "detail", "42")),)).fetchone()[0] == "queued"


def test_manual_withdrawal_while_waiting_stays_closed_on_detail_failure(tmp_path):
    from creeperman.source_candidates import set_disposition
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        plan_pending(f, ["ia"])
        candidate = f.db.execute("SELECT id FROM source_candidates WHERE url=?", (LANDING,)).fetchone()[0]
        set_disposition(f, candidate, "dismissed", "operator closed this scope")
        f.run(providers=["zenodo"], limit=1, interval=0, fetch=lambda _: (404, {}, b"missing"), summarize=False)
        assert plan_pending(f, ["ia"])["planned"] == 0
        assert not searches(f)


def test_successful_exact_retry_files_prevent_later_peer_queries(tmp_path):
    with closing(Frontier(tmp_path / "source.db")) as f:
        observed_platform(f)
        assert plan_pending(f, ["ia"])["planned"] == 0
        f.run(providers=["zenodo"], limit=1, interval=0,
              fetch=lambda _: (503, {"retry-after": "0"}, b"temporarily unavailable"), summarize=False)
        original = digest(spec("zenodo", "detail", "42"))
        assert f.recover_retries() == 1
        retry = f.db.execute("SELECT scheduled_task FROM catalog_retries WHERE task_id=?", (original,)).fetchone()[0]
        assert retry and retry != original
        assert complete(f, coverage="1996/2001", files=[{"key": "captures.warc.gz", "size": 64,
                                  "links": {"self": "https://zenodo.org/records/42/files/captures.warc.gz"}}])["parsed_this_run"] == 1
        report = plan_pending(f, ["ia", "datacite"])
        assert report["planned"] == 0 and report["reasons"]["original_already_located"] >= 1
        assert not searches(f)
        assert f.db.execute("SELECT 1 FROM source_query_detail_dependencies WHERE task_id=?", (retry,)).fetchone()


@pytest.mark.parametrize("title", ["Northlake web archive", "Historical web archive"])
def test_unknown_files_use_detail_or_content_inspection_without_peer_search(tmp_path, title):
    with closing(Frontier(tmp_path / "source.db")) as f:
        f.init({"schema": "source-frontier-v1", "seeds": [{"provider": "zenodo", "action": "search",
                "key": "Northlake web archive", "family": "fixture-archives"}]})
        files = [{"key": name, "size": 64, "links": {"self": "https://zenodo.org/records/42/files/" + name}}
                 for name in ("captures.cdxj", "captures.warc.gz")]
        payload = {"hits": {"hits": [{"id": 42, "metadata": {"title": title,
            "resource_type": {"type": "dataset"}}, "files": files}]}}
        f.run(providers=["zenodo"], limit=1, interval=0,
              fetch=lambda _: (200, {}, json.dumps(payload).encode()), summarize=False)
        before = len(searches(f))
        planned = plan_pending(f, ["zenodo", "ia", "crossref"])
        if title == "Historical web archive":
            # The bound historical-original prior now lets the consumer read
            # native records; another catalog request is not a prerequisite.
            from creeperman.source_intake import pending_sources, candidate_admission
            assert planned["planned"] == 0 and planned["reasons"]["original_already_located"] == 1
            tasks = pending_sources(f)["tasks"]
            assert len(tasks) == 2
            assert all(candidate_admission(f.db, task["candidate_id"])["action"] == "inspect" for task in tasks)
            assert not f.db.execute("SELECT 1 FROM tasks WHERE action='detail'").fetchone()
            assert len(searches(f)) == before
            return
        assert planned["planned"] == 0 and planned["reasons"]["detail_route_pending"] == 1
        assert len(searches(f)) == before
        detail, = f.db.execute("SELECT provider,spec FROM tasks WHERE action='detail'").fetchall()
        assert (detail["provider"], json.loads(detail["spec"])["key"]) == ("zenodo", "42")
        assert plan_pending(f, ["zenodo", "ia", "crossref"])["considered"] == 0
        assert complete(f, files=files, coverage="1996/2001")["parsed_this_run"] == 1
        report = plan_pending(f, ["zenodo", "ia", "crossref"])
        assert report["planned"] == report["file_enrichment"]["catalogs_woken"] == 0
        assert len(searches(f)) == before
