"""IA temporal metadata reaches intake without assigning website evidence years."""
from contextlib import closing
from copy import deepcopy
import json

import pytest

from creeperman import source_candidates, source_frontier, source_intake
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from test_source_delivery_contract import commit_cdx


def payload(identifier="temporal-fixture", *, coverage=None, files=None, **metadata):
    return {"metadata": {"identifier": identifier, "title": "Historical web archive",
                         **({"temporalCoverage": coverage} if coverage is not None else {}), **metadata},
            "files": files or [{"name": "captures.cdxj"}]}


def acquire_metadata(frontier, documents):
    frontier.init({"schema": "source-frontier-v1", "seeds": [
        {"family": "synthetic-ia-temporal", "provider": "ia", "action": "detail", "key": identifier}
        for identifier in documents]})
    frontier.run(providers=["ia"], limit=len(documents), interval=0,
                 fetch=lambda url: (200, {}, canonical(documents[url.rsplit("/", 1)[-1]])),
                 sleeper=lambda _: None)


@pytest.mark.parametrize("filename", ["captures.cdx", "captures.warc.gz", "directory.iso",
                                      "directory.pdf", "directory.csv"])
def test_explicit_ia_catalog_coverage_is_bound_to_its_file(tmp_path, filename):
    raw = payload(coverage="1996/2001", date="2026-12-06", files=[{"name": filename}])
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        acquire_metadata(frontier, {"temporal-fixture": raw})
        task, = source_intake.pending_sources(frontier)["tasks"]
        semantics = task["source_semantics"]
        assert semantics["selection_basis"] == "catalog" and semantics["core_years"] == list(range(1996, 2002))
        assert not semantics["historical_year_verified"]
        assert task["record_id"] == "temporal-fixture"
        assert task["source_url"].endswith("/" + filename)


@pytest.mark.parametrize("metadata", [{"date": "1996"}, {"year": "1996"}, {"coverage": "1996/2001"}])
def test_publication_year_and_generic_coverage_do_not_authorize_download(tmp_path, metadata):
    raw = payload()
    raw["metadata"].update(metadata)
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        acquire_metadata(frontier, {"temporal-fixture": raw})
        result = source_intake.pending_sources(frontier)
        assert not result["tasks"]
        assert result["blocked"][0]["reasons"] == ["target_coverage_unknown"]


@pytest.mark.parametrize("own,reason", [("2018/2019", "outside_target_years"),
                                       ("unknown", "target_coverage_unknown")])
def test_file_coverage_supersedes_parent_target_range(tmp_path, own, reason):
    raw = payload(coverage="1996/2001", files=[{"name": "captures.cdxj", "temporalCoverage": own}])
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        acquire_metadata(frontier, {"temporal-fixture": raw})
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE kind='archive_index'").fetchone()[0]
        # Known outside coverage can already defer the discovery candidate.
        with frontier.db:
            frontier.db.execute("UPDATE source_candidates SET state='pending' WHERE id=?", (candidate,))
        decision = source_intake.candidate_admission(frontier.db, candidate)
        assert not decision["allowed"] and decision["reason"] == reason


def test_retained_ia_upgrade_adds_witnesses_wakes_intake_and_preserves_completed_job(tmp_path, monkeypatch):
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    documents = {
        "unknown": payload("unknown", coverage="1996/1996", files=[
            {"name": "captures.cdxj"}, {"name": "later.cdxj", "temporalCoverage": "2018/2019"}]),
        "completed": payload("completed", coverage="1996/1996", title="Internet directory edition 1996"),
    }
    current = source_frontier.parsed

    def previous_adapter(task, data):
        old = deepcopy(data)
        old["metadata"].pop("temporalCoverage", None)
        for file in old["files"]:
            file.pop("temporalCoverage", None)
        return current(task, old)

    with monkeypatch.context() as legacy:
        legacy.setattr(source_frontier, "parsed", previous_adapter)
        with closing(Frontier(source)) as frontier, closing(SourceQueue(state, source)) as queue:
            acquire_metadata(frontier, documents)
            first = queue.intake()
            assert first["enqueued"] == 1 and first["blocked"] == 2
            completed, = queue.claim("synthetic-worker", 1, ["cdxj"], "complete-existing")["items"]
            assert completed["task"]["record_id"] == "completed"
            commit_cdx(queue, completed, tmp_path / "synthetic-original.cdxj")
            before_job = tuple(queue.db.execute(
                "SELECT id,task,state,attempts,manifest FROM source_jobs WHERE id=?", (completed["id"],)).fetchone())
            before_attempts = [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")]
            before_observations = {(row[0], row[1], row[2]): row[3] for row in frontier.db.execute(
                "SELECT parent,resource_id,locator,body FROM observations")}
            before_bodies = [tuple(row) for row in frontier.db.execute("SELECT * FROM bodies")]
            with frontier.db:
                frontier.db.execute("DELETE FROM settings WHERE key=?", (source_candidates.SEMANTICS_CURSOR,))

    with closing(Frontier(source)) as frontier, closing(SourceQueue(state, source)) as queue:
        while not source_candidates.refresh_semantics(frontier, limit=1)["complete"]:
            pass
        assert source_candidates.refresh_semantics(frontier)["scanned"] == 0
        after_observations = {(row[0], row[1], row[2]): row[3] for row in frontier.db.execute(
            "SELECT parent,resource_id,locator,body FROM observations")}
        assert all(after_observations[key] == body for key, body in before_observations.items())
        new = [json.loads(body) for key, body in after_observations.items() if key not in before_observations]
        assert len(new) == 3 and all(row["metadata_extractor"] == source_candidates.IA_TEMPORAL_REVISION for row in new)
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")] == before_attempts
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM bodies")] == before_bodies
        refreshed = queue.intake()
        assert refreshed["changed_candidates"] == 3 and refreshed["enqueued"] == refreshed["blocked"] == 1
        assert tuple(queue.db.execute("SELECT id,task,state,attempts,manifest FROM source_jobs WHERE id=?",
                                     (completed["id"],)).fetchone()) == before_job
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "after-upgrade")["items"]
        assert item["task"]["source_url"].endswith("/unknown/captures.cdxj")
        assert item["admission"]["target_years"] == [1996]
        assert queue.intake()["changed_candidates"] == 0
