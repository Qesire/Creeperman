"""Exact historical coverage constrains acquisition without closing families."""
from contextlib import closing
from copy import deepcopy
import hashlib
import sqlite3
from types import SimpleNamespace

import pytest

from creeperman import source_intake, source_queue_relevance, source_research_assets
from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_identity import acquisition_identity
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task


URL = "https://archive.org/download/fixture-edition/volume.iso"
SHA = "1" * 64
SIZE = 2048


def manifest(*, url=URL, sha=SHA, size=SIZE, disposition="resume_retained_inventory"):
    return {"schema": source_research_assets.SCHEMA, "assets": [{
        "id": "fixture-partial-edition", "family": "fixture-historical-media",
        "status": "resume_retained_inventory", "citations": ["audit/fixture-receipt.json"],
        "operations": [{"kind": "retained_inventory", "status": "resume_retained_inventory",
            "operator": "fixture-selected-members-v1", "scope": "unconsumed-members-only",
            "url": url, "acquisition_bindings": [{
                "scope": "whole-object-acquisition", "source_url": url,
                "checksums": {"sha256": sha}, "expected_bytes": size,
                "disposition": disposition, "whole_version_closed": False,
                "completed_scope": "Two selected HTML members only",
                "inventory_gap": "Restore the exact consumed member manifest before selecting remaining members.",
                "citations": ["audit/fixture-receipt.json"],
            }]}]}]}


def task(url=URL, *, sha=SHA, size=SIZE, fmt="iso9660", **extra):
    checksums = {"sha256": sha} if sha else {}
    return target_task({"source_id": "fixture-edition", "source_url": url,
        "origin_family": "fixture-historical-media", "format": fmt,
        "checksums": checksums, "expected_bytes": size,
        "acquisition_key": acquisition_identity(url, size, checksums, {}), **extra})


def test_old_queued_jobs_and_same_content_mirrors_cannot_be_claimed_as_new_editions(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        original, _ = queue.enqueue(task())
        mirror, _ = queue.enqueue(task("https://mirror.example.org/other-name.iso"))
        new_version, _ = queue.enqueue(task(sha="2" * 64))
        other_member, _ = queue.enqueue(task(
            "https://archive.org/download/fixture-edition/volume.iso/WEB/UNREAD.HTM", sha="3" * 64, fmt="html"))
        stored = {row["id"]: row["task"] for row in queue.db.execute("SELECT id,task FROM source_jobs")}
        source_research_assets.install(frontier, manifest())
        result = queue.claim("fixture", 8, ["iso9660", "html"], "after-history-restore")
        assert {item["id"] for item in result["items"]} == {new_version, other_member}
        states = dict(queue.db.execute("SELECT id,state FROM source_jobs"))
        assert states[original] == states[mirror] == "relevance_blocked"
        assert {row["id"]: row["task"] for row in queue.db.execute("SELECT id,task FROM source_jobs")} == stored
        decision = queue.admission(task())
        assert decision["action"] == "resume_retained_inventory"
        assert decision["basis"]["completed_scope"] == "Two selected HTML members only"
        assert decision["basis"]["whole_version_closed"] is False


def test_direct_enqueue_cannot_bypass_history_with_a_scope_label_or_unknown_version(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest())
        for item in (task(), task(sha=None), task(research_scope="unread-members", members=["WEB/UNREAD.HTM"])):
            with pytest.raises(ValueError, match="historical_member_inventory_required"):
                queue.enqueue(item)
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
        decision = queue.admission(task(sha=None))
        assert decision["basis"]["identity_match"] == "exact_url_version_unverified"
        # Same catalog/family, a different original: no item-wide closure.
        assert queue.enqueue(task(URL.replace("volume.iso", "second-volume.iso"), sha="2" * 64))[1]


def test_candidate_feed_preserves_the_pending_candidate_and_reports_the_inventory_gap(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        source_research_assets.install(frontier, manifest())
        raw = canonical({"url": URL, "declared_sha256": SHA, "size": SIZE,
            "format": "iso9660", "description": "Historical web directory edition",
            "temporalCoverage": "1996/2001", "metadata_locator": "fixture:original-descriptor"})
        with frontier.db:
            frontier.import_document_bytes(raw, "file-descriptors", "https://catalog.example.org/files", "fixture-historical-media")
        result = source_intake.pending_sources(frontier)
        assert result["tasks"] == []
        blocker, = result["blocked"]
        assert blocker["reasons"] == ["historical_member_inventory_required"]
        assert blocker["relevance"]["basis"]["inventory_gap"]
        assert frontier.db.execute("SELECT state FROM source_candidates WHERE url=?", (URL,)).fetchone()[0] == "pending"
        assert queue.intake()["enqueued"] == 0
        assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 1


def test_retained_original_admission_and_manifest_change_recheck_share_the_guard(tmp_path):
    path = tmp_path / "source.sqlite"
    url = "https://data.example.org/1998-directory.html"
    raw = b'<a href="http://example.org/">Example</a>'
    sha = hashlib.sha256(raw).hexdigest()
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", url, "fixture-historical-media", role="original",
                role_basis="synthetic original", source_scope={"source_semantics": task(url)["source_semantics"]})
        assert queue.intake()["enqueued"] == 1
        source_research_assets.install(frontier, manifest(url=url, sha=sha, size=len(raw), disposition="reuse_completed_operation"))
        result = queue.intake()
        assert result["relevance_recheck"]["checked"] >= 1
        assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "relevance_blocked"
        decision = queue.admission(task(url, sha=sha, size=len(raw), fmt="html", acquisition="retained",
            source_document_id=document, input={"sha256": sha, "bytes": len(raw)}))
        assert decision["reason"] == "historical_operation_scope_complete"
        assert queue.claim("fixture", 1, ["html"], "retained-history")["items"] == []


def test_relevance_replay_yields_writer_and_keeps_remaining_jobs(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        jobs = [queue.enqueue(task(URL.replace("volume", f"volume-{i}"), sha=hex(i + 1)[2:] * 64))[0]
                for i in range(2)]
        with queue.db:
            queue.db.executemany("INSERT OR IGNORE INTO source_relevance_rechecks VALUES(?)",
                                 ((job,) for job in jobs))
        ticks = iter((0.0, 0.06, 0.1, 0.2))
        pauses = []
        with closing(sqlite3.connect(tmp_path / "queue.sqlite3", timeout=0)) as peer:
            def check_peer_writer(delay):
                peer.execute("BEGIN IMMEDIATE")
                assert peer.execute("SELECT count(*) FROM source_relevance_rechecks").fetchone()[0] == 1
                peer.rollback()
                pauses.append(delay)

            monkeypatch.setattr(source_queue_relevance, "time",
                                SimpleNamespace(monotonic=lambda: next(ticks), sleep=check_peer_writer))
            assert queue.intake()["relevance_recheck"] == {"checked": 2, "more": False}
        assert len(pauses) == 1
        assert {row[0] for row in queue.db.execute("SELECT state FROM source_jobs")} == {"queued"}


def test_removing_metadata_authority_keeps_past_receipts_but_never_closes_sibling_scopes(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        history = manifest()
        source_research_assets.install(frontier, history)
        source_research_assets.install(frontier, {"schema": source_research_assets.SCHEMA, "assets": []})
        assert source_research_assets.historical_operation_disposition(task(), frontier.db)["action"] == "resume_retained_inventory"
        assert source_research_assets.historical_operation_disposition(task(sha="2" * 64), frontier.db) is None
        assert source_research_assets.historical_operation_disposition(task(URL + "/UNREAD.HTM", sha="3" * 64), frontier.db) is None
        # An unbound collection key / prose coverage never authorizes matching
        # every file in an item, even if its human-readable family matches.
        other = deepcopy(history)
        other["assets"][0]["id"] = "unbound-fixture-edition"
        other["assets"][0]["operations"][0].pop("acquisition_bindings")
        other["assets"][0]["operations"][0]["url"] = "https://archive.org/details/fixture-other-edition"
        source_research_assets.install(frontier, other)
        assert source_research_assets.historical_operation_disposition(
            task("https://archive.org/download/fixture-other-edition/volume.iso", sha="4" * 64), frontier.db) is None


def test_cached_historical_binding_uses_current_operation_and_isolates_reply(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        source_research_assets.install(frontier, manifest())
        decide = source_research_assets.historical_operation_disposition
        original = decide(task(), frontier.db)
        original["basis"]["source_binding"]["checksums"].clear()
        assert decide(task(), frontier.db)["basis"]["source_binding"]["checksums"]
        source_research_assets.install(frontier, manifest(disposition="reuse_completed_operation"))
        assert decide(task(), frontier.db)["reason"] == "historical_operation_scope_complete"
