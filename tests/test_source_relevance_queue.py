"""Acquisition gates against real isolated SQLite ledgers, never production."""
from contextlib import closing
import hashlib
import json

import pytest

from creeperman import source_cache, source_candidates, source_intake, source_queue_groups
from creeperman.core import canonical
from creeperman.source_execution import SCHEMA
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_queue import CDX, delivery
from test_source_hub import serving, request, claim


def manual(url="https://archive.example.org/history.cdxj", **fields):
    return {"source_id": "synthetic-original", "source_url": url,
            "origin_family": "synthetic-relevance", "format": "cdxj", **fields}


def scope(url, coverage="1996/2001"):
    return {"source_semantics": target_task({"source_url": url}, coverage=coverage)["source_semantics"]}


def legacy_job(queue, descriptor, *, state="queued", attempts=0):
    """Construct the pre-gate persisted queue format without bypassing a new API."""
    task = {"schema": SCHEMA, "acquisition": "remote", **descriptor}
    key = [task["source_url"], None if task.get("input") else task.get("acquisition_key") or task.get("version"),
           task["format"], task.get("input")]
    identity = hashlib.sha256(canonical(key)).hexdigest()
    with queue.db:
        queue.db.execute("""INSERT INTO source_jobs(id,task,priority,state,created,available,attempts)
            VALUES(?,?,?,?,?,?,?)""", (identity, canonical(task).decode(), task.get("priority", 0), state,
                                       queue.clock(), queue.clock(), attempts))
        source_queue_groups.register(queue.db, identity, task, source_queue_groups.describe(task))
        source_cache.bind_task_input(queue.db, identity, task)
    return identity, task


def candidate_task(frontier):
    candidate = frontier.db.execute("SELECT * FROM source_candidates ORDER BY id LIMIT 1").fetchone()
    witness = frontier.db.execute(source_candidates.WITNESSES + " WHERE w.candidate_id=? ORDER BY w.parent LIMIT 1",
                                  (candidate["id"],)).fetchone()
    return source_intake._task(frontier.db, candidate, witness)


@pytest.mark.parametrize("change,reason", [
    ({}, "original_purpose_unresolved"),
    ({"source_role": "original"}, "source_scope_missing"),
    ({"source_role": "original", "source_semantics": {"state": "overlap", "core_years": [1999]}}, "source_scope_unbound"),
    ({"source_role": "finding_aid"}, "finding_aid_not_original"),
])
def test_manual_task_cannot_bypass_relevance_by_omitting_candidate(tmp_path, change, reason):
    with closing(SourceQueue(tmp_path)) as queue:
        with pytest.raises(ValueError, match=reason):
            queue.enqueue(manual(**change))
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
        assert queue.claim("worker", 1, ["cdxj"], "empty")["items"] == []


def test_explicit_outside_scope_is_rejected_before_any_new_job(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        with pytest.raises(ValueError, match="outside_target_years"):
            queue.enqueue(target_task(manual(), coverage="2018/2020"))
        assert not queue.db.execute("SELECT 1 FROM source_leases").fetchone()


def test_document_binding_without_source_database_cannot_fall_back_to_manual_scope(tmp_path):
    descriptor = target_task(manual(source_document_id="known-discovery-document"))
    with closing(SourceQueue(tmp_path)) as queue:
        with pytest.raises(ValueError, match="document_metadata_unavailable"):
            queue.enqueue(descriptor)
        identity, original = legacy_job(queue, descriptor)
        assert queue.claim("worker", 1, ["cdxj"], "legacy")["items"] == []
        assert queue.summary()["relevance"]["blocked_by_reason"] == {"document_metadata_unavailable": 1}
        assert json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]) == original


@pytest.mark.parametrize("changed", ["checksums", "input", "expected_bytes", "version", "acquisition_qualifiers"])
def test_candidate_id_cannot_lend_its_scope_to_a_conflicting_original_version(tmp_path, changed):
    source = tmp_path / "source.sqlite"
    digest = hashlib.sha256(CDX).hexdigest()
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": manual()["source_url"], "temporalCoverage": "1999",
                "declared_sha256": digest, "size": len(CDX), "version": "edition-a"}),
                "file-descriptors", "https://publisher.example.org/edition", "synthetic-archive")
        descriptor = candidate_task(frontier)
        descriptor[changed] = {
            "checksums": {"sha256": "b" * 64},
            "input": {"sha256": "b" * 64, "bytes": len(CDX)},
            "expected_bytes": len(CDX) + 1,
            "version": "different-explicit-edition",
            "acquisition_qualifiers": {"version": "edition-b"},
        }[changed]
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            with pytest.raises(ValueError, match="candidate_version_binding_conflict"):
                queue.enqueue(descriptor)
            identity, original = legacy_job(queue, descriptor, attempts=1)
            assert queue.claim("worker", 1, ["cdxj"], "legacy")["items"] == []
            assert json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]) == original


def test_metadata_enrichment_and_changed_parser_do_not_create_a_version_conflict(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": manual()["source_url"], "temporalCoverage": "1999",
                "declared_sha256": hashlib.sha256(CDX).hexdigest(), "size": len(CDX), "version": "edition-a"}),
                "file-descriptors", "https://publisher.example.org/edition", "synthetic-archive")
        old = candidate_task(frontier)
        old.update(expected_bytes=None, checksums={}, format="text", acquisition_key="opaque-pre-upgrade-key")
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            identity, original = legacy_job(queue, old, attempts=1)
            item, = queue.claim("worker", 1, ["text"], "compatible")["items"]
            assert item["id"] == identity and item["task"] == original and item["admission"]["allowed"]


def test_discovery_html_is_not_a_consumer_and_later_explicit_original_scope_reopens(tmp_path):
    source, url = tmp_path / "source.sqlite", "https://institution.example.org/contact"
    raw = b'<title>Contact</title><a href="https://institution.example.org/privacy">Privacy</a>'
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", url, "iipc-finding-aids")
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            first = queue.intake()
            assert first["enqueued"] == 0
            assert first["document_blockers_by_reason"] == {"finding_aid_not_original": 1}
            assert not queue.db.execute("SELECT 1 FROM source_jobs").fetchone()
            forged = target_task(manual(url, format="html", source_document_id=document))
            assert queue.admission(forged)["reason"] == "finding_aid_not_original"
            # This explicit fixture correction represents new object-specific
            # evidence. Neither the family label nor the saved HTML supplies it.
            with frontier.db:
                frontier.record_document_role(document, "original", "synthetic historical directory scope", scope=scope(url))
            assert queue.intake()["retained"] == 1
            item, = queue.claim("worker", 1, ["html"], "after-scope")["items"]
            assert item["task"]["source_document_id"] == document and item["admission"]["allowed"]
            assert queue.intake()["enqueued"] == 0
            assert frontier.db.execute("SELECT count(*) FROM bodies").fetchone()[0] == 1


def test_candidate_scope_can_reuse_same_bytes_first_found_as_a_page(tmp_path):
    source, url = tmp_path / "source.sqlite", "https://archive.example.org/edition.html"
    raw = b'<a href="http://old.example.org/">Directory entry</a>'
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", url, "iipc-finding-aids")
            frontier.import_document_bytes(canonical({"url": url, "format": "html", "source_role": "original",
                "temporalCoverage": "1999", "description": "Historical web directory edition"}),
                "file-descriptors", "https://publisher.example.org/edition-metadata", "synthetic-directory")
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            assert queue.intake()["retained"] == 1
            item, = queue.claim("worker", 1, ["html"], "reused")["items"]
            assert item["task"]["candidate_id"] and item["task"]["source_document_id"] == document
            assert item["admission"]["allowed"]
            assert frontier.db.execute("SELECT role FROM source_document_roles WHERE document_id=?", (document,)).fetchone()[0] == "finding_aid"


def test_legacy_pending_candidate_rechecks_its_real_witness_not_cached_scope(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": manual()["source_url"], "temporalCoverage": "2018/2019"}),
                "file-descriptors", "https://publisher.example.org/files", "synthetic-archive")
            # A pre-upgrade pending disposition must not defeat current metadata.
            frontier.db.execute("UPDATE source_candidates SET state='pending',reason=NULL")
        stale = candidate_task(frontier)
        stale["source_semantics"] = scope(stale["source_url"])["source_semantics"]
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            identity, original = legacy_job(queue, stale)
            assert queue.claim("worker", 1, ["cdxj"], "old-pending")["items"] == []
            row = queue.db.execute("SELECT state,task,attempts FROM source_jobs WHERE id=?", (identity,)).fetchone()
            assert row["state"] == "relevance_blocked" and json.loads(row["task"]) == original and row["attempts"] == 0
            assert queue.summary()["relevance"]["blocked_by_reason"] == {"outside_target_years": 1}
            assert frontier.db.execute("SELECT state FROM source_candidates").fetchone()[0] == "pending"


def test_new_metadata_reopens_blocked_legacy_job_without_rewriting_attempted_task(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": manual()["source_url"]}),
                "file-descriptors", "https://publisher.example.org/old", "synthetic-archive")
        with closing(SourceQueue(tmp_path / "queue", source)) as queue:
            identity, original = legacy_job(queue, candidate_task(frontier), attempts=1)
            assert queue.claim("worker", 1, ["cdxj"], "before")["items"] == []
            assert queue.summary()["relevance"]["blocked_jobs"] == 1
            with frontier.db:
                frontier.import_document_bytes(canonical({"url": manual()["source_url"], "temporalCoverage": "1996/2001"}),
                    "file-descriptors", "https://publisher.example.org/new", "synthetic-archive")
            assert queue.intake()["enqueued"] == 0
            assert queue.summary()["relevance"]["blocked_jobs"] == 0
            item, = queue.claim("worker", 1, ["cdxj"], "after")["items"]
            assert item["id"] == identity and item["task"] == original and item["admission"]["allowed"]
            manifest, cache, _ = delivery(queue, item, "worker")
            assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"


def test_explicit_scope_supplement_preserves_attempted_manual_task_identity(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        identity, original = legacy_job(queue, manual(), attempts=1)
        assert queue.claim("worker", 1, ["cdxj"], "before")["items"] == []
        assert queue.enqueue(target_task(manual())) == (identity, False)
        item, = queue.claim("worker", 1, ["cdxj"], "after")["items"]
        assert item["task"] == original and item["admission"]["allowed"]
        assert queue.db.execute("SELECT count(*) FROM source_job_witnesses").fetchone()[0] == 1


def test_upgrade_revalidation_is_batched_and_idle_does_not_rescan_history(tmp_path, monkeypatch):
    from creeperman import source_queue_relevance
    with closing(SourceQueue(tmp_path)) as queue:
        for index in range(513):
            legacy_job(queue, manual(f"https://archive.example.org/{index}.cdxj"))
        with queue.db:
            queue.db.execute("DELETE FROM creeperman_schema_versions WHERE name='source-queue-relevance'")
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.intake()["relevance_recheck"] == {"checked": 512, "more": True}
        assert queue.intake()["relevance_recheck"] == {"checked": 1, "more": False}
        assert queue.summary()["relevance"]["blocked_jobs"] == 513
        monkeypatch.setattr(source_queue_relevance, "evaluate", lambda *args, **kwargs: pytest.fail("idle re-evaluated history"))
        assert queue.intake()["relevance_recheck"] == {"checked": 0, "more": False}


def test_active_lease_blocks_new_http_but_preserves_completion_and_pull_identity(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": manual()["source_url"], "temporalCoverage": "1996/2001"}),
                "file-descriptors", "https://publisher.example.org/files", "synthetic-archive")
        with serving(tmp_path, source) as server:
            with server.queue() as queue:
                queue.intake()
            item, = claim(server)
            with server.queue() as queue:
                manifest, cache, _ = delivery(queue, item, "aws-fixture")
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET state='deferred',reason='fixture: corrected scope'")
            replay, = claim(server)
            assert replay["token"] == item["token"] and replay["task"] == item["task"]
            code, _, body = request(server, "POST", "/v1/admission", {"worker": "aws-fixture", "token": item["token"]})
            assert code == 200 and json.loads(body)["allowed"] is False
            code, _, body = request(server, "POST", "/v1/permit", {"worker": "aws-fixture", "token": item["token"],
                "url": item["task"]["source_url"], "request_id": "must-not-fetch"})
            assert code == 400 and "source acquisition blocked" in json.loads(body)["error"]
            with server.queue() as queue:
                assert queue.renew("aws-fixture", [item["token"]])["items"][0]["status"] == "renewed"
                assert queue.complete("aws-fixture", item["token"], manifest, cache)["status"] == "committed"
                before = tuple(queue.db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (item["id"],)).fetchone())
                queue.intake()
                assert queue.complete("aws-fixture", item["token"], manifest, cache)["status"] == "duplicate"
                assert tuple(queue.db.execute("SELECT task,manifest FROM source_jobs WHERE id=?", (item["id"],)).fetchone()) == before


def test_retained_object_revalidates_document_scope_without_revoking_lease(tmp_path):
    source, url = tmp_path / "source.sqlite", "https://archive.example.org/original.html"
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(b"<p>Historical directory fixture</p>", "html", url,
                "synthetic-directory", role="original", source_scope=scope(url))
        with serving(tmp_path, source) as server:
            with server.queue() as queue:
                queue.intake()
            item, = claim(server, formats=["html"])
            with frontier.db:
                frontier.record_document_role(document, "finding_aid", "fixture: corrected document purpose")
            code, _, body = request(server, "GET", "/v1/objects/" + item["task"]["input"]["sha256"],
                headers={"X-Worker-ID": "aws-fixture", "X-Lease-Token": item["token"]})
            assert code == 400 and "finding_aid_not_original" in json.loads(body)["error"]
            with server.queue() as queue:
                assert queue.lease(item["token"], "aws-fixture")["id"] == item["id"]


def test_custody_transfer_does_not_move_legacy_objects_without_relevant_source_binding(tmp_path):
    reference = {"sha256": hashlib.sha256(CDX).hexdigest(), "bytes": len(CDX)}
    original = tmp_path / reference["sha256"]
    original.write_bytes(CDX)
    with closing(SourceQueue(tmp_path / "queue", original_roots=(tmp_path,))) as queue:
        identity, _ = legacy_job(queue, manual(), state="parsed")
        with queue.db:
            source_cache.register(queue.db, reference, {**reference, "worker": "sender", "path": str(original)},
                receipt_id="legacy-fixture", now=queue.clock(), job=identity)
        source_cache.maintain(queue, "sender", len(CDX), [], release_consumed=False)
        assert source_cache.transfer_claim(queue, "receiver", len(CDX), "irrelevant")["item"] is None
        assert not queue.db.execute("SELECT 1 FROM source_cache_transfers").fetchone()
        relevant, _ = legacy_job(queue, target_task(manual("https://archive.example.org/other.cdxj")), state="parsed")
        with queue.db:
            source_cache.register(queue.db, reference, {**reference, "worker": "sender", "path": str(original)},
                receipt_id="relevant-fixture", now=queue.clock(), job=relevant)
        item = source_cache.transfer_claim(queue, "receiver", len(CDX), "relevant")["item"]
        assert item["input"] == reference and original.is_file()
