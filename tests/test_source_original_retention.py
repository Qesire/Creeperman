"""Consumed originals may disappear; retained evidence still supports review.

These are isolated source files and real local completion transactions. No
publisher requests or production custody records are involved.
"""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
from pathlib import Path
import sqlite3

import pytest

from creeperman import source_review, source_worker
from creeperman.source_execution import parse_to_file
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_review import cdx, fixture_config, rule
from test_source_worker_pipeline import TOKEN, args, coarse_review, configured_review, descriptor, retained_db, serving


@pytest.fixture(autouse=True)
def isolated_review_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def completed_source(tmp_path):
    raw = cdx("new.com") + cdx("www.new.com")
    config = fixture_config(tmp_path)
    journal = source_worker.Journal(tmp_path / "worker", "https://hub.example.org", "synthetic-worker")
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        queue.enqueue(descriptor(raw, retained=False, url="https://custodian.example.org/originals/fixture.cdxj"))
        item, = queue.claim(journal.worker, 1, ["cdxj"], "synthetic-original")["items"]
        job = journal.add(item)
        ref = {"sha256": item["task"]["checksums"]["sha256"], "bytes": len(raw)}
        original = journal.objects / ref["sha256"]
        original.write_bytes(raw)
        cache = {**ref, "worker": journal.worker, "path": str(original.resolve())}
        task = {**item["task"], "schema": "source-execution-v1", "input": ref}
        output = journal.directory(job["token"]) / "result.jsonl"
        proof = {}
        manifest = parse_to_file(task, original, output, verification=proof)
        review_path = output.parent / "review.jsonl"
        review = source_review.review_to_file(task, manifest, output, original, review_path,
            worker=journal.worker, config=config, original_verification=proof["original"],
            parsed_verification=proof["parsed"])
        body = {"worker": journal.worker, "token": job["token"], "manifest": manifest,
                "raw_cache": cache, "review": review, "result_delivery": "full",
                "parser_cache": {**manifest["result"], "worker": journal.worker, "path": str(output.resolve())}}
        for path, reference in ((output, manifest["result"]), (review_path, review["result"])):
            queue.upload_path(job["token"], reference["sha256"], journal.worker).write_bytes(path.read_bytes())
        reply = queue.complete(journal.worker, job["token"], manifest, cache, review,
                               parser_cache=body["parser_cache"])
        assert reply["status"] == "committed"
        job.update(phase="finished", raw_cache=cache, acknowledgement=reply,
                   outbox={"route": "complete", "body": body, "result_path": str(output),
                           "review_path": str(review_path)})
        journal.save(job)
    return task, manifest, output, original, proof, job, config


def rereview(parts, **kwargs):
    task, manifest, parsed, original, proof, job, config = parts
    changed = deepcopy(config)
    changed["source_review"]["rules"] = [rule()]
    output = parsed.parent / "rereview" / "review.jsonl"
    result = source_review.review_to_file(task, manifest, parsed, original, output,
        worker="synthetic-worker", config=changed, original_verification=proof["original"],
        parsed_verification=proof["parsed"], **kwargs)
    source_review.validate_review_manifest(task, manifest, result, output)
    return result, output


def test_released_original_rereviews_verified_parser_result_and_preserves_evidence(tmp_path):
    parts = completed_source(tmp_path)
    task, manifest, parsed, original, proof, job, config = parts
    expected, expected_path = rereview(parts)
    expected_bytes = expected_path.read_bytes()
    original.unlink()
    result, output = rereview(parts, committed_source=job)
    assert output.read_bytes() == expected_bytes
    assert result["stats"] == expected["stats"]
    assert result["stats"]["local_new_keys"] == 2
    assert result["verification_receipt"] == expected["verification_receipt"]
    assert result["original_location"] == expected["original_location"]
    assert result["original_availability"] == {
        "schema": "source-original-availability-v1", "state": "not_retained",
        "basis": "committed_source_receipt", "job": job["id"], "parser_result": manifest["result"]}
    assert not original.exists()
    assert not list(output.parent.glob("review-*.sqlite*"))
    assert rereview(parts, committed_source=job)[0] == result


@pytest.mark.parametrize("field", ["none", "hash_certificate", "unacknowledged", "stale_ack",
                                  "wrong_job", "wrong_task", "wrong_manifest", "wrong_path",
                                  "wrong_parser_cache", "fabricated_verification"])
def test_absent_raw_requires_complete_matching_commit_chain(tmp_path, field):
    parts = completed_source(tmp_path)
    parts[3].unlink()
    job = deepcopy(parts[5])
    if field == "none":
        job = None
    elif field == "hash_certificate":
        job = deepcopy(parts[4]["original"])
    elif field == "unacknowledged":
        job["phase"] = "returning_result"
    elif field == "stale_ack":
        job["acknowledgement"]["status"] = "stale"
    elif field == "wrong_job":
        job["acknowledgement"]["id"] = "another-source"
    elif field == "wrong_task":
        job["task"]["source_url"] = "https://custodian.example.org/other"
    elif field == "wrong_manifest":
        job["outbox"]["body"]["manifest"]["result"]["bytes"] += 1
    elif field == "wrong_path":
        job["outbox"]["body"]["raw_cache"]["path"] = str(tmp_path / "different-original")
    elif field == "wrong_parser_cache":
        job["outbox"]["body"]["parser_cache"]["sha256"] = "0" * 64
    elif field == "fabricated_verification":
        job["outbox"]["body"]["review"]["verification_receipt"]["method"] = "filename"
    with pytest.raises(ValueError, match="committed source verification chain"):
        rereview(parts, committed_source=job)


def test_absent_raw_rechecks_all_parser_bytes_even_with_matching_stat_certificate(tmp_path):
    parts = completed_source(tmp_path)
    parts[3].unlink()
    parsed = parts[2]
    parsed.write_bytes(parsed.read_bytes().replace(b"new.com", b"bad.com"))
    # A caller-provided stat certificate cannot waive full verification when
    # the original is absent, even if it names the correct committed digest.
    parts[4]["parsed"]["identity"] = source_review.identity(parsed)
    with pytest.raises(ValueError, match="digest/size mismatch"):
        rereview(parts, committed_source=parts[5])


@pytest.mark.parametrize("damage", ["missing", "changed"])
def test_absent_raw_requires_retained_initial_sidecar_bytes(tmp_path, damage):
    parts = completed_source(tmp_path)
    parts[3].unlink()
    initial = Path(parts[5]["outbox"]["review_path"])
    if damage == "missing":
        initial.unlink()
    else:
        initial.write_bytes(initial.read_bytes() + b"\n")
    with pytest.raises((FileNotFoundError, ValueError)):
        rereview(parts, committed_source=parts[5])


def test_corrupt_existing_original_cannot_use_commit_chain_to_bypass_validation(tmp_path):
    parts = completed_source(tmp_path)
    parts[3].write_bytes(parts[3].read_bytes().replace(b"new.com", b"bad.com"))
    with pytest.raises(ValueError, match="digest/size mismatch"):
        rereview(parts, committed_source=parts[5])


def test_success_reclaims_grouping_database_but_interruption_keeps_checkpoint(tmp_path, monkeypatch):
    parts = completed_source(tmp_path)
    assert not list(parts[2].parent.glob("review-*.sqlite*"))
    monkeypatch.setattr(source_review, "CHECKPOINT_RECORDS", 1)
    def interrupted(phase, values):
        raise InterruptedError("synthetic stop after review checkpoint")
    with pytest.raises(InterruptedError, match="checkpoint"):
        rereview(parts, progress=interrupted)
    checkpoint, = (parts[2].parent / "rereview").glob("review-*.sqlite")
    with closing(sqlite3.connect(checkpoint)) as database:
        state = json.loads(database.execute("SELECT v FROM meta WHERE k='state'").fetchone()[0])
    assert state["line"] >= 1
    result, output = rereview(parts)
    assert result["stats"]["reviewed_records"] == 2
    assert not list(output.parent.glob("review-*.sqlite*"))


def test_availability_cannot_claim_a_different_parser_result(tmp_path):
    parts = completed_source(tmp_path)
    parts[3].unlink()
    result, output = rereview(parts, committed_source=parts[5])
    altered = deepcopy(result)
    altered["original_availability"]["parser_result"] = {"sha256": "0" * 64, "bytes": 0}
    with pytest.raises(ValueError, match="availability binding"):
        source_review.validate_review_manifest(parts[0], parts[1], altered, output)


def test_http_spawn_work_releases_consumed_raw_and_rereviews_without_reacquisition(tmp_path, monkeypatch):
    """Exercise real Hub HTTP, spawned parsers, maintenance and review upload."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = cdx("new.com") + cdx("www.new.com")
    configured = configured_review(tmp_path)
    coarse = coarse_review(configured)
    database, hub_state = tmp_path / "external-seed.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    task = descriptor(raw, url="https://custodian.example.org/originals/fixture.cdxj")
    reference = task["input"]
    calls, original_gets, custody_items = [], [], []
    call, original_get = source_worker.Hub.call, source_worker.Hub.original

    def observed_call(client, route, body):
        response = call(client, route, body)
        calls.append(route)
        if route == "cache-claim" and response.get("item"):
            custody_items.append(response["item"])
        return response

    def observed_original(client, worker, token, ref, offset=0):
        original_gets.append((ref, offset))
        return original_get(client, worker, token, ref, offset=offset)

    monkeypatch.setattr(source_worker.Hub, "call", observed_call)
    monkeypatch.setattr(source_worker.Hub, "original", observed_original)
    with closing(SourceQueue(hub_state, database)) as queue:
        job_id, _ = queue.enqueue(task)
    with serving(open_server(database, hub_state, TOKEN, port=0,
                             original_roots=[tmp_path / "worker" / "objects"])) as server:
        options = args(tmp_path, server, slots=1, download_slots=1, upload_slots=2,
                       review_config=coarse, stop_file=tmp_path / "stop")
        def stage(function):
            with ThreadPoolExecutor(1) as executor:
                future = executor.submit(function, options)
                try:
                    return future.result(timeout=30)
                finally:
                    if not future.done():
                        options.stop_file.touch()
        result = stage(source_worker.work)
        assert result["committed"] == result["parsed"] == 1
        assert result["cache_released_bytes"] == len(raw)
        assert result["cache_transfers"] == 0
        assert custody_items == [] and "cache-complete" not in calls
        assert original_gets == [(reference, 0)] and "permit" not in calls
        original = options.state / "objects" / reference["sha256"]
        assert not original.exists()
        journal_path, = (options.state / "jobs").glob("*/job.json")
        job = json.loads(journal_path.read_bytes())
        assert Path(job["outbox"]["result_path"]).is_file()
        assert Path(job["outbox"]["review_path"]).is_file()
        assert not list(journal_path.parent.glob("review-*.sqlite*"))
        with closing(SourceQueue(hub_state, database)) as queue:
            assert queue.db.execute("SELECT state FROM source_cache_locations WHERE sha=?",
                                    (reference["sha256"],)).fetchone()[0] == "released"
            initial = json.loads(queue.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job_id,)).fetchone()[0])
            assert initial["stats"]["pending_keys"] == 2
        options.review_config = configured
        revised = stage(source_worker.rereview)
        assert revised["reviewed"] == revised["committed"] == 1
        assert revised["blocked"] == 0
        assert original_gets == [(reference, 0)]
        assert not original.exists()
    with closing(SourceQueue(hub_state, database)) as queue:
        current = json.loads(queue.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (job_id,)).fetchone()[0])
        assert current["stats"]["local_new_keys"] == 2
        assert current["original_availability"]["state"] == "not_retained"
        assert current["original_availability"]["job"] == job_id
        assert queue.db.execute("SELECT count(*) FROM source_review_versions WHERE job=?", (job_id,)).fetchone()[0] == 2
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions WHERE job=?", (job_id,)).fetchone()[0] == 1
