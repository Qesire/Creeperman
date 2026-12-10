"""Real SQLite/object-store lease tests with synthetic source evidence only."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
import multiprocessing
from pathlib import Path
import traceback

import pytest

from creeperman.core import canonical
from creeperman import source_queue
from creeperman.source_execution import FORMATS, parse_bytes
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task


CDX = b'org,example)/ 20010101000000 {"url":"http://example.org/","status":"200","mime":"text/html"}\n'


def task(**extra):
    return target_task({"source_id": "fixture-source", "source_url": "https://data.example.org/captures.cdxj",
                        "origin_family": "fixture-archive", "format": "cdxj", **extra})


def original_document(frontier, raw, fmt, url, family):
    return frontier.import_document_bytes(raw, fmt, url, family, role="original",
        role_basis="explicit synthetic original fixture",
        source_scope={"source_semantics": target_task({"source_url": url})["source_semantics"]})


def retained_source(tmp_path, raw, fmt, url, document):
    """Bind saved parser input formats that are not Frontier page formats."""
    source = tmp_path / "retained-source.sqlite"
    with closing(Frontier(source)) as frontier, frontier.db:
        sha = frontier.put_body(raw)
        frontier.db.execute("INSERT INTO documents VALUES(?,?,?,?)", (document, sha, url, fmt))
        frontier.record_document_role(document, "original", "explicit synthetic retained input",
            scope={"source_semantics": target_task({"source_url": url})["source_semantics"]})
    return source


def delivery(queue, item, worker, raw=CDX):
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    manifest, data = parse_bytes({**item["task"], "input": ref}, raw)
    queue.upload_path(item["token"], manifest["result"]["sha256"], worker).write_bytes(data)
    original = queue.state / (worker + "-original.bin")
    original.write_bytes(raw)
    return manifest, {**ref, "worker": worker, "path": str(original)}, data


def _claim_process(state, worker, barrier, results):
    try:
        with closing(SourceQueue(state)) as queue:
            barrier.wait(timeout=20)
            reply = queue.claim(worker, 5, list(FORMATS), "first")
            replay = queue.claim(worker, 5, list(FORMATS), "first")
            assert reply == replay
            results.put((worker, reply, None))
    except BaseException:
        results.put((worker, None, traceback.format_exc()))
        raise


def test_concurrent_workers_claim_disjoint_jobs_and_replay_their_pull(tmp_path):
    state = tmp_path / "queue"
    with closing(SourceQueue(state)) as queue:
        for number in range(40):
            queue.enqueue(task(source_url=f"https://data.example.org/{number}.cdxj"))
    context = multiprocessing.get_context("spawn")
    barrier, results = context.Barrier(8), context.Queue()
    children = [context.Process(target=_claim_process, args=(str(state), f"fixture-{n}", barrier, results)) for n in range(8)]
    for child in children:
        child.start()
    try:
        replies = [results.get(timeout=30) for _ in children]
        for child in children:
            child.join(timeout=10)
        assert all(error is None for _, _, error in replies), replies
        assert all(child.exitcode == 0 for child in children)
        items = [item for _, reply, _ in replies for item in reply["items"]]
        assert len(items) == len({item["id"] for item in items}) == len({item["token"] for item in items}) == 40
    finally:
        for child in children:
            if child.is_alive():
                child.terminate()
            child.join(timeout=10)
        results.close()
    with closing(SourceQueue(state)) as queue:
        assert queue.summary()["states"] == {"leased": 40}
        assert queue.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 40


def test_expired_lease_cannot_complete_or_delay_new_owner(tmp_path):
    clock = [100.0]
    with closing(SourceQueue(tmp_path, lease_seconds=5, clock=lambda: clock[0])) as queue:
        identity, _ = queue.enqueue(task())
        first, = queue.claim("old", 1, ["cdxj"], "pull-one")["items"]
        old_manifest, old_cache, _ = delivery(queue, first, "old")
        clock[0] = 106
        assert queue.fail("old", first["token"], "late failure", retry_after=999)["status"] == "stale"
        assert queue.complete("old", first["token"], old_manifest, old_cache)["status"] == "stale"
        assert queue.renew("old", [first["token"]])["items"][0]["status"] == "stale"
        second, = queue.claim("new", 1, ["cdxj"], "pull-two")["items"]
        assert second["id"] == identity and second["token"] != first["token"]
        new_manifest, new_cache, _ = delivery(queue, second, "new")
        assert queue.complete("new", second["token"], new_manifest, new_cache)["status"] == "committed"
        assert queue.complete("old", first["token"], old_manifest, old_cache)["status"] == "stale"
        assert queue.claim("old", 1, ["cdxj"], "pull-one")["items"] == []
        assert dict(queue.db.execute("SELECT worker,status FROM source_leases")) == {"old": "expired", "new": "committed"}
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0


def test_failure_receipt_and_retry_time_survive_reopen(tmp_path):
    clock = [100.0]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        identity, _ = queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        assert queue.fail("worker", item["token"], "upstream Retry-After", retry_after=9, phase="download")["next_epoch"] == 109
        assert queue.summary()["next_queued_available_epoch"] == 109
        assert queue.summary()["queued_ready_by_time"] is False
        assert queue.claim("worker", 1, ["cdxj"], "two")["items"] == []
    clock[0] = 109
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        retried, = queue.claim("worker", 1, ["cdxj"], "three")["items"]
        assert retried["id"] == identity and retried["token"] != item["token"]
        receipt = dict(queue.db.execute("SELECT * FROM source_failures").fetchone())
        assert receipt["reason"] == "upstream Retry-After" and receipt["next_epoch"] == 109


def test_lost_failure_ack_replays_original_receipt_without_delaying_new_lease(tmp_path):
    clock = [100.25]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        identity, _ = queue.enqueue(task())
        item, = queue.claim("first", 1, ["cdxj"], "original")["items"]
        reply = queue.fail("first", item["token"], "parser error", retry_after=9.5, phase="parse")
        assert queue.fail("first", item["token"], "parser error", retry_after=9.5, phase="parse") == reply
        with pytest.raises(ValueError, match="differs from committed receipt"):
            queue.fail("first", item["token"], "parser error", retry_after=900, phase="parse")
        with pytest.raises(ValueError, match="unknown source lease"):
            queue.fail("other", item["token"], "parser error", retry_after=9.5, phase="parse")
    clock[0] = 110
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        second, = queue.claim("second", 1, ["cdxj"], "retry")["items"]
        before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone())
        assert queue.fail("first", item["token"], "parser error", retry_after=9.5, phase="parse") == reply
        after = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (identity,)).fetchone())
        assert before == after and after["token"] == second["token"]
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 1



def test_identical_parse_failures_back_off_and_replay_the_effective_deadline(tmp_path):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        queue.enqueue(task())
        for attempt, delay in enumerate((60, 120, 240, 480, 900, 900)):
            owner = "one" if attempt % 2 else "two"
            item, = queue.claim(owner, 1, ["cdxj"], str(attempt))["items"]
            receipt = queue.fail(owner, item["token"], "same parser failure", phase="parse")
            assert receipt["next_epoch"] == clock[0] + delay
            assert queue.fail(owner, item["token"], "same parser failure", phase="parse") == receipt
            clock[0] = receipt["next_epoch"]
        item, = queue.claim("one", 1, ["cdxj"], "changed")["items"]
        assert queue.fail("one", item["token"], "different error", phase="parse")["next_epoch"] == clock[0] + 60


@pytest.mark.parametrize("version_bound", [False, True])
def test_repeated_known_optical_error_defers_only_a_bound_acquisition(tmp_path, version_bound):
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        identity, _ = queue.enqueue(task(format="iso9660", source_url="https://data.example.org/disc.iso"))
        if version_bound:
            with queue.db:
                queue.db.execute("INSERT INTO source_acquisitions VALUES(?,?,?,?,?)",
                                 (identity, "a" * 64, "{}", "one", clock[0]))
        reason = "Could not find path"
        for attempt, delay in enumerate((60, 120, 21600 if version_bound else 240)):
            item, = queue.claim("one", 1, ["iso9660"], str(attempt))["items"]
            receipt = queue.fail("one", item["token"], reason, phase="download")
            assert receipt["next_epoch"] == clock[0] + delay
            assert queue.fail("one", item["token"], reason, phase="download") == receipt
            clock[0] = receipt["next_epoch"]


def test_recover_publish_before_sql_commit_and_replayed_ack(tmp_path, monkeypatch):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, data = delivery(queue, item, "worker")
        original_replace = source_queue.os.replace
        def crash_after_publish(source, target):
            original_replace(source, target)
            raise OSError("simulated crash after result rename")
        with monkeypatch.context() as patch:
            patch.setattr(source_queue.os, "replace", crash_after_publish)
            with pytest.raises(OSError, match="simulated crash"):
                queue.complete("worker", item["token"], manifest, cache)
        assert queue.summary()["states"] == {"leased": 1}
        assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == data
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"
    with closing(SourceQueue(tmp_path)) as queue:
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "duplicate"
        assert queue.renew("worker", [item["token"]])["items"] == [{"token": item["token"], "status": "committed"}]
        assert queue.db.execute("SELECT count(*) FROM source_leases WHERE status='committed'").fetchone()[0] == 1
        altered = deepcopy(manifest)
        altered["qualified_new_eed"] = 66
        with pytest.raises(ValueError, match="committed receipt"):
            queue.complete("worker", item["token"], altered, cache)


def _complete_process(state, item, manifest, cache, barrier, results):
    try:
        with closing(SourceQueue(state)) as queue:
            barrier.wait(timeout=20)
            results.put(queue.complete("worker", item["token"], manifest, cache)["status"])
    except BaseException:
        results.put(traceback.format_exc())
        raise


def test_simultaneous_complete_is_one_commit_and_one_duplicate(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker")
    context = multiprocessing.get_context("spawn")
    barrier, results = context.Barrier(2), context.Queue()
    children = [context.Process(target=_complete_process, args=(str(tmp_path), item, manifest, cache, barrier, results)) for _ in range(2)]
    for child in children:
        child.start()
    try:
        replies = [results.get(timeout=30) for _ in children]
        assert sorted(replies) == ["committed", "duplicate"], replies
    finally:
        for child in children:
            child.join(timeout=10)
            if child.is_alive():
                child.terminate()
                child.join(timeout=10)
        results.close()
    assert all(child.exitcode == 0 for child in children)


def test_intake_uses_retained_page_bytes_without_new_http_attempt(tmp_path):
    source_db = tmp_path / "sources.sqlite"
    raw = b'<a href="https://data.example.org/history.cdxj">2001 capture index</a>'
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            document = original_document(frontier, raw, "html", "https://catalog.example.org/catalog", "historical-directory")
        before = [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")]
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            result = queue.intake()
            assert result["retained"] == 1
            assert queue.intake()["retained"] == 0
            page, = queue.claim("worker", 1, ["html"], "page")["items"]
            assert page["task"]["acquisition"] == "retained"
            assert page["task"]["source_document_id"] == document
            assert page["task"]["input"] == {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
            manifest, cache, _ = delivery(queue, page, "worker", raw)
            assert queue.complete("worker", page["token"], manifest, cache)["status"] == "committed"
        assert [tuple(row) for row in frontier.db.execute("SELECT * FROM attempts")] == before
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0


def test_withdrawn_candidates_cannot_claim_or_receive_new_permits(tmp_path):
    source_db = tmp_path / "sources.sqlite"
    raw = b"".join(canonical({"url": f"https://data.example.org/{n}.cdxj", "temporalCoverage": "1996/2001"}) for n in range(8))
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(raw, "file-descriptors", "https://catalog.example.org/files", "archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            assert queue.intake()["enqueued"] == 8
            first, = queue.claim("worker", 1, ["cdxj"], "first")["items"]
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET state='dismissed'")
            assert not queue.permitted(first["task"])
            assert queue.claim("other", 1, ["cdxj"], "blocked")["items"] == []
            # Unsupported/withdrawn high-priority entries do not hide a later
            # permitted source when the claim scans a bounded batch at a time.
            queue.enqueue(task(source_url="https://data.example.org/explicit.cdxj", priority=-1))
            available, = queue.claim("other", 1, ["cdxj"], "later")["items"]
            assert available["task"]["source_url"].endswith("/explicit.cdxj")


def test_duplicate_rows_are_observations_and_never_qualified_production(tmp_path):
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.enqueue(task())
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker", CDX * 66)
        queue.complete("worker", item["token"], manifest, cache)
        summary = queue.summary()
        assert summary["observation_records"] == 66
        assert summary["qualified_new_host_years"] is None and summary["qualified_new_eed"] is None
        output = tmp_path / "pending.jsonl"
        result = queue.export_review(output, "fixture-authority")
        records = [json.loads(line) for line in output.read_bytes().splitlines()]
        assert len(records) == 66
        assert {(row["hostname"], row["year"]) for row in records} == {("example.org", 2001)}
        assert all(row["validation_status"] == "pending_review" for row in records)
        assert result["qualified_new_host_years"] is None


@pytest.mark.parametrize("change", ["input", "task", "source", "provenance", "result_size", "stats", "boolean_count", "qualified"])
def test_manifest_sha_and_provenance_binding_rejects_inconsistent_results(tmp_path, change):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(source_locator={"member": "capture.cdxj"}))
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker")
        if change == "input":
            manifest["input"]["sha256"] = "0" * 64
        elif change == "task":
            manifest["task_sha256"] = "0" * 64
        elif change == "source":
            manifest["source_id"] = "another-source"
        elif change == "provenance":
            manifest["source_locator"] = {"member": "different.cdxj"}
        elif change == "result_size":
            manifest["result"]["bytes"] += 1
        elif change == "stats":
            manifest["stats"]["observations"] += 1
        elif change == "boolean_count":
            manifest["stats"]["records"] = True
        else:
            manifest["qualified_new_host_years"] = 1
        with pytest.raises(ValueError):
            queue.complete("worker", item["token"], manifest, cache)
        assert queue.summary()["states"] == {"leased": 1}


def test_empty_result_can_be_committed_without_fabricated_records(tmp_path):
    with closing(SourceQueue(tmp_path)) as queue:
        queue.enqueue(task(format="text", source_url="https://data.example.org/empty.txt"))
        item, = queue.claim("worker", 1, ["text"], "one")["items"]
        manifest, cache, data = delivery(queue, item, "worker", b"")
        assert data == b"" and manifest["result"]["bytes"] == 0
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "committed"
        assert queue.summary()["observation_records"] == 0


def test_export_retains_upstream_reference_and_both_locator_levels(tmp_path):
    upstream = {"sha256": "1" * 64, "bytes": 123}
    raw = canonical({"hostname": "example.org", "original_url": "http://example.org/", "observed_year": 1999,
                     "source_ref": upstream, "source_sha256": upstream["sha256"], "locator": {"record": 9},
                     "kind": "archive_capture"})
    source = retained_source(tmp_path, raw, "observations", "https://data.example.org/observations.jsonl", "retained-page-1")
    with closing(SourceQueue(tmp_path / "queue", source)) as queue:
        queue.enqueue(task(format="observations", source_url="https://data.example.org/observations.jsonl",
                           source_document_id="retained-page-1", source_locator={"member": "observations.jsonl"},
                           record_locator="aggregate-original"))
        item, = queue.claim("worker", 1, ["observations"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker", raw)
        queue.complete("worker", item["token"], manifest, cache)
        output = tmp_path / "review.jsonl"
        queue.export_review(output, "fixture-authority")
        record = json.loads(output.read_bytes())
        assert record["upstream_source_ref"] == upstream and record["upstream_source_sha256"] == upstream["sha256"]
        assert record["original_record_locator"] == record["record_locator"] == {"record": 9}
        assert record["source_locator"] == {"member": "observations.jsonl"}
        assert record["input_record_locator"] == "aggregate-original"
        assert record["source_document_id"] == "retained-page-1"
        assert record["source_ref"] == manifest["input"] and record["source_ref"] != upstream
        assert record["source_locations"] == [cache]


@pytest.mark.parametrize("declaration", ["sha256", "md5", "sha1", "all", "bad_md5", "wrong_size"])
def test_intake_matches_every_declared_hash_before_reusing_saved_text(tmp_path, declaration):
    source_db = tmp_path / "sources.sqlite"
    raw, url = b"Retained source fixture", "https://data.example.org/web-archive.txt"
    descriptor = {"url": url, "format": "text", "description": "historical web archive", "size": len(raw), "temporalCoverage": "1996/2001"}
    algorithms = ("sha256", "md5", "sha1") if declaration == "all" else (declaration,) if declaration in ("sha256", "md5", "sha1") else ()
    for name in algorithms:
        descriptor["declared_" + name] = hashlib.new(name, raw, usedforsecurity=False).hexdigest()
    if declaration == "bad_md5":
        # A matching SHA-256 must not cause a conflicting MD5 to be ignored.
        descriptor.update(declared_sha256=hashlib.sha256(raw).hexdigest(), declared_md5="0" * 32)
    elif declaration == "wrong_size":
        descriptor["size"] += 1
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            original_id = original_document(frontier, raw, "text", url, "fixture-archive")
            metadata_id = frontier.import_document_bytes(canonical(descriptor), "file-descriptors",
                "https://catalog.example.org/files", "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            queue.intake()
            items = queue.claim("worker", 5, ["text"], "one")["items"]
            if declaration in ("bad_md5", "wrong_size"):
                assert sorted(item["task"]["acquisition"] for item in items) == ["remote", "retained"]
            else:
                assert len(items) == 1 and items[0]["task"]["acquisition"] == "retained"
                bound = items[0]["task"]
                assert bound["source_id"].startswith("candidate:") and bound["source_document_id"] == original_id
                assert bound["metadata_witness"]["parent"] == metadata_id
                assert bound["input"]["sha256"] == hashlib.sha256(raw).hexdigest()
                assert queue.intake()["enqueued"] == 0
                if declaration in ("md5", "sha1", "all"):
                    actual = dict(queue.db.execute("SELECT algorithm,digest FROM source_body_digests"))
                    assert all(actual[name] == descriptor["declared_" + name] for name in algorithms)


@pytest.mark.parametrize("pin_version", [False, True])
def test_retained_versions_are_distinct_and_ambiguous_metadata_is_not_guessed(tmp_path, pin_version):
    source_db = tmp_path / "sources.sqlite"
    raws = [b"Version A", b"Version B"]
    url = "https://data.example.org/web-archive.txt"
    descriptor = {"url": url, "format": "text", "description": "historical web archive", "size": len(raws[0]), "temporalCoverage": "1996/2001"}
    if pin_version:
        descriptor["declared_md5"] = hashlib.md5(raws[0], usedforsecurity=False).hexdigest()
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            for raw in raws:
                original_document(frontier, raw, "text", url, "fixture-archive")
            frontier.import_document_bytes(canonical(descriptor), "file-descriptors",
                "https://catalog.example.org/files", "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            queue.intake()
            items = queue.claim("worker", 5, ["text"], "one")["items"]
            retained = [item for item in items if item["task"]["acquisition"] == "retained"]
            assert len(retained) == 2 and len({item["id"] for item in retained}) == 2
            assert {item["task"]["input"]["sha256"] for item in retained} == {hashlib.sha256(raw).hexdigest() for raw in raws}
            assert len(items) == (2 if pin_version else 3)
            if pin_version:
                bound, = [item for item in retained if item["task"].get("candidate_id")]
                assert bound["task"]["input"]["sha256"] == hashlib.sha256(raws[0]).hexdigest()


def test_later_metadata_witness_does_not_rewrite_a_committed_retained_task(tmp_path):
    source_db = tmp_path / "sources.sqlite"
    raw, url = b"Retained source fixture", "https://data.example.org/web-archive.txt"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            original_document(frontier, raw, "text", url, "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            queue.intake()
            item, = queue.claim("worker", 1, ["text"], "one")["items"]
            manifest, cache, _ = delivery(queue, item, "worker", raw)
            queue.complete("worker", item["token"], manifest, cache)
            before = tuple(queue.db.execute("SELECT id,task,manifest FROM source_jobs").fetchone())
            with frontier.db:
                metadata = frontier.import_document_bytes(canonical({"url": url, "format": "text", "description": "historical web archive", "temporalCoverage": "1996/2001"}),
                    "file-descriptors", "https://catalog.example.org/later", "another-metadata-witness")
            assert queue.intake()["enqueued"] == 0
            assert tuple(queue.db.execute("SELECT id,task,manifest FROM source_jobs").fetchone()) == before
            witness = json.loads(queue.db.execute("SELECT body FROM source_job_witnesses WHERE json_type(body,'$.metadata_witness')='object'").fetchone()[0])
            assert witness["metadata_witness"]["parent"] == metadata
            assert queue.complete("worker", item["token"], manifest, cache)["status"] == "duplicate"


def test_known_remote_and_retained_input_reuse_one_job_before_claim(tmp_path):
    ref = {"sha256": hashlib.sha256(CDX).hexdigest(), "bytes": len(CDX)}
    source = retained_source(tmp_path, CDX, "cdxj", task()["source_url"], "saved-index")
    with closing(SourceQueue(tmp_path / "queue", source)) as queue:
        identity, inserted = queue.enqueue(task(input=ref, acquisition_key="first-metadata"))
        assert inserted
        duplicate, inserted = queue.enqueue(task(input=ref, acquisition="retained", acquisition_key="other-metadata",
                                                  source_id="retained-document", source_document_id="saved-index"))
        assert duplicate == identity and not inserted
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        assert item["task"]["acquisition"] == "retained" and item["task"]["source_id"] == "fixture-source"
        assert item["task"]["source_document_id"] == "saved-index"


def test_completed_remote_hash_reuses_its_existing_job_and_manifest(tmp_path):
    source = retained_source(tmp_path, CDX, "cdxj", task()["source_url"], "saved-index")
    with closing(SourceQueue(tmp_path / "queue", source)) as queue:
        identity, _ = queue.enqueue(task(acquisition_key="descriptor-before-download"))
        item, = queue.claim("worker", 1, ["cdxj"], "one")["items"]
        manifest, cache, _ = delivery(queue, item, "worker")
        queue.complete("worker", item["token"], manifest, cache)
        before = tuple(queue.db.execute("SELECT task,manifest FROM source_jobs").fetchone())
        duplicate, inserted = queue.enqueue(task(input=manifest["input"], acquisition="retained",
            source_id="retained-document", source_document_id="saved-index", metadata_witness={"parent": "later-real-metadata-fixture"}))
        assert duplicate == identity and not inserted
        assert tuple(queue.db.execute("SELECT task,manifest FROM source_jobs").fetchone()) == before
        assert queue.complete("worker", item["token"], manifest, cache)["status"] == "duplicate"
        output = tmp_path / "review.jsonl"
        queue.export_review(output, "fixture-authority")
        record = json.loads(output.read_bytes())
        assert record["metadata_witnesses"][0]["metadata_witness"]["parent"] == "later-real-metadata-fixture"


def test_intake_drains_incremental_batches_and_idle_tick_does_not_scan_candidates(tmp_path, monkeypatch):
    from creeperman import source_intake
    source_db = tmp_path / "sources.sqlite"
    raw = b"".join(canonical({"url": f"https://data.example.org/{n}.cdxj", "temporalCoverage": "1996/2001"}) for n in range(520))
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(raw, "file-descriptors", "https://catalog.example.org/files", "fixture-archive")
        calls = []
        original = source_intake.pending_sources
        def describe(frontier, **kwargs):
            assert kwargs.get("candidate_ids") is not None
            calls.append(len(kwargs["candidate_ids"]))
            return original(frontier, **kwargs)
        monkeypatch.setattr(source_intake, "pending_sources", describe)
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            first = queue.intake()
            assert first["enqueued"] == first["considered"] == 512 and first["more"]
            second = queue.intake()
            assert second["enqueued"] == second["considered"] == 8 and not second["more"]
            third = queue.intake()
            assert third["enqueued"] == third["considered"] == 0
            assert calls == [512, 8, 0]
            assert queue.summary()["states"] == {"queued": 520}


def test_new_parser_witness_reopens_previously_blocked_source(tmp_path):
    source_db = tmp_path / "sources.sqlite"
    url = "https://data.example.org/web-archive.bin"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": url, "description": "historical web archive", "temporalCoverage": "1996/2001"}),
                "file-descriptors", "https://catalog.example.org/first", "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            assert queue.intake()["blocked"] == 1
            assert queue.intake()["considered"] == 0
            with frontier.db:
                frontier.import_document_bytes(canonical({"url": url, "description": "historical web archive", "format": "usenet-zip", "temporalCoverage": "1996/2001"}),
                    "file-descriptors", "https://catalog.example.org/new-witness", "fixture-archive")
            updated = queue.intake()
            assert updated["enqueued"] == 1 and updated["blocked"] == 0
            assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 0
            item, = queue.claim("worker", 1, ["usenet-zip"], "one")["items"]
            assert item["task"]["format_binding"] == "declared"


@pytest.mark.parametrize("change", ["withdraw", "delete", "non_file"])
def test_incremental_feed_clears_blockers_that_leave_pending_files(tmp_path, change):
    source_db = tmp_path / "sources.sqlite"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/web-archive.bin", "description": "historical web archive", "temporalCoverage": "1996/2001"}),
                "file-descriptors", "https://catalog.example.org/files", "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            assert queue.intake()["blocked"] == 1
            with frontier.db:
                if change == "withdraw":
                    frontier.db.execute("UPDATE source_candidates SET state='dismissed'")
                elif change == "delete":
                    frontier.db.execute("DELETE FROM source_candidates")
                else:
                    frontier.db.execute("UPDATE source_candidates SET kind='catalog_page'")
            result = queue.intake()
            assert result["changed_candidates"] == 1 and result["considered"] == 0
            assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 0


def test_feed_checkpoint_replay_after_interrupted_enqueue_and_generation_reset(tmp_path, monkeypatch):
    from creeperman.source_candidates import FILE_FEED_KEY
    source_db = tmp_path / "sources.sqlite"
    raw = b"".join(canonical({"url": f"https://data.example.org/{n}.cdxj", "temporalCoverage": "1996/2001"}) for n in range(2))
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(raw, "file-descriptors", "https://catalog.example.org/files", "fixture-archive")
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            original = queue.enqueue
            def interrupted(task):
                original(task)
                raise OSError("simulated intake crash")
            with monkeypatch.context() as patch:
                patch.setattr(queue, "enqueue", interrupted)
                with pytest.raises(OSError, match="intake crash"):
                    queue.intake()
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert queue.db.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone() is None
            assert queue.intake()["enqueued"] == 1
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 2
            with frontier.db:
                frontier.db.execute("UPDATE settings SET value='replacement-generation' WHERE key=?", (FILE_FEED_KEY,))
            reset = queue.intake()
            assert reset["file_feed"]["reset_reason"] == "generation_changed" and reset["enqueued"] == 0
            with queue.db:
                cursor = {"generation": "replacement-generation", "after": reset["file_feed"]["high_watermark"] + 100}
                queue.db.execute("UPDATE source_queue_settings SET value=? WHERE key='file_feed_cursor'", (json.dumps(cursor),))
            rewind = queue.intake()
            assert rewind["file_feed"]["reset_reason"] == "sequence_rewind" and rewind["enqueued"] == 0


def test_missing_feed_reports_upgrade_requirement_without_full_scan(tmp_path, monkeypatch):
    from creeperman import source_intake
    source_db = tmp_path / "sources.sqlite"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/captures.cdxj", "temporalCoverage": "1996/2001"}),
                "file-descriptors", "https://catalog.example.org/files", "fixture-archive")
            frontier.db.execute("DROP TABLE source_file_changes")
        original = source_intake.pending_sources
        def describe(frontier, **kwargs):
            assert kwargs["candidate_ids"] == []
            return original(frontier, **kwargs)
        monkeypatch.setattr(source_intake, "pending_sources", describe)
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            result = queue.intake()
            assert not result["file_feed"]["available"]
            assert result["file_feed"]["reason"] == "source_file_feed_requires_upgrade"
            assert result["enqueued"] == result["considered"] == 0


def test_pending_candidate_leaving_file_kind_pauses_claim_until_reclassified(tmp_path):
    source_db = tmp_path / "sources.sqlite"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(canonical({"url": "https://data.example.org/web-archive.txt", "format": "text",
                "description": "historical web archive", "temporalCoverage": "1996/2001"}), "file-descriptors", "https://catalog.example.org/files", "fixture-archive")
            frontier.db.execute("UPDATE source_candidates SET kind='source_file'")
        candidate_id, = frontier.db.execute("SELECT id FROM source_candidates WHERE state='pending'").fetchone()
        with closing(SourceQueue(tmp_path / "queue", source_db)) as queue:
            assert queue.intake()["enqueued"] == 1
            original = queue.db.execute("SELECT id,task FROM source_jobs").fetchone()
            task = json.loads(original["task"])
            assert queue.permitted(task)
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET kind='catalog_record' WHERE id=?", (candidate_id,))
            assert queue.intake()["changed_candidates"] == 1
            assert not queue.permitted(task)
            assert queue.claim("worker", 1, ["text"], "not-a-file")["items"] == []
            assert queue.summary()["states"] == {"relevance_blocked": 1}
            assert frontier.db.execute("SELECT state FROM source_candidates WHERE id=?", (candidate_id,)).fetchone()[0] == "pending"
            with frontier.db:
                frontier.db.execute("UPDATE source_candidates SET kind='source_file' WHERE id=?", (candidate_id,))
            assert queue.intake()["enqueued"] == 0
            assert queue.permitted(task)
            item, = queue.claim("worker", 1, ["text"], "file-again")["items"]
            assert item["id"] == original["id"] and item["task"] == task


def test_parser_binding_upgrade_replays_files_without_reparsing_completed_sources(tmp_path, monkeypatch):
    from creeperman import source_intake
    source_db, state = tmp_path / "sources.sqlite", tmp_path / "hub"
    with closing(Frontier(source_db)) as frontier:
        with frontier.db:
            frontier.import_document_bytes(b"".join(canonical({"temporalCoverage": "1996/2001", **row}) for row in [
                {"url": "https://data.example.org/existing.cdxj"},
                {"url": "https://data.example.org/new.cdx"},
                {"url": "https://data.example.org/closed.arc", "access_hint": "restricted"},
                {"url": "https://data.example.org/web-archive.bin", "description": "web archive"}]),
                "file-descriptors", "https://catalog.example.org/files", "synthetic-archive")
        binding = source_intake.format_binding
        with closing(SourceQueue(state, source_db)) as queue:
            monkeypatch.setattr(source_intake, "format_binding", lambda record, url: None if url.endswith(".cdx") else binding(record, url))
            first = queue.intake()
            assert first["enqueued"] == 1 and first["blocked"] == 2
            item, = queue.claim("old-worker", 1, ["cdxj"], "old-pull")["items"]
            manifest, original, _ = delivery(queue, item, "old-worker")
            queue.complete("old-worker", item["token"], manifest, original)
            completed = tuple(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (item["id"],)).fetchone())
            cursor = json.loads(queue.db.execute("SELECT value FROM source_queue_settings WHERE key='file_feed_cursor'").fetchone()[0])
            cursor.pop("binding_revision")
            with queue.db:
                queue.db.execute("UPDATE source_queue_settings SET value=? WHERE key='file_feed_cursor'", (json.dumps(cursor),))
                queue.db.execute("UPDATE source_queue_settings SET value='999' WHERE key='document_rowid'")
            monkeypatch.setattr(source_intake, "format_binding", binding)
            upgraded = queue.intake()
            assert upgraded["enqueued"] == 1 and upgraded["blocked"] == 1
            assert tuple(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (item["id"],)).fetchone()) == completed
            assert queue.db.execute("SELECT value FROM source_queue_settings WHERE key='document_rowid'").fetchone()[0] == "999"
            assert queue.summary()["blockers_by_reason"] == {"parser_required": 1}
            assert queue.claim("old-worker", 1, ["cdxj"], "old-capabilities")["items"] == []
            new, = queue.claim("new-worker", 1, ["cdx"], "new-capabilities")["items"]
            assert new["task"]["source_url"].endswith("new.cdx")
            assert queue.intake()["changed_candidates"] == 0
        assert frontier.db.execute("SELECT state FROM source_candidates WHERE url LIKE '%closed.arc'").fetchone()[0] == "deferred"
