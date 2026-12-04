"""Original custody uses real small files and isolated SQLite, never live data."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
from pathlib import Path
import threading

import pytest

from relevance_fixtures import target_task

from creeperman import source_cache
from creeperman.source_execution import parse_bytes
from creeperman.source_queue import SourceQueue
from test_source_queue import CDX


def stored(tmp_path, worker, raw=b"synthetic original\n"):
    root = tmp_path / worker / "objects"
    root.mkdir(parents=True, exist_ok=True)
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    path = root / ref["sha256"]
    path.write_bytes(raw)
    return ref, {**ref, "worker": worker, "path": str(path.resolve())}, root


def register(queue, ref, cache, identity, job=None):
    with queue.db:
        source_cache.register(queue.db, ref, cache, receipt_id=identity, now=queue.clock(), job=job)


def task(ref, name="original"):
    return target_task({"source_id": "synthetic-custody-" + name, "origin_family": "synthetic-custody-fixture",
            "source_url": "https://source.example.org/" + name + ".tar.gz", "format": "archive-tar",
            "expected_bytes": ref["bytes"], "checksums": {"sha256": ref["sha256"]}})


def legacy_custody_job(queue, ref):
    """A relevant old parse lacking a durable completion proof still needs custody.

    This deliberately models the legacy persisted state, not a successful new
    consumer result. New fully committed results use consumed release instead.
    """
    identity, _ = queue.enqueue(task(ref, "legacy-custody-" + ref["sha256"]))
    with queue.db:
        queue.db.execute("UPDATE source_jobs SET state='parsed' WHERE id=?", (identity,))
    return identity


def take(queue, worker, available=10000, pull="first", count=1, formats=None):
    return queue.claim(worker, count, formats or ["archive-tar"], pull, {"available_bytes": available})


def test_only_configured_direct_hash_paths_can_be_served(tmp_path):
    ref, cache, root = stored(tmp_path, "azure")
    location = {"sha": ref["sha256"], "bytes": ref["bytes"], "path": cache["path"], "state": "present"}
    assert source_cache.local_path(location, [root]) == Path(cache["path"])
    assert source_cache.local_path(location, []) is None
    assert source_cache.local_path(location, [root.parent]) is None
    assert source_cache.local_path({**location, "bytes": ref["bytes"] + 1}, [root]) is None
    assert source_cache.local_path({**location, "state": "released"}, [root]) is None
    elsewhere = root / "unbound-name"
    elsewhere.write_bytes(Path(cache["path"]).read_bytes())
    assert source_cache.local_path({**location, "path": str(elsewhere)}, [root]) is None


def test_concurrent_pressure_never_authorizes_all_verified_copies_for_release(tmp_path):
    ref, azure, azure_root = stored(tmp_path, "azure")
    _, aws, aws_root = stored(tmp_path, "aws")
    state, roots = tmp_path / "hub", [azure_root, aws_root]
    with closing(SourceQueue(state, original_roots=roots)) as queue:
        register(queue, ref, azure, "azure-original")
        register(queue, ref, aws, "aws-copy")
    barrier = threading.Barrier(2)

    def pressure(worker):
        with closing(SourceQueue(state, original_roots=roots)) as queue:
            barrier.wait(timeout=10)
            return worker, source_cache.maintain(queue, worker, 1, [])

    with ThreadPoolExecutor(2) as workers:
        replies = list(workers.map(pressure, ["azure", "aws"]))
    releases = [(worker, item) for worker, reply in replies for item in reply["releases"]]
    assert len(releases) == 1
    donor, release = releases[0]
    with closing(SourceQueue(state, original_roots=roots)) as queue:
        assert dict(queue.db.execute("SELECT state,count(*) FROM source_cache_locations GROUP BY state")) == {
            "present": 1, "releasing": 1}
        assert source_cache.maintain(queue, release["receiver"]["worker"], 1, [])["releases"] == []
        Path(release["path"]).unlink()  # Model the authorized donor's local delete.
        assert source_cache.release_complete(queue, donor, ref["sha256"], release["path"], release["release_id"]) == {"status": "released"}
        assert source_cache.release_complete(queue, donor, ref["sha256"], release["path"], release["release_id"]) == {"status": "released"}
        register(queue, ref, azure if donor == "azure" else aws, donor + ("-original" if donor == "azure" else "-copy"))
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE worker=?", (donor,)).fetchone()[0] == "released"
        assert Path(release["receiver"]["path"]).read_bytes() == b"synthetic original\n"


def test_release_receipt_replay_cannot_change_worker_sha_or_path(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        release, = source_cache.maintain(queue, "azure", 1, [])["releases"]
        for worker, sha, path in (("aws", ref["sha256"], azure["path"]),
                                   ("azure", "0" * 64, azure["path"]),
                                   ("azure", ref["sha256"], aws["path"])):
            with pytest.raises(ValueError, match="mismatch"):
                source_cache.release_complete(queue, worker, sha, path, release["release_id"])
        assert Path(azure["path"]).exists() and Path(aws["path"]).exists()


def test_busy_original_is_not_authorized_for_release_and_pending_action_replays(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        assert source_cache.maintain(queue, "azure", 1, [ref["sha256"]])["releases"] == []
        first = source_cache.maintain(queue, "azure", 1, [])
        assert len(first["releases"]) == 1
        assert source_cache.maintain(queue, "azure", 0, []) == first
        assert source_cache.maintain(queue, "azure", 1, [ref["sha256"]])["releases"] == []


def test_handoff_preserves_task_and_admits_observed_workspace_without_new_failure(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        identity, _ = queue.enqueue(task(ref))
        first, = take(queue, "azure")["items"]
        before = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0]
        queue.acquired("azure", first["token"], ref, azure)
        original_receipt = queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (identity,)).fetchone()[0]
        assert source_cache.handoff(queue, "azure", first["token"], workspace_bytes=30) == {"status": "handed_off"}
        rejected = take(queue, "aws", available=ref["bytes"] + 29)
        assert rejected["items"] == []
        assert rejected["storage"]["smallest_required_bytes"] == ref["bytes"] + 30
        second, = take(queue, "aws", available=ref["bytes"] + 30, pull="fits")["items"]
        assert second["id"] == identity and second["workspace_bytes"] == 30
        assert second["original_transfer"] == {**ref, "worker": "azure", "hub_readable": True}
        assert source_cache.handoff(queue, "azure", first["token"], workspace_bytes=30) == {"status": "handed_off"}
        assert queue.lease(second["token"], "aws")["token"] == second["token"]
        with pytest.raises(ValueError, match="changed on replay"):
            source_cache.handoff(queue, "azure", first["token"], workspace_bytes=31)
        assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0] == before
        assert queue.db.execute("SELECT body FROM source_acquisitions WHERE job=?", (identity,)).fetchone()[0] == original_receipt
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 0
        assert Path(azure["path"]).exists()


def test_original_owner_needs_workspace_capacity_but_no_second_original_allocation(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        queue.enqueue(task(ref))
        first, = take(queue, "azure")["items"]
        queue.acquired("azure", first["token"], ref, azure)
        source_cache.handoff(queue, "azure", first["token"], workspace_bytes=30)
        reply = take(queue, "azure", available=30, pull="retry-local")
        assert len(reply["items"]) == 1
        assert reply["storage"]["committed_original_bytes"] == 0
        assert reply["storage"]["committed_workspace_bytes"] == 30


def test_release_recheck_uses_current_receiver_without_mutating_durable_grant(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    _, windows, _ = stored(tmp_path, "windows")
    clock = [100.0]
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root], clock=lambda: clock[0])) as queue:
        register(queue, ref, azure, "original")
        register(queue, ref, aws, "first-copy")
        grant, = source_cache.maintain(queue, "azure", 1, [])["releases"]
        assert grant["receiver"]["worker"] == "aws"
        clock[0] = 101
        register(queue, ref, windows, "new-copy")
        checked = source_cache.release_check(queue, "azure", ref["sha256"], azure["path"], grant["release_id"])
        assert checked["allowed"] is True and checked["receiver"]["worker"] == "windows"
        # The safe-point proof can be newer than the initial authorization.
        # An ACK retry must still replay the exact grant saved by the donor.
        assert source_cache.maintain(queue, "azure", 0, [])["releases"] == [grant]


@pytest.mark.parametrize("kind", ["transfer", "business"])
def test_unavailable_ack_replay_and_late_old_report_do_not_invalidate_new_copy(tmp_path, kind):
    ref, donor, root = stored(tmp_path, "donor")
    _, receiver, _ = stored(tmp_path, "receiver")
    clock = [100.0]
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root], clock=lambda: clock[0])) as queue:
        if kind == "transfer":
            register(queue, ref, donor, "donor-original", job=legacy_custody_job(queue, ref))
            source_cache.maintain(queue, "donor", 1, [])
            item = source_cache.transfer_claim(queue, "receiver", ref["bytes"], "copy")["item"]
            clock[0] = 101
            source_cache.transfer_complete(queue, "receiver", item["token"], ref, receiver)
            binding = {"transfer_token": item["token"]}
        else:
            queue.enqueue(task(ref))
            item, = take(queue, "receiver")["items"]
            clock[0] = 101
            queue.acquired("receiver", item["token"], ref, receiver)
            binding = {"lease_token": item["token"]}
        clock[0] = 102
        assert source_cache.unavailable(queue, "receiver", ref, receiver["path"], "missing", "first", **binding) == {"status": "unavailable"}
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE worker='receiver'").fetchone()[0] == "unavailable"
        clock[0] = 103
        register(queue, ref, receiver, "new-verified-copy")
        clock[0] = 104
        source_cache.unavailable(queue, "receiver", ref, receiver["path"], "missing", "first", **binding)
        source_cache.unavailable(queue, "receiver", ref, receiver["path"], "old observation delivered later", "late", **binding)
        state = queue.db.execute("SELECT state,receipt_id FROM source_cache_locations WHERE worker='receiver'").fetchone()
        assert tuple(state) == ("present", "new-verified-copy")


def test_late_unavailable_preserves_authorized_and_completed_release_state(tmp_path):
    ref, donor, root = stored(tmp_path, "donor")
    _, receiver, _ = stored(tmp_path, "receiver")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, donor, "donor-original", job=legacy_custody_job(queue, ref))
        source_cache.maintain(queue, "donor", 1, [])
        item = source_cache.transfer_claim(queue, "receiver", ref["bytes"], "copy")["item"]
        source_cache.transfer_complete(queue, "receiver", item["token"], ref, receiver)
        grant, = source_cache.maintain(queue, "receiver", 1, [])["releases"]
        source_cache.unavailable(queue, "receiver", ref, receiver["path"], "old missing report", "authorized",
                                 transfer_token=item["token"])
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE worker='receiver'").fetchone()[0] == "releasing"
        Path(receiver["path"]).unlink()
        source_cache.release_complete(queue, "receiver", ref["sha256"], receiver["path"], grant["release_id"])
        source_cache.unavailable(queue, "receiver", ref, receiver["path"], "old missing report", "after-release",
                                 transfer_token=item["token"])
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE worker='receiver'").fetchone()[0] == "released"


def test_unavailable_business_lease_cannot_invalidate_an_unrelated_original(tmp_path):
    ref, receiver, _ = stored(tmp_path, "receiver")
    unrelated, other, _ = stored(tmp_path, "receiver", b"a different immutable original")
    clock = [100.0]
    with closing(SourceQueue(tmp_path / "hub", clock=lambda: clock[0])) as queue:
        register(queue, unrelated, other, "unrelated-copy")
        clock[0] = 101
        queue.enqueue(task(ref))
        item, = take(queue, "receiver")["items"]
        queue.acquired("receiver", item["token"], ref, receiver)
        with pytest.raises(ValueError, match="original|source|lease"):
            source_cache.unavailable(queue, "receiver", unrelated, other["path"], "missing", "unrelated",
                                     lease_token=item["token"])
        assert queue.db.execute("SELECT state FROM source_cache_locations WHERE sha=?", (unrelated["sha256"],)).fetchone()[0] == "present"


def test_transfer_requires_real_local_donor_and_receiving_capacity_then_replays_ack(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a", job=legacy_custody_job(queue, ref))
        assert source_cache.transfer_claim(queue, "aws", ref["bytes"], "none")["item"] is None
        source_cache.maintain(queue, "azure", 1, [])
        assert source_cache.transfer_claim(queue, "aws", ref["bytes"] - 1, "too-small")["item"] is None
        reply = source_cache.transfer_claim(queue, "aws", ref["bytes"], "copy")
        item = reply["item"]
        assert item["input"] == ref
        assert source_cache.transfer_claim(queue, "aws", 0, "copy") == reply
        assert source_cache.transfer_claim(queue, "windows", ref["bytes"], "another")["item"] is None
        assert source_cache.maintain(queue, "azure", 1, [])["releases"] == []  # Lease is not custody.
        _, aws, _ = stored(tmp_path, "aws", Path(azure["path"]).read_bytes())
        with pytest.raises(ValueError, match="binding changed"):
            source_cache.transfer_complete(queue, "aws", item["token"], {**ref, "bytes": ref["bytes"] + 1}, aws)
        assert source_cache.transfer_complete(queue, "aws", item["token"], ref, aws) == {"status": "committed"}
        assert source_cache.transfer_complete(queue, "aws", item["token"], ref, aws) == {"status": "duplicate"}
        assert source_cache.transfer_claim(queue, "aws", ref["bytes"], "copy") == {"item": None, "status": "committed"}
        assert len(source_cache.maintain(queue, "azure", 1, [])["releases"]) == 1
        assert source_cache.available_path(queue.db, ref["sha256"], [root]) is None  # No new stream from a releasing donor.


def test_expired_transfer_can_record_factual_copy_without_renewing_old_lease(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    clock = [100.0]
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root], clock=lambda: clock[0], lease_seconds=5)) as queue:
        register(queue, ref, azure, "a", job=legacy_custody_job(queue, ref))
        source_cache.maintain(queue, "azure", 1, [])
        item = source_cache.transfer_claim(queue, "aws", ref["bytes"], "copy")["item"]
        clock[0] = 106
        assert source_cache.transfer_renew(queue, "aws", item["token"]) == {"status": "stale"}
        _, aws, _ = stored(tmp_path, "aws")
        assert source_cache.transfer_complete(queue, "aws", item["token"], ref, aws) == {"status": "committed"}
        assert queue.db.execute("SELECT until_epoch FROM source_cache_transfers WHERE token=?", (item["token"],)).fetchone()[0] == 105


def test_missing_local_receiver_cannot_authorize_deletion_of_last_real_copy(tmp_path):
    ref, azure, azure_root = stored(tmp_path, "azure")
    _, aws, aws_root = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[azure_root, aws_root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        Path(aws["path"]).unlink()
        assert source_cache.maintain(queue, "azure", 1, [])["releases"] == []
        assert Path(azure["path"]).read_bytes() == b"synthetic original\n"


def test_authorization_replay_rechecks_local_receiver_loss(tmp_path):
    ref, azure, azure_root = stored(tmp_path, "azure")
    _, aws, aws_root = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[azure_root, aws_root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        assert len(source_cache.maintain(queue, "azure", 1, [])["releases"]) == 1
        # The donor has not acted yet; a later retry must not reuse an invalid
        # proof merely because the first authorization was durable.
        Path(aws["path"]).unlink()
        assert source_cache.maintain(queue, "azure", 1, [])["releases"] == []
        assert Path(azure["path"]).exists()


def test_new_copy_receipt_cannot_repoint_an_outstanding_delete_authorization(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        release, = source_cache.maintain(queue, "azure", 1, [])["releases"]
        moved = tmp_path / "relocated" / ref["sha256"]
        moved.parent.mkdir()
        moved.write_bytes(Path(azure["path"]).read_bytes())
        later = {**azure, "path": str(moved.resolve())}
        register(queue, ref, later, "later-receipt", job="another-job")
        row = queue.db.execute("SELECT path,receipt_id,state FROM source_cache_locations WHERE worker='azure'").fetchone()
        assert tuple(row) == (azure["path"], "a", "releasing")
        assert json.loads(queue.db.execute("SELECT body FROM source_cache_receipts WHERE id='later-receipt'").fetchone()[0])["raw_cache"] == later
        assert queue.db.execute("SELECT 1 FROM source_cache_jobs WHERE job='another-job' AND sha=?", (ref["sha256"],)).fetchone()
        source_cache.release_complete(queue, "azure", ref["sha256"], release["path"], release["release_id"])
        assert moved.exists()


def test_migrated_remote_receipt_is_not_current_proof_for_automatic_release(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "migrated:historic-job:" + ref["sha256"])
        assert source_cache.maintain(queue, "azure", 1, [])["releases"] == []
        register(queue, ref, aws, "fresh-verified-copy")
        assert len(source_cache.maintain(queue, "azure", 1, [])["releases"]) == 1


def test_remote_only_original_waits_for_holder_instead_of_new_provider_download(tmp_path):
    ref, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub")) as queue:
        identity, _ = queue.enqueue(task(ref))
        item, = take(queue, "aws")["items"]
        queue.acquired("aws", item["token"], ref, aws)
        source_cache.handoff(queue, "aws", item["token"])
        assert take(queue, "azure")["items"] == []
        holder, = take(queue, "aws", available=0, pull="holder-local")["items"]
        assert holder["id"] == identity
        assert holder["original_transfer"] == {**ref, "worker": "aws", "hub_readable": False}
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions WHERE job=?", (identity,)).fetchone()[0] == 1


def test_server_protects_new_lease_even_if_worker_busy_snapshot_predates_claim(tmp_path, monkeypatch):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    state = tmp_path / "hub"
    with closing(SourceQueue(state, original_roots=[root])) as queue:
        identity, _ = queue.enqueue(task(ref))
        register(queue, ref, azure, "a", job=identity)
        register(queue, ref, aws, "b")
        item = queue._item
        between = []

        def interleaved(token, worker):
            # claim's admission transaction has committed, but its response
            # descriptor has not yet been built. The old busy list is empty.
            with closing(SourceQueue(state, original_roots=[root])) as maintenance:
                between.append(source_cache.maintain(maintenance, "azure", 1, []))
            return item(token, worker)

        monkeypatch.setattr(queue, "_item", interleaved)
        claimed, = take(queue, "azure", available=0)["items"]
        assert between == [{"releases": []}]
        assert claimed["original_transfer"] == {**ref, "worker": "azure", "hub_readable": True}


def test_claim_response_retains_known_original_binding_if_local_copy_disappears_after_admission(tmp_path, monkeypatch):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    state = tmp_path / "hub"
    with closing(SourceQueue(state, original_roots=[root])) as queue:
        identity, _ = queue.enqueue(task(ref))
        register(queue, ref, azure, "a", job=identity)
        register(queue, ref, aws, "b")
        item = queue._item

        def interleaved(token, worker):
            with closing(SourceQueue(state, original_roots=[root])) as maintenance, maintenance.db:
                maintenance.db.execute("UPDATE source_cache_locations SET state='lost' WHERE worker='azure'")
            return item(token, worker)

        monkeypatch.setattr(queue, "_item", interleaved)
        claimed, = take(queue, "azure", available=0)["items"]
        assert claimed["original_transfer"]["sha256"] == ref["sha256"]
        assert claimed["original_transfer"]["bytes"] == ref["bytes"]
        assert claimed["original_transfer"]["hub_readable"] is False
        # Loss of a usable route must not turn an acquired source back into
        # an unbound publisher request.
        assert claimed["task"]["source_url"] == task(ref)["source_url"]


def test_unparsed_original_uses_business_handoff_and_donor_survives_until_parser_commit(tmp_path):
    ref, azure, root = stored(tmp_path, "azure", CDX)
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        queue.enqueue({**task(ref), "format": "cdxj"})
        item, = take(queue, "azure", formats=["cdxj"])["items"]
        queue.acquired("azure", item["token"], ref, azure)
        source_cache.handoff(queue, "azure", item["token"], workspace_bytes=30)
        source_cache.maintain(queue, "azure", 30, [])
        # Storage-only copies cannot strand an unparsed input. Business claims
        # know the receiver's parser formats and observed workspace requirement.
        assert source_cache.transfer_claim(queue, "aws", ref["bytes"] + 29, "no-workspace")["item"] is None
        assert source_cache.transfer_claim(queue, "aws", ref["bytes"] + 30, "storage-only")["item"] is None
        assert take(queue, "aws", available=ref["bytes"] + 30)["items"] == []  # no CDX parser advertised
        assert take(queue, "aws", available=ref["bytes"] + 29, pull="too-small", formats=["cdxj"])["items"] == []
        claimed, = take(queue, "aws", available=ref["bytes"] + 30, pull="fits", formats=["cdxj"])["items"]
        _, aws, _ = stored(tmp_path, "aws", Path(azure["path"]).read_bytes())
        queue.acquired("aws", claimed["token"], ref, aws)
        assert source_cache.maintain(queue, "azure", 1, [])["releases"] == []
        manifest, data = parse_bytes({**claimed["task"], "input": ref}, CDX)
        queue.upload_path(claimed["token"], manifest["result"]["sha256"], "aws").write_bytes(data)
        assert queue.complete("aws", claimed["token"], manifest, aws)["status"] == "committed"
        release, = source_cache.maintain(queue, "azure", 1, [], release_consumed=False)["releases"]
        assert release["receiver"]["worker"] == "aws"
        assert Path(azure["path"]).read_bytes() == Path(aws["path"]).read_bytes() == CDX


def test_existing_verified_replica_uses_release_instead_of_third_storage_copy(tmp_path):
    ref, azure, root = stored(tmp_path, "azure")
    _, aws, _ = stored(tmp_path, "aws")
    with closing(SourceQueue(tmp_path / "hub", original_roots=[root])) as queue:
        register(queue, ref, azure, "a")
        register(queue, ref, aws, "b")
        source_cache.maintain(queue, "azure", 1, [ref["sha256"]])
        assert source_cache.transfer_claim(queue, "windows", ref["bytes"], "no-third-copy")["item"] is None
        release, = source_cache.maintain(queue, "azure", 1, [])["releases"]
        assert release["receiver"]["worker"] == "aws"
