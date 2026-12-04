"""Deterministic writer handoff tests without scheduler races or sleeps."""
from contextlib import closing

import pytest

from relevance_fixtures import target_task

from creeperman.source_queue import SourceQueue


class WriterHandoff:
    """Release a real peer writer immediately before the claimant can acquire it."""
    def __init__(self, connection, before_writer):
        self.connection = connection
        self.before_writer = before_writer

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def __enter__(self):
        self.connection.__enter__()
        return self

    def __exit__(self, *args):
        return self.connection.__exit__(*args)

    def execute(self, statement, *args, **kwargs):
        if statement.strip().upper() == "BEGIN IMMEDIATE" and self.before_writer is not None:
            callback, self.before_writer = self.before_writer, None
            callback()
        return self.connection.execute(statement, *args, **kwargs)


@pytest.mark.parametrize("newly_available", [False, True])
def test_claim_samples_time_after_writer_handoff_for_eligibility_and_full_lease(tmp_path, newly_available):
    clock = [100.0]
    with closing(SourceQueue(tmp_path, lease_seconds=20, clock=lambda: clock[0])) as claimant, \
            closing(SourceQueue(tmp_path, lease_seconds=20, clock=lambda: clock[0])) as writer:
        job, _ = claimant.enqueue(target_task({"source_id": "fixture", "source_url": "https://fixture.example/captures.cdxj",
                                  "origin_family": "fixture", "format": "cdxj"}))
        writer.db.execute("BEGIN IMMEDIATE")

        def release_writer():
            assert writer.db.in_transaction
            clock[0] = 130.0
            if newly_available:
                # Model the previous owner's handoff/retry becoming eligible
                # at the new time, after the claim has already been requested.
                writer.db.execute("UPDATE source_jobs SET available=? WHERE id=?", (clock[0], job))
            writer.db.commit()

        raw = claimant.db
        claimant.db = WriterHandoff(raw, release_writer)
        try:
            item, = claimant.claim("next-worker", 1, ["cdxj"], "next-pull")["items"]
            assert item["id"] == job
            lease = raw.execute("SELECT started,until_epoch,status FROM source_leases WHERE token=?", (item["token"],)).fetchone()
            assert lease["started"] == clock[0] == 130.0
            assert lease["until_epoch"] == item["lease_until"] == clock[0] + 20
            assert lease["status"] == "leased"
            assert claimant.lease(item["token"], "next-worker")["id"] == job
        finally:
            claimant.db = raw
            writer.db.rollback()
