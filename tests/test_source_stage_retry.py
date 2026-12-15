from contextlib import closing
import pytest
from creeperman.source_queue import SourceQueue
from creeperman import source_stage_retry as stages
from creeperman.locking import collector_lock
from test_source_queue import delivery, task


@pytest.mark.parametrize("case", ["ok", "expired", "wrong_worker", "different", "mutated", "busy", "existing", "other_phase", "concurrent_loss"])
def test_stage_retry(tmp_path, case, monkeypatch):
    with closing(SourceQueue(tmp_path / "hub", lease_seconds=5, clock=lambda: 100)) as q:
        job, _ = q.enqueue(task())
        first, = q.claim("old", 1, ["cdxj"], "1")["items"]
        manifest, cache, data = delivery(q, first, "old")
        sha = manifest["result"]["sha256"]
        old = q.upload_path(first["token"], sha, "old")
        q.fail("old", first["token"], "fixture", retry_after=0, phase="parse" if case == "other_phase" else "review")
        q.clock = lambda: 101
        name = "alternate" if case == "wrong_worker" else "old"
        second, = q.claim(name, 1, ["cdxj"], "2")["items"]
        new = q.upload_path(second["token"], sha, name)
        def recover(apply=True):
            return stages.resume(q.state, "other" if case=="different" else job, first["token"], sha, len(data),
                                 apply=apply, clock=q.clock)
        if case == "expired":
            q.clock = lambda: 111
        if case in {"expired", "wrong_worker", "different", "other_phase"}:
            assert recover() == "no_matching_lease"
        elif case == "mutated":
            old.write_bytes(b"x" * len(data))
            assert recover() == "unverified"
        elif case == "concurrent_loss":
            verify = stages._verified
            def invalidate(*args):
                result = verify(*args)
                q.fail(name, second["token"], "interrupted")
                return result
            monkeypatch.setattr(stages, "_verified", invalidate)
            assert recover() == "changed"
        elif case == "existing":
            new.write_bytes(b"worker prefix")
            assert recover() == "already_present" and new.read_bytes() == b"worker prefix"
        elif case == "busy":
            with collector_lock(str(new) + ".publish"):
                assert recover() == "busy"
        else:
            assert recover(False) == "verified" and old.exists() and not new.exists()
            assert recover() == "resumed" and not old.exists() and new.read_bytes() == data
            assert recover() == "already_present"
            assert q.lease(second["token"], name)["state"] == "leased"
            assert q.complete(name, second["token"], manifest, cache)["status"] == "committed"
            return
        assert old.is_file()
        assert case == "existing" or not new.exists()
