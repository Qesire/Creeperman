"""An expensive open or unrelated commit must not pin the handoff width to one."""
from types import SimpleNamespace
from creeperman.d140 import edition_rollout as r


def test_mutation_batches_recover_at_ordinary_database_queue_latencies(monkeypatch):
    times = iter([1.2]*10 + [.4]*4 + [3.] + [.4]*6)
    clock = [0.]
    sizes = []
    def migrate(*a, after, limit, **kw):
        clock[0] += next(times)
        sizes.append(limit)
        return dict(version=r.native.version("periodical"), eligible=limit, replaced=limit,
                    previously_blocked=0, skipped_retained=0, paid_requests=0, paid_bytes=0,
                    next_after=after+limit if len(sizes)<21 else None)
    monkeypatch.setattr(r.edition_upgrade, "migrate_v2", migrate)
    monkeypatch.setattr(r, "monotonic", lambda: clock[0])
    monkeypatch.setattr(r, "sleep", lambda t: None)
    receipt = r.rollout(SimpleNamespace(), apply=True, limit=4)
    assert sizes == [4]*5+[2]*5+[1]*5+[2]*5+[3]
    assert receipt["finished"] and receipt["counts"]["replaced"] == sum(sizes)
