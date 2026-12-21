"""No occupancy after a final timeout, no refunds on an unknown read."""
from d140_support import Fleet
from test_d140_publication import enabled, reserve, release, sample
from creeperman.d140 import gate
from creeperman.d140.common import database, MIB


def closed(f, attempt, **kwargs):
    cost = dict(sample(), unknown=True, requests=1, bytes=5, last_status=404)
    cost.update(kwargs)
    row = dict(provider="provider", requests_max=2, bytes_max=MIB, reuse=None,
               attempt_id=attempt, window=int(f.now // 3600))
    with database(f.central.path, write=True) as db:
        gate.reconcile(db, row, cost, f.now, "provider", reason="network_TimeoutError")


def test_only_bounded_budget_clips_lease_on_the_hour(tmp_path):
    for k, budget in enumerate((None, 30)):
        root = tmp_path / str(k)
        root.mkdir()
        f = enabled(Fleet(root), requests=budget)
        f.now = 3599
        _, grant = reserve(f, "a")
        assert grant["expires_at"] == (3659 if budget is None else 3600)
        f.now = 3601
        if budget is None:
            # An unlimited grant remains in flight through accounting rollover.
            assert not reserve(f, "competing")
            release(f, "a", sample())
            assert reserve(f, "next")


def test_bounded_ocr_lanes_only_in_automatic_mixed_mode():
    from types import SimpleNamespace
    from creeperman.d140 import channels
    from creeperman.d140.common import DEFAULT_LIMITS
    node = SimpleNamespace(values=dict(concurrency="auto", memory_reserve=80*MIB,
                                      capabilities=["periodical", "pdf"]), limits=DEFAULT_LIMITS)
    mixed, parsing, general = channels.layout(node, memory=560*MIB, cores=2)
    assert (mixed, parsing, general) == (10, 1, 2)
    assert channels.layout(node, memory=100*MIB, cores=2) == (1, 1, 1)
    node.values["concurrency"] = 4
    assert channels.layout(node, memory=560*MIB, cores=2) == (4, 1, 4)
    node.values.update(concurrency="auto", capabilities=["pdf"])
    assert channels.layout(node, memory=560*MIB, cores=2) == (5, 1, 5)


def test_completed_timeout_is_not_a_live_socket(tmp_path):
    f = enabled(Fleet(tmp_path))
    assert reserve(f, "first")
    closed(f, "first")
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (2, MIB)
        assert not db.execute("SELECT 1 FROM origin_grants").fetchone()
    assert reserve(f, "next")
    closed(f, "next")
    assert not reserve(f, "backoff")
    f.now += 15
    assert reserve(f, "backoff")
    closed(f, "backoff", last_status=429, retry_after_s=123)
    f.now += 100
    assert not reserve(f, "still-cooling")
    f.now += 24
    assert reserve(f, "retry")


def test_ambiguous_journal_does_not_release_or_refund_the_grant(tmp_path):
    f = enabled(Fleet(tmp_path), requests=3)
    assert reserve(f, "flight")
    assert not reserve(f, "other")
    release(f, "flight", dict(sample(), unknown=True, requests=1, bytes=5))
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 1
    f.now += 61
    assert not reserve(f, "over-budget")
