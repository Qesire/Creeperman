"""Discovery wakeups track consumption, per destination and per observed cycle."""
from types import SimpleNamespace

from creeperman.d140 import cli, gate, publication
from creeperman.d140.common import database
from d140_support import Fleet
from test_d140_publication import enabled


def test_leases_scale_replenishment_and_decay_without_treating_idle_or_old_nodes_as_demand(tmp_path):
    f = enabled(Fleet(tmp_path))
    front = f.central
    front.discovery = dict(low=2, high=6, online_s=600)
    front.idle_seconds = 45
    with database(front.path, write=True) as db:
        def depth():
            return publication.cover(front, db, f.now, ["w", "peer"], "periodical")
        for node, n, grants in (("old", 120, 12), ("w", 60, 3), ("peer", 500, 0)):
            db.executemany("INSERT INTO claim_samples VALUES(?,?,?,NULL,1,0)",
                           [(f.now - 44, node, grants)] * n)
        assert depth() == (45, 90)
        db.execute("INSERT INTO publication_runs VALUES(?,5000,48,40,4,120)", (f.now-1,))
        db.execute("""INSERT INTO discovery_attempts(attempt_id,issued,reported,lane)
                   VALUES('a',?,?,'periodical')""", (f.now-11, f.now-1))
        assert depth() == (60, 120)
        f.now += 100
        assert depth() == (2, 6)


def test_different_metadata_targets_can_wake_without_claiming_an_http_grant(monkeypatch):
    calls = []
    def demand(f, db, at, caps, nodes, rooms, p, *, lane):
        calls.append((lane, p, sorted(nodes)))
        return (7, "needed") if p == "source-b" else (0, "buffered")
    monkeypatch.setattr(publication, "demand", demand)
    monkeypatch.setattr(gate.dispatch, "refresh", lambda *a: None)
    monkeypatch.setattr(gate, "online", lambda *a, **k: ({"x":["text"],"y":["text"]},
                        {"x":{"denied":["source-b"]},"y":{"denied":[]}}))
    cfg = SimpleNamespace(publisher=True, discovery={}, providers={"source-a": {}, "source-b": {}})
    args = dict(lane="catalog", formats=["text"], destinations=["source-a", "source-b"], scratch=1, output=1)
    assert gate._demand(cfg, None, 100, args) == (7, "needed")
    assert calls == [("catalog", "source-a", ["x","y"]), ("catalog", "source-b", ["y"])]
    assert gate._demand(cfg, None, 100, dict(args, url="https://example.org",provider="source-a")) == (0,"buffered")
    assert len(calls) == 3
    assert .5 <= cli._delay("discover", {"state":"awaiting_supply", "poll_after_s":.5}) < .6
    assert cli._delay("discover", {"state":"cooldown", "retry_after_s":247}) >= 247
