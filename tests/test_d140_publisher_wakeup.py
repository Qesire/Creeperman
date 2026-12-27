"""Observation wakes the supplier, but cannot reserve HTTP or shorten a cooldown."""
from types import SimpleNamespace

import pytest

from creeperman import source_network
from creeperman.d140 import cli, gate, history
from creeperman.d140.common import MIB, database, save
from d140_support import responses
from test_d140_publisher_feed import make, setup


@pytest.mark.parametrize("initially_online", [True, False])
def test_detects_new_html_worker_and_cannot_issue_a_grant(tmp_path, monkeypatch, initially_online):
    hub, worker, inbox, out, now = setup(tmp_path)
    feed = make(tmp_path, hub, responses())
    assert feed.tick()["state"] == "no_online_capacity"
    deadline = now[0]+300
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET next_epoch=?", (deadline,))
    if initially_online:
        worker.tick()
    sleeps = []

    def sleep(delay):
        sleeps.append(delay)
        assert len(sleeps) <= 3
        if len(sleeps) == 2:
            worker.tick()

    monkeypatch.setattr(cli, "time", SimpleNamespace(monotonic=lambda: 1+sum(sleeps), sleep=sleep))
    cli._wait_publisher(feed, 100, None)
    assert sleeps == ([] if initially_online else [.25, .25])
    result = feed.tick()
    assert result["state"] in ("provider_wait", "cooldown") and not result["created"]
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] == deadline
    worker.close()


def test_unrelated_commit_and_paused_worker_do_not_wake_publisher(tmp_path, monkeypatch):
    hub, worker, inbox, out, now = setup(tmp_path)
    feed = make(tmp_path, hub, responses())
    stop = tmp_path/"stop"
    checks = []
    original = gate._demand

    def check(*args, **opts):
        assert opts["observe_pages"]
        assert args[1].execute("PRAGMA query_only").fetchone()[0]
        checks.append(True)
        return original(*args, **opts)

    monkeypatch.setattr(gate, "_demand", check)
    sleeps = []

    def sleep(delay):
        sleeps.append(delay)
        if len(sleeps) == 2:
            worker.tick(paused=True)
        if len(sleeps) == 5:
            stop.touch()

    monkeypatch.setattr(cli, "time", SimpleNamespace(monotonic=lambda: 1+sum(sleeps), sleep=sleep))
    cli._wait_publisher(feed, 100, stop)
    assert len(sleeps) == 5 and len(checks) == 2
    assert not feed.owner.journal.exists()
    worker.close()


def test_provider_wait_and_cooldown_never_take_local_shortcut(monkeypatch, tmp_path):
    args = SimpleNamespace(command="publisher-feed", stop_file=tmp_path/"stop", pause_file=None, continuous=True)
    for state in ("provider_wait","cooldown","incomplete","replenishing"):
        calls = []
        def sleep(delay):
            calls.append(delay)
            if len(calls) >= 5:
                args.stop_file.touch()

        monkeypatch.setattr(cli, "time", SimpleNamespace(monotonic=lambda: sum(calls), sleep=sleep, time=lambda: 10))
        cli._run(lambda: dict(state=state, poll_after_s=9, wave={"until": 9}), args, publisher=object())
        assert sum(calls) == 5
        args.stop_file.unlink()


def test_old_provider_history_charged_once_before_publisher_start(tmp_path):
    queue = tmp_path/"legacy.sqlite"
    with database(queue, write=True, schema=source_network.DDL) as db:
        db.execute("INSERT INTO source_network_hosts VALUES(?,?,?,?)",
                   ("dir.pastinter.net", 1000, 5000000000, 7))
    history.inventory(tmp_path/"history", {"queue": queue}, data_kind="recorded")
    cfg = tmp_path/"config.json"
    save(cfg, dict(role="frontier", state="hub", isolation="old_provider_paused", data_kind="recorded",
        supply=dict(history="history"),
        frontier=dict(workers={"d":["discovery"], "w":["html"]}, consumer_id="pc",
            providers={"p":dict(hosts=["dir.pastinter.net"], window_seconds=3600, requests=4, bytes=16*MIB,
                                interval_s=3)},
            discovery=dict(node="d", low=1, high=2, publisher_provider="p",
                           providers={"p":dict(requests_max=2, bytes_max=6*MIB)})),
        publisher_feed=dict(root="live", terms={"zh":["中学"]}, provider="p", shared_inputs=True, max_pending=6)))
    for _ in range(2):
        cli.main(["--config", str(cfg), "publisher-feed", "--acquire"])
    with database(cli.Node(cfg).frontier().path) as db:
        row = db.execute("SELECT next_epoch,interval FROM providers WHERE provider='p'").fetchone()
        assert tuple(row) == (5000000000, 7)
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
