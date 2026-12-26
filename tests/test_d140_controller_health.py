"""Exercise the controller read path against live-format, isolated journals."""
import time
import threading

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cloud, operations, portal
from creeperman.d140.cli import Node
from creeperman.d140.common import database, decode, save, wire
from d140_support import Fleet
from test_d140_cloud import setup_controller
from test_d140_portal import config


def test_current_lease_owner_is_distinct_from_unreported_attempts(tmp_path):
    f = Fleet(tmp_path)
    f.enqueue()
    first, = f.central.claim_batch("w", f.claim())["tasks"]
    cfg = config(f)
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE tasks SET lease_until=lease_until+10 WHERE attempt_id=?", (first["attempt_id"],))
    f.now = first["lease_until"] + 1
    def counts():
        return portal.snapshot(cfg, tmp_path / "fleet.json", age=0, now=f.now)["sample"]["totals"]
    assert counts()["inflight"] == 1
    f.now += 10
    assert counts()["unreported_expired"] == 1 and counts()["inflight"] == 0
    assert len(f.central.claim_batch("w", f.claim())["tasks"]) == 1
    assert counts()["inflight"] == counts()["unreported_expired"] == 1


def test_controller_config_is_authoritative_and_service_errors_are_aggregate_only(tmp_path, capsys):
    c, _, _, _ = setup_controller(tmp_path)
    path = tmp_path / "node.json"
    # Controller and Frontier may have independent working directories.
    settings = decode(path.read_bytes())
    settings["controller"]["daily_eed_target"] = 23456
    settings["controller"]["followup"] = "stats/follow.sqlite"
    settings["controller"]["private"] = "NEVER-PUBLISH"
    save(tmp_path/"controller.json", {"controller": {"daily_eed_target": 42}})
    save(path, settings, replace=True)
    c = cloud.Controller(path)
    now = time.time()
    save(c.status/"writer.json", dict(state="consumed", at=now-181, total=7))
    save(c.status/"receiver.json", dict(state="busy", at=now-2, reason="SQLITE_BUSY",
          errors=[{"deposit": "NEVER-PUBLISH"}]))
    (c.status/"feedback.json").write_bytes(b"broken")
    c.dashboard()
    page = (c.status/"index.html").read_text("utf8")
    report = decode(page.split('id="data" type="application/json">')[1].split("</script>")[0])["view"]
    assert "NEVER-PUBLISH" not in page
    summary = report["settlement"]
    assert summary["daily_target"] == 23456 and summary["queue"] == summary["awaiting_review"] == 1
    assert summary["writer"]["status"] == "stale"
    assert summary["receiver"]["status"] == "busy" and not summary["receiver"]["ok"]
    with database(c.inbox.path, write=True) as db:
        db.execute("UPDATE incoming SET state='RECEIVED' WHERE state='ACKED'")
        db.execute("UPDATE pull SET request=?", (wire({"secret":"NEVER-PUBLISH"}),))
    # No Controller construction, lock acquisition, WRITER or outbound RPC is required.
    (c.root/"WRITER").rename(c.root/"OFF")
    capsys.readouterr()
    cloud.main(["health", "--config", str(path)])
    raw = capsys.readouterr().out
    assert "NEVER-PUBLISH" not in raw and str(tmp_path) not in raw
    report = decode(raw)
    assert report["inbox"] == dict(awaiting_ack=1, awaiting_review=0, queue=1, ack_replay=True, open_round=False)
    assert report["services"]["receiver"]["errors"] == 1
    assert report["services"]["feedback"]["status"] == "invalid"
    assert report["services"]["dashboard"]["status"] == "missing"
    with database(c.inbox.path, write=True) as db:
        db.execute("UPDATE identity SET value=? WHERE name='inbox-v1'", (wire(["wrong", c.node.kind]),))
    with pytest.raises(ValueError, match="wrong Inbox"):
        operations.health(Node(path))


def test_health_separates_supply_waits_and_does_not_promote_due_tasks(tmp_path):
    c, _, _, f = setup_controller(tmp_path)
    now = f.now
    f.enqueue(name="later", not_before=now+60)
    f.enqueue(name="due", not_before=now+1)
    ids = [f.enqueue(name="retry"+str(i), not_before=now+i) for i in (1, 60)]
    f.central.claim_batch("w", f.claim(limit=0, telemetry={"phase":"outbox_pressure"}))
    (c.spool/"ready"/"producer"/"NEVER-PUBLISH").mkdir(parents=True)
    (c.spool/"registered").mkdir()
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE tasks SET state='DEFERRED' WHERE task_id IN (?,?)", ids)
        db.execute("UPDATE providers SET next_epoch=?", (now+60,))
        db.executemany("INSERT INTO supply_files(name,state) VALUES(?,?)", [
            ("NEVER-PUBLISH", "QUARANTINED"), ("next", "PENDING"), ("old", "DONE")])
        db.execute("INSERT INTO worker_status(node,seen,phase,reserve,usable) VALUES(?,?,?,?,?)",
                   ("peer", now-700, "busy", 0, 1))
    report = operations.health(c.node, now=now+1)
    assert b"NEVER-PUBLISH" not in wire(report)
    assert report["frontier"]["ready"] == report["frontier"]["ready_waiting"] == 1
    assert report["deposits"] == dict(bound=True, ready=dict(status="ok", count=1),
                                      registered=dict(status="ok", count=0))
    assert report["frontier"]["deferred_due"] == report["frontier"]["deferred_waiting"] == 1
    schedule = report["scheduling"]
    assert schedule["workers"]["recent"] == schedule["workers"]["outbox_pressure"] == 1
    assert schedule["pending_files"] == schedule["quarantined_files"] == 1
    assert schedule["providers_waiting"] == 1
    later = operations.health(c.node, now=now+601)
    assert later["frontier"]["deferred_due"] == 2
    assert later["scheduling"]["workers"]["recent"] == later["scheduling"]["providers_waiting"] == 0
    with portal.readonly(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM tasks WHERE state='DEFERRED'").fetchone()[0] == 2
    c.node.values["controller"]["deposits"] = "unbound"
    assert operations.health(c.node)["deposits"] == dict(bound=False)
    assert not (tmp_path/"unbound").exists()


def test_deposit_backlog_is_bounded_and_reports_missing_directories(tmp_path):
    assert operations._deposit_backlog(tmp_path/"missing") == dict(status="missing")
    for i in range(6):
        (tmp_path/"node"/str(i)).mkdir(parents=True)
    assert operations._deposit_backlog(tmp_path, grouped=True, limit=4) == dict(status="truncated", count=3)
    assert operations._deposit_backlog(tmp_path, grouped=True, limit=7) == dict(status="ok", count=6)


def test_feedback_without_optional_annual_lane_and_partial_progress(tmp_path, monkeypatch):
    c, _, _, _ = setup_controller(tmp_path)
    report = c.run("feedback", threading.Event(), once=True)
    assert report["series_enabled"] is False
    assert report["diagnosis"]["state"] == "published" and report["pricing"]["state"] == "off"
    monkeypatch.setattr(c, "frontier", lambda: None)
    results = iter([dict(deposits=2,frames=1,acked=1,errors=[{}]),
                    dict(deposits=0,frames=0,acked=1,errors=[]),
                    dict(deposits=1,frames=0,acked=0,errors=[{}])])
    monkeypatch.setattr(cloud.direct, "absorb", lambda *args, **kwargs: next(results))
    assert [c.receiver()["state"] for _ in range(3)] == ["partial","received","error"]


def test_busy_feedback_keeps_heartbeat_and_retries(tmp_path):
    c = cloud.Controller.__new__(cloud.Controller)
    c.root = c.status = tmp_path
    c.fence = lambda: None
    stop = threading.Event()
    calls = []

    def job():
        if not calls:
            calls.append(1)
            raise cloud.CollectorBusy()
        assert operations.heartbeat(tmp_path, "feedback", time.time())["status"] == "busy"
        stop.set()
        return dict(state="idle", diagnosis={"pending": False})

    c.feedback = job
    c.run("feedback", stop)
    assert operations.heartbeat(tmp_path, "feedback", time.time())["status"] == "idle"
