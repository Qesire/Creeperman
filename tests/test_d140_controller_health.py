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


def test_feedback_without_optional_annual_lane_and_partial_progress(tmp_path, monkeypatch):
    c, _, _, _ = setup_controller(tmp_path)
    report = c.run("feedback", threading.Event(), once=True)
    assert report["series_enabled"] is False
    assert report["diagnosis"]["state"] == "published" and report["pricing"]["state"] == "off"
    monkeypatch.setattr(c, "frontier", lambda: None)
    results = iter([dict(deposits=2,frames=1,acked=1,errors=[{}]),
                    dict(deposits=0,frames=0,acked=1,errors=[]),
                    dict(deposits=1,frames=0,acked=0,errors=[{}])])
    monkeypatch.setattr(cloud.direct, "absorb", lambda *args: next(results))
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
