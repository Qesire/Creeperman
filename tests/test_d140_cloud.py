import threading
from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from test_d140_local import start, receive, current
from test_d140_portal import config
from d140_support import cdx, KIND
from creeperman.d140 import cloud, checkpoint, local, operations, probe, replica
from creeperman.d140.common import save, decode, MIB
from creeperman.d140.inbox import Inbox
from creeperman.locking import collector_lock, CollectorBusy


def setup_controller(tmp):
    f, cfg, old = start(tmp, cold=False)
    receive(f, old, cdx("one.org"))
    local.consume(old, cfg, processes=1)
    receive(f, old, cdx("new.com"), "second")
    folder = tmp/"archives"
    previous = checkpoint.capture(old.root, folder, cfg["source_review"])
    replica.advance(folder, previous, None)
    target = tmp/"restored"
    checkpoint.restore(folder, previous["sha256"], target)
    box = Inbox(target, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    baseline = Path(cfg["baseline"])
    save(baseline/"baseline.json", dict(audit=cfg["audit"], model=cfg["model"], baseline=".",
                                       index="index", authority=previous["authority"], data_kind=KIND))
    with probe.open_baseline(baseline/"baseline.json", prepare=True):
        pass
    result = cloud.doctor(box, baseline, previous)
    assert result["pending"] == 1
    assert result["years_reused"] == 6 and result["reviews"] == 1
    pin = dict(authority=previous["authority"], machine=cloud.machine(), freeze=previous["freeze"],
               release="1"*64, handoff=previous["sha256"])
    control_path = config(f)
    cfg = decode(control_path.read_bytes())
    cfg.update(isolation="offline_fixture", direct=dict(root="spool", nodes=["w"], reserve=0))
    cfg["frontier"].update(providers=f.central.providers)
    save(control_path, cfg, replace=True)
    settings = dict(frontier=control_path.name, baseline=str(baseline), status="status",
                    archive="archives", deposits="spool", owner=pin)
    conf = tmp/"node.json"
    save(conf, dict(role="consumer", state=target.name, data_kind=KIND, consumer_id="pc",
                    controller=settings, inbox=dict(disk_reserve=0, backlog_bytes=MIB)))
    with pytest.raises(FileNotFoundError):
        cloud.Controller(conf)
    save(target/"WRITER", pin)
    c = cloud.Controller(conf)
    return c, previous, box, f


def test_handoff_backup_dashboard(tmp_path):
    c, base, box, f = setup_controller(tmp_path)
    stop = threading.Event()
    with collector_lock(box.root/"service-writer"):
        with pytest.raises(CollectorBusy):
            c.run("writer", stop, once=True)
    assert c.run("writer", stop, once=True)["net"] == 1
    assert c.run("writer", stop, once=True)["state"] == "idle"
    assert c.run("receiver", stop, once=True)["state"] == "idle"
    backup = c.run("backup", stop, once=True)
    assert backup["added"] == 1 and backup["head"]["parent"] == base["sha256"]
    out = tmp_path/"cold"
    checkpoint.restore(tmp_path/"archives", backup["head"]["sha256"], out)
    assert current(out) == current(box.root)
    assert (out/"network/frontier.sqlite").is_file()
    assert not (out/"WRITER").exists()
    assert c.run("dashboard", stop, once=True)["state"] == "rendered"
    page = operations.Dashboard(c.status/"index.html", ["100.70.3.1"])
    assert page.permits("100.70.3.1") and not page.permits("100.70.3.2")
    body = page.load().decode()
    assert '"settlement":' in body and "sensitive" not in body and "new.com" not in body
    assert operations.period(box.root, cloud.time.time())["keys"] == 1
    (box.root/"WRITER").rename(box.root/"OFF")
    with pytest.raises(FileNotFoundError):
        c.run("writer", stop, once=True)
