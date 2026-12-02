import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from creeperman.optical_watch import main, status


ROOT = "http://cd.textfiles.com/amigaacs/"


def wait_for(heartbeat, process, predicate):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        if process.poll() is not None:
            pytest.fail("optical follower exited before its stop signal")
        if heartbeat.exists():
            try:
                beat = json.loads(heartbeat.read_bytes())
            except (PermissionError, FileNotFoundError):
                continue
            if predicate(beat):
                return beat
        time.sleep(0.07)
    pytest.fail("optical follower did not reach the expected queue state")


def test_follower_reuses_eight_lists_and_wakes_for_ten_urls(tmp_path):
    config, inputs = tmp_path / "optical.json", tmp_path / "leads.jsonl"
    config.write_text(json.dumps({"roots":[ROOT], "inputs":[inputs.name], "daily_budget":0,
                                 "idle_seconds":1, "local_limit":2}), encoding="utf8")
    db, beat, stop = (tmp_path / name for name in ("frontier.sqlite", "heartbeat.json", "stop"))
    raw = '<h1>Index of Disc</h1><a href="AmigaReport/">AmigaReport/</a><a href="manual.txt">Guide</a>'
    listing = tmp_path / "saved.html"
    listing.write_text(raw, encoding="utf8")
    inputs.write_text("".join(json.dumps({"url":ROOT + f"disc{i}", "snapshot":listing.name})+"\n"
                              for i in range(8)), encoding="utf8")
    args = [sys.executable, "-m", "creeperman.optical_watch", "--db", str(db), "follow", "--config",
            str(config), "--heartbeat", str(beat), "--stop-file", str(stop)]
    env = {**os.environ, "PYTHONPATH":str(Path(__file__).resolve().parents[1] / "src")}
    with subprocess.Popen(args, env=env) as proc:
        try:
            before = wait_for(beat, proc, lambda b: b["state"]=="waiting" and
                              b["queue"]["task_states"].get("expanded")==8)
            assert before["queue"]["task_states"]["queued"] == 16
            with inputs.open("a", encoding="utf8") as new:
                new.writelines(ROOT+f"new{i}\n" for i in range(10))
            after = wait_for(beat, proc, lambda b: b["state"]=="waiting" and
                             b["queue"]["task_states"].get("queued")==26)
            assert after["pid"] == before["pid"] == proc.pid and after["tick"] > before["tick"]
            assert after["last_directory_expanded_utc"] == before["last_directory_expanded_utc"]
            assert after["last_tick"]["consumer"]["requests_today"] == 0
        finally:
            stop.touch()
            proc.wait(timeout=12)
    assert status(db, beat)["last_heartbeat"]["state"]=="stopped"
    main(["--db",str(db),"once","--config",str(config),"--heartbeat",str(beat)])
    current = status(db, beat)
    assert current["queue"] == after["queue"] and current["latest_requests"]==[]
    assert current["last_heartbeat"]["state"] == "completed_once"


def test_direct_directory_handoff_matches_current_edition(tmp_path):
    config = tmp_path / "consumer.json"
    config.write_text(json.dumps({"roots":[ROOT]}))
    db = tmp_path / "frontier.sqlite"
    args = ["--db",str(db),"enqueue","--config",str(config)]
    main(args + [ROOT + "Disc1", ROOT + "Disc1/"])
    with pytest.raises(ValueError):
        main(args + [ROOT+"DoNotPersist",ROOT+"manual.iso"])
    assert status(db, tmp_path/"no-heartbeat")["queue"]["task_states"] == {"queued":1}


def test_locked_heartbeat_does_not_interrupt_directory_consumption(tmp_path, monkeypatch):
    from creeperman import optical_watch

    path = tmp_path / "heartbeat.json"
    optical_watch.publish(path, {"tick": 1})
    replace = os.replace
    def sharing_violation(source, destination):
        error = PermissionError("heartbeat read handle")
        error.winerror = 32
        raise error
    monkeypatch.setattr(optical_watch.os, "replace", sharing_violation)
    monkeypatch.setattr(optical_watch.time, "sleep", lambda seconds: None)
    optical_watch.publish(path, {"tick": 2})
    assert json.loads(path.read_bytes()) == {"tick": 1}
    monkeypatch.setattr(optical_watch.os, "replace", replace)
    optical_watch.publish(path, {"tick": 3})
    assert json.loads(path.read_bytes()) == {"tick": 3}
