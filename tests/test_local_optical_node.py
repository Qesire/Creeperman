"""Opt-in integration with existing Windows node deployments."""
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import uuid

import pytest

from creeperman.local_node import configure_optical


def test_attach_to_existing_node_preserves_configuration(tmp_path):
    optical = tmp_path / "optical.json"
    optical.write_text('{"roots":["http://cd.textfiles.com/amigaacs/"]}', encoding="utf-8")
    node = tmp_path / "node.json"
    old = {"state": str(tmp_path), "edge_workers": 2, "port": 17000, "extra": {"retained": 1}}
    node.write_text(json.dumps(old), encoding="utf-8-sig")
    result = configure_optical(node, optical)
    assert json.loads(node.read_bytes()) == {**old, "optical_config": str(optical)}
    assert result == {"optical_config": str(optical), "optical_db": str(tmp_path / "optical-frontier.sqlite")}
    stamp = node.stat().st_mtime_ns
    assert configure_optical(node, optical) == result and node.stat().st_mtime_ns == stamp
    with pytest.raises(ValueError, match="separate"):
        configure_optical(node, node)
    with pytest.raises(FileNotFoundError):
        configure_optical(node, tmp_path / "absent")
    invalid = tmp_path / "invalid.json"
    invalid.write_text('{"roots":[]}')
    with pytest.raises(ValueError, match="root"):
        configure_optical(node, invalid)
    assert node.stat().st_mtime_ns == stamp


@pytest.mark.skipif(os.name != "nt", reason="Windows process identity and PowerShell supervision")
def test_running_node_adds_exactly_one_optical_consumer(tmp_path):
    # Stub only Temporal readiness, which has its own integration test. The
    # production launcher, optical child, database and stop protocol run intact.
    repo = Path(__file__).resolve().parents[1]
    checkout = tmp_path / "node with spaces"
    source = checkout / "src" / "creeperman"
    shutil.copytree(repo / "src" / "creeperman", source, ignore=shutil.ignore_patterns("__pycache__"))
    scripts = checkout / "scripts"
    scripts.mkdir()
    launcher = scripts / "local-node.ps1"
    shutil.copyfile(repo / "scripts" / launcher.name, launcher)
    (source / "local_node.py").write_text(
        'import json,sys\nassert "status" in sys.argv\nprint(json.dumps({"ready":True}))\n')
    (checkout / "operator").write_text('import sys\nassert "health" in sys.argv\n')
    state = checkout / "state"
    state.mkdir()
    config = state / "node.json"
    inputs = state / "leads.jsonl"
    optical = state / "optical.json"
    inputs.write_text(json.dumps({"url":"http://cd.textfiles.com/amigaacs/Disc1/", "snapshot":"root.html"}) + "\n")
    (state / "root.html").write_text(
        "<html><title>Index of /amigaacs/Disc1/</title><h1>Index of /amigaacs/Disc1/</h1>"
        "<pre><a href='../'>Parent Directory</a> <a href='AmigaReport/'>AmigaReport/</a></pre></html>")
    (state / "seeds.json").write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "key": "retained catalogs", "family": "test"}]}))
    optical.write_text(json.dumps({"roots":["http://cd.textfiles.com/amigaacs/"], "inputs":[inputs.name],
                                   "source_db": "sources.sqlite",
                                   "source_discovery": {"seeds": "seeds.json", "providers": ["ia"], "daily_budget": 0},
                                   "daily_budget":0, "idle_seconds":1}))
    shell = shutil.which("powershell") or shutil.which("pwsh")
    assert shell
    env = {**os.environ, "NODE_STAGE": str(state), "NODE_SCRIPT": str(launcher)}
    def ps(script, **extra):
        action = extra.get("NODE_ACTION") or ("register-" + extra["NODE_ROLE"])
        run = f"{action}-{uuid.uuid4().hex[:8]}"
        out, err = tmp_path / f"{run}.out", tmp_path / f"{run}.err"
        command = [shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command",
                   "$ErrorActionPreference='Stop'; [Console]::OutputEncoding=[Text.UTF8Encoding]::new($false); " + script]
        print(f"{run}: launching", flush=True)
        timed_out = False
        # The optical grandchild is meant to outlive Start. Waiting for a
        # captured pipe's EOF can instead wait for that grandchild on Windows.
        with out.open("wb") as target, err.open("wb") as errors:
            with subprocess.Popen(command, cwd=checkout, env={**env, **extra}, stdin=subprocess.DEVNULL,
                                  stdout=target, stderr=errors) as process:
                try:
                    process.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    process.kill()
                    process.wait(timeout=10)
        stdout = out.read_text(encoding="utf-8-sig", errors="replace")
        print(f"{run}: exit={process.returncode}, timed_out={timed_out}", flush=True)
        if timed_out or process.returncode:
            files = [err, *sorted(state.glob("*.process.json")), *sorted(state.glob("optical-*.log")),
                     *sorted(state.glob("optical-*.heartbeat.json"))]
            diagnostics = []
            for file in files:
                try:
                    diagnostics.append(f"{file.name}\n{file.read_text(encoding='utf-8-sig', errors='replace')}")
                except OSError as exc:
                    diagnostics.append(f"{file.name}: {exc}")
            pytest.fail(f"{run}: exit={process.returncode}, timed_out={timed_out}\n{stdout}\n" + "\n".join(diagnostics))
        return stdout
    def action(name):
        return ps("& $env:NODE_SCRIPT -Action $env:NODE_ACTION -Config (Join-Path $env:NODE_STAGE 'node.json')",
                  NODE_ACTION=name)

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen(30)
        config.write_text(json.dumps({"state": str(state), "port": sock.getsockname()[1],
                                      "temporal_cli": sys.executable, "python": sys.executable}))
        configure_optical(config, optical)
        services = []
        try:
            # Simulate the original reported condition: all three CDX services
            # already own a PID record before the optical consumer is installed.
            for role in ("server", "hub", "edge"):
                token = uuid.uuid4().hex
                stop = state / f"stop-{role}-{token}"
                proc = subprocess.Popen([sys.executable, "-c",
                    "import sys,time,pathlib\nwhile not pathlib.Path(sys.argv[1]).exists():time.sleep(.1)", str(stop)],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                services.append(proc)
                ps("$p=Get-Process -Id ([int]$env:NODE_PID); "
                   "$r=@{pid=$p.Id; ticks=$p.StartTime.ToUniversalTime().Ticks.ToString(); "
                   "exe=$p.Path; instance=$env:NODE_TOKEN}; "
                   "[IO.File]::WriteAllText((Join-Path $env:NODE_STAGE ($env:NODE_ROLE+'.process.json')), ($r|ConvertTo-Json))",
                   NODE_PID=str(proc.pid), NODE_ROLE=role, NODE_TOKEN=token)
            first = json.loads(action("Start"))["optical"]
            assert first["configured"] and first["process_running"] and first["heartbeat"]["pid"] == first["pid"]
            until = time.monotonic() + 15
            database = state / "optical-frontier.sqlite"
            while True:
                with sqlite3.connect(database) as db:
                    found = db.execute("SELECT count(*) FROM optical_tasks WHERE url LIKE '%/AmigaReport/'").fetchone()[0]
                if found or time.monotonic() >= until:
                    break
                time.sleep(0.1)
            assert found == 1
            print("Retained Disc1 expanded; AmigaReport is queued.", flush=True)
            second = json.loads(action("Start"))["optical"]
            assert second["pid"] == first["pid"] and all(proc.poll() is None for proc in services)
            status = json.loads(action("Status"))
            assert status["ready"] and status["optical"]["heartbeat"]["queue"] is not None
            # A package upgrade with unchanged JSON should adopt the new code while
            # preserving the running Temporal processes and the optical queue.
            with (source / "catalog_service.py").open("a") as modified:
                modified.write("\n# simulated installed revision\n")
            replaced = json.loads(action("Start"))["optical"]
            assert replaced["pid"] != first["pid"] and all(proc.poll() is None for proc in services)
            with sqlite3.connect(state / "sources.sqlite") as catalog:
                assert catalog.execute("SELECT count(*) FROM source_watch_searches").fetchone()[0] == 1
                assert catalog.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
            action("Stop")
            assert all(proc.wait(timeout=5) is not None for proc in services)
            assert "stopped" == json.loads(next(state.glob("optical-*.heartbeat.json")).read_bytes())["state"]
        finally:
            for proc in services:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)
            pidfile = state / "optical.process.json"
            if pidfile.is_file():
                record = json.loads(pidfile.read_bytes())
                (state / f"stop-optical-{record['instance']}").touch()
