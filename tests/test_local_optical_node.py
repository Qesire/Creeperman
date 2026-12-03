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

from creeperman.local_node import configure_optical, configure_runtime, runtime_plan, optical_runtime_status, edge_worker_count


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


def test_production_runtime_migration_preserves_private_bindings_and_removes_exploration_budgets(tmp_path):
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [
        {"provider": "crossref", "key": "historical web", "family": "observed"}]}))
    optical = tmp_path / "optical.json"
    optical.write_text(json.dumps({"roots": ["http://cd.textfiles.com/amigaacs/"],
        "daily_budget": 384, "source_db": "existing-source.sqlite", "inputs": ["real-leads.jsonl"],
        "source_discovery": {"seeds": "seeds.json", "providers": ["datacite", "crossref"], "daily_budget": 120}}))
    node = tmp_path / "node.json"
    original = {"state": str(tmp_path), "optical_config": str(optical), "reviewed_pointer": "existing-pointer.json",
                "baseline": "existing-baseline", "edge_workers": 4, "port": 17333}
    node.write_text(json.dumps(original))
    (tmp_path / "optical-frontier.sqlite").write_bytes(b"retained operator state")
    result = configure_runtime(node, production=True)
    updated = json.loads(node.read_bytes())
    assert updated["state"] == original["state"] and updated["reviewed_pointer"] == original["reviewed_pointer"]
    assert updated["baseline"] == original["baseline"] and updated["edge_workers"] is None
    assert (tmp_path / "optical-frontier.sqlite").read_bytes() == b"retained operator state"
    assert result["scheduler"] == "frontier-sqlite-leases"
    settings = json.loads(optical.read_bytes())
    assert settings["daily_budget"] is None and updated["source_discovery"]["daily_budget"] is None
    assert "source_discovery" not in settings
    assert settings["source_db"] == updated["source_db"] == str(tmp_path / "existing-source.sqlite")
    assert settings["inputs"] == ["real-leads.jsonl"]
    assert all(updated["source_discovery"][key] is None for key in ("max_pages", "max_depth", "max_children"))
    assert [item["role"] for item in runtime_plan(updated, node)["components"]] == ["catalog", "optical", "optical-hub"]


def test_general_controller_runs_catalogs_and_pages_without_optical_or_temporal(tmp_path):
    (tmp_path / "seeds.json").write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [
        {"provider": "datacite", "key": "historical archives", "family": "catalog"}]}))
    config = {"state": str(tmp_path), "runtime": "crawler", "node_role": "controller",
              "source_db": "source.sqlite", "source_discovery": {"seeds": "seeds.json", "providers": ["datacite"]},
              "source_pages": {"scopes": "scopes.json", "daily_budget": None}}
    plan = runtime_plan(config)
    assert [item["role"] for item in plan["components"]] == ["catalog", "pages"]
    assert plan["provider_owner"] and not plan["legacy_roles"]
    assert all("--daily-budget" not in item["argv"] for item in plan["components"])
    assert plan["components"][0]["argv"][plan["components"][0]["argv"].index("--db") + 1] == str(tmp_path / "source.sqlite")


def test_runtime_configuration_accepts_the_repositorys_general_source_manifests(tmp_path):
    repository = Path(__file__).resolve().parents[1]
    node = tmp_path / "node.json"
    node.write_text(json.dumps({"state": str(tmp_path), "python": sys.executable}))
    result = configure_runtime(node, source_seeds=repository / "config/source_frontier_seeds.json",
                               source_providers=["datacite", "crossref"],
                               page_scopes=repository / "config/source_page_scopes.json", production=True)
    assert result["components"] == ["catalog", "pages"]
    config = json.loads(node.read_bytes())
    assert "optical_config" not in config and "optical_hub" not in config
    assert config["source_discovery"]["daily_budget"] is None and config["source_pages"]["daily_budget"] is None


def test_disk_consumers_are_independent_of_optical_and_have_stable_per_disk_identities(tmp_path):
    config = {"state": str(tmp_path), "runtime": "crawler", "node_role": "consumer",
              "baseline": "baseline", "audit": "audit.json", "model": "model.json",
              "replica_workers": [
                  {"id": "disk1", "directory": "disk1/cdxj", "source_id": "archive-one", "origin_family": "archive-index", "hub": "https://hub.example.ts.net"},
                  {"id": "disk2", "directory": "disk2/cdxj", "source_id": "archive-two", "origin_family": "archive-index", "hub": "https://hub.example.ts.net", "baseline": "disk2/baseline"}]}
    plan = runtime_plan(config)
    assert [item["role"] for item in plan["components"]] == ["replica-disk1", "replica-disk2"]
    assert not plan["provider_owner"]
    for item, directory in zip(plan["components"], ("disk1/cdxj", "disk2/cdxj")):
        assert "creeperman.replica_stream" in item["argv"] and "worker" in item["argv"]
        assert item["argv"][item["argv"].index("--directory") + 1] == str(tmp_path / directory)
    config["replica_workers"][1]["id"] = "disk1"
    with pytest.raises(ValueError, match="unique"):
        runtime_plan(config)


def test_consumer_role_has_no_provider_owner_or_temporal_process(tmp_path):
    config = {"runtime": "optical", "node_role": "consumer", "state": str(tmp_path),
              "optical_worker": {"hub": "https://hub.example.ts.net", "worker_id": "cp-aws"}}
    plan = runtime_plan(config)
    assert not plan["provider_owner"] and not plan["legacy_roles"]
    assert [item["role"] for item in plan["components"]] == ["optical-consumer"]
    assert "creeperman.optical_worker" in plan["components"][0]["argv"]
    assert "creeperman.optical_watch" not in plan["components"][0]["argv"]
    status = optical_runtime_status(config)
    assert not status["ready"] and not status["work_active"] and not status["temporal_required"]
    assert runtime_plan({"state": str(tmp_path)})["scheduler"] == "temporal"


def test_parser_capacity_uses_all_allocated_cpus_and_accepts_explicit_large_nodes(monkeypatch):
    from creeperman import runtime_resources
    monkeypatch.setattr(runtime_resources, "cpu_capacity", lambda: 48)
    monkeypatch.setattr(runtime_resources, "available_memory", lambda: 16 * 1024**3)
    monkeypatch.setattr(runtime_resources, "process_resident_bytes", lambda: 32 * 1024**2)
    assert edge_worker_count({}) == 48
    explicit = 56 if os.name == "nt" else 96
    assert edge_worker_count({"edge_workers": explicit}) == explicit
    monkeypatch.setattr(runtime_resources, "available_memory", lambda: 2 * 1024**3)
    assert edge_worker_count({}) == 16
    assert edge_worker_count({"edge_workers": explicit}) == explicit
    with pytest.raises(ValueError):
        edge_worker_count({"edge_workers": 0})


def test_fresh_idle_heartbeat_does_not_claim_active_work(tmp_path):
    config = {"runtime": "optical", "node_role": "consumer", "state": str(tmp_path),
              "optical_worker": {"hub": "https://hub.example.ts.net", "worker_id": "cp-aws"}}
    from creeperman.process_state import process_identity
    record = {**process_identity(os.getpid()), "instance": "test"}
    (tmp_path / "optical-consumer.process.json").write_text(json.dumps(record))
    (tmp_path / "optical-consumer-test.heartbeat.json").write_text(json.dumps(
        {"pid": os.getpid(), "state": "waiting_for_tasks", "work_active": False, "claims": 6161}))
    status = optical_runtime_status(config)
    assert status["ready"] and not status["work_active"]
    assert status["components"]["optical-consumer"]["heartbeat"]["state"] == "waiting_for_tasks"
    (tmp_path / "optical-consumer-test.heartbeat.json").write_text(json.dumps(
        {"pid": os.getpid(), "state": "starting", "work_active": False}))
    assert not optical_runtime_status(config)["ready"]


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
