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


def test_previously_migrated_optical_uses_current_node_frontier_without_losing_inputs(tmp_path):
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "key": "internet directory 1997", "family": "historical"}]}))
    optical = tmp_path / "optical.json"
    optical.write_text(json.dumps({"roots": ["http://cd.textfiles.com/amigaenv/"],
        "inputs": ["retained-members.jsonl"], "source_db": "old-source.sqlite", "daily_budget": 0}))
    node = tmp_path / "node.json"
    node.write_text(json.dumps({"state": str(tmp_path / "new-state"), "source_db": "new-source.sqlite",
        "optical_config": str(optical), "source_discovery": {"seeds": str(seeds), "providers": ["ia"]}}))
    retained = tmp_path / "old-source.sqlite"
    retained.write_bytes(b"old scoped receipts stay available")
    configure_runtime(node)
    updated = json.loads(optical.read_bytes())
    assert updated["source_db"] == str(tmp_path / "new-source.sqlite")
    assert updated["research_seeds"] == str(seeds)
    assert updated["inputs"] == ["retained-members.jsonl"]
    assert updated["roots"] == ["http://cd.textfiles.com/amigaenv/"]
    assert updated["daily_budget"] == 0
    assert retained.read_bytes() == b"old scoped receipts stay available"
    commands = {item["role"]: item["argv"] for item in runtime_plan(json.loads(node.read_bytes()), node)["components"]}
    producer = commands["optical"]
    assert producer[producer.index("--source-db") + 1] == str(tmp_path / "new-source.sqlite")
    for role in ("optical", "optical-hub"):
        assert commands[role][commands[role].index("--research-seeds") + 1] == str(seeds)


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


@pytest.mark.parametrize("role", ["controller", "consumer", "combined"])
def test_any_node_role_can_consume_sources_without_baseline_or_optical(tmp_path, role):
    config = {"runtime": "crawler", "node_role": role, "state": str(tmp_path),
              "source_worker": {"hub": "https://azure.example.ts.net:8790", "worker_id": "cp-worker",
                                "token_file": "worker.token", "download_slots": 24, "upload_slots": 8,
                                "stream_parse": False}}
    plan = runtime_plan(config)
    assert [item["role"] for item in plan["components"]] == ["source-consumer"]
    assert not plan["provider_owner"]
    assert not plan["source_request_coordinator"]
    argv = plan["components"][0]["argv"]
    assert "creeperman.source_worker" in argv
    assert argv[argv.index("--token-file") + 1] == str(tmp_path / "worker.token")
    assert argv[argv.index("--download-slots") + 1] == "24"
    assert argv[argv.index("--upload-slots") + 1] == "8"
    assert "--no-stream-parse" in argv
    assert "--slots" not in argv and "--baseline" not in argv


def test_source_hub_shares_frontier_and_inherits_local_token_and_spacing(tmp_path):
    config = {"runtime": "crawler", "node_role": "controller", "state": str(tmp_path),
              "source_db": "existing-sources.sqlite", "optical_hub": {"token_file": "worker.token"},
              "source_pages": {"interval": .75},
              "source_hub": {"port": 8791, "host": "100.64.1.2", "inspection_slots": 8,
                             "validation_slots": 1, "validation_min_free_mib": 0},
              "source_worker": {"worker_id": "cp-edge-01"}}
    commands = {item["role"]: item["argv"] for item in runtime_plan(config)["components"]}
    assert set(commands) == {"pages", "optical-hub", "source-hub", "source-consumer"}
    hub, worker = commands["source-hub"], commands["source-consumer"]
    assert hub[hub.index("--source-db") + 1] == str(tmp_path / "existing-sources.sqlite")
    assert hub[hub.index("--interval") + 1] == "0.75"
    assert hub[hub.index("--inspection-slots") + 1] == "8"
    assert hub[hub.index("--validation-slots") + 1] == "1"
    assert hub[hub.index("--validation-min-free-mib") + 1] == "0"
    assert worker[worker.index("--hub") + 1] == "http://100.64.1.2:8791"
    assert worker[worker.index("--token-file") + 1] == str(tmp_path / "worker.token")
    # A remote worker must explicitly bind its hub's token instead of silently
    # sending a different local hub's credential to that origin.
    config["source_worker"]["hub"] = "https://another.example.ts.net:8790"
    with pytest.raises(ValueError, match="token_file"):
        runtime_plan(config)


def test_pinned_catalog_uses_supported_native_inventory_inputs(tmp_path):
    from creeperman import source_watch

    (tmp_path / "seeds.json").write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [
        {"provider": "ia", "family": "reference-series", "query": "historical directories"}]}), encoding="utf-8")
    package = tmp_path / "release"
    entry = package / "src" / "creeperman" / "source_watch.py"
    entry.parent.mkdir(parents=True)
    config = {"runtime": "crawler", "state": str(tmp_path), "source_discovery": {
        "seeds": "seeds.json", "providers": ["ia"]}, "source_hub": {"token_file": "token"},
        "source_evidence": {"state": "capture"}, "component_release_roots": {"catalog": str(package)}}

    def catalog_args():
        return next(item["argv"] for item in runtime_plan(config, tmp_path / "node.json")["components"]
                    if item["role"] == "catalog")

    entry.write_bytes(Path(source_watch.__file__).read_bytes())
    argv = catalog_args()
    assert argv[argv.index("--source-queue-db") + 1] == str(tmp_path / "source-hub" / "queue.sqlite3")
    assert argv[argv.index("--capture-evidence-db") + 1] == str(tmp_path / "capture" / "capture-evidence.sqlite")
    entry.write_text("# older catalog\n", encoding="utf-8")
    assert {"--source-queue-db", "--capture-evidence-db"}.isdisjoint(catalog_args())


def test_source_hub_can_host_the_replica_inbox_and_its_only_reviewer(tmp_path):
    node = tmp_path / "node.json"
    config = {"runtime": "crawler", "state": str(tmp_path), "source_hub": {
        "token_file": "token", "replica_inbox": "incoming"}, "optical_hub": {
        "token_file": "token", "replica_inbox": "incoming", "receive_only": True}}
    commands = {item["role"]: item["argv"] for item in runtime_plan(config, node)["components"]}
    argv = commands["source-hub"]
    assert argv[argv.index("--replica-inbox") + 1] == str(tmp_path / "incoming")
    assert argv[argv.index("--replica-config") + 1] == str(node)
    config["optical_hub"]["receive_only"] = False
    with pytest.raises(ValueError, match="one embedded replica reviewer"):
        runtime_plan(config, node)


def test_configure_source_only_consumer_does_not_add_metadata_or_optical_services(tmp_path):
    node = tmp_path / "node.json"
    token = tmp_path / "worker.token"
    token.write_text("fixture-token")
    node.write_text(json.dumps({"state": str(tmp_path), "retained": "unchanged"}))
    result = configure_runtime(node, node_role="consumer", consume_sources=True,
                               source_hub_url="https://azure.example.ts.net:8790", worker_id="cp-aws",
                               token_file=token, production=True)
    config = json.loads(node.read_bytes())
    assert result["components"] == ["source-consumer"]
    assert config["source_worker"]["worker_id"] == "cp-aws" and config["source_worker"]["slots"] is None
    assert not {"source_discovery", "optical_worker", "optical_hub", "source_hub"} & config.keys()
    assert config["retained"] == "unchanged"


def test_controller_enables_local_source_consumption_without_requiring_other_sources(tmp_path):
    node = tmp_path / "node.json"
    token = tmp_path / "worker.token"
    token.write_text("fixture-token")
    node.write_text(json.dumps({"state": str(tmp_path), "source_db": "existing-source.sqlite"}))
    result = configure_runtime(node, consume_sources=True, source_port=8792,
                               worker_id="cp-edge-01", token_file=token)
    assert result["components"] == ["source-hub", "source-consumer"]
    config = json.loads(node.read_bytes())
    assert config["source_db"] == "existing-source.sqlite" and "optical_hub" not in config
    plan = runtime_plan(config, node)
    assert plan["provider_owner"] and plan["source_request_coordinator"]
    argv = next(item["argv"] for item in plan["components"] if item["role"] == "source-consumer")
    assert argv[argv.index("--hub") + 1] == "http://127.0.0.1:8792"


def test_local_controller_can_consume_remote_sources_while_optical_budget_stays_zero(tmp_path):
    node = tmp_path / "node.json"
    token = tmp_path / "azure.token"
    token.write_text("fixture-token")
    optical = tmp_path / "optical.json"
    optical.write_text(json.dumps({"roots": ["http://cd.textfiles.com/amigaacs/"], "daily_budget": 0}))
    node.write_text(json.dumps({"state": str(tmp_path), "optical_config": str(optical),
                               "optical_hub": {"token_file": "private/local-worker.token"},
                               "source_db": "local-only.sqlite"}))
    result = configure_runtime(node, consume_sources=True, source_hub_url="https://azure.example.ts.net:8790",
                               worker_id="local-windows", token_file=token)
    assert set(result["components"]) == {"optical", "optical-hub", "source-consumer"}
    assert json.loads(optical.read_bytes())["daily_budget"] == 0
    updated = json.loads(node.read_bytes())
    assert "source_discovery" not in updated
    assert updated["optical_hub"]["token_file"] == "private/local-worker.token"
    assert updated["source_worker"]["token_file"] == str(token)


def test_configure_source_hub_only_and_reject_consumer_hub_port(tmp_path):
    node = tmp_path / "node.json"
    token = tmp_path / "worker.token"
    token.write_text("fixture-token")
    node.write_text(json.dumps({"state": str(tmp_path)}))
    assert configure_runtime(node, source_port=8790, token_file=token)["components"] == ["source-hub"]
    before = node.read_bytes()
    with pytest.raises(ValueError, match="controller"):
        configure_runtime(node, node_role="consumer", source_port=8791)
    assert node.read_bytes() == before


def test_local_review_and_settlement_use_existing_node_assets_and_shared_queue(tmp_path):
    node = tmp_path / "node.json"
    config = {"runtime": "crawler", "node_role": "controller", "state": str(tmp_path / "state"),
              "source_db": str(tmp_path / "retained.sqlite"),
              "source_hub": {"state": "retained-queue", "token_file": "worker.token"},
              "source_worker": {"worker_id": "cp-edge-01", "result_delivery": "full"},
              "source_settlement": {"enabled": True}}
    plan = runtime_plan(config, node)
    components = {item["role"]: item["argv"] for item in plan["components"]}
    assert set(components) == {"source-hub", "source-consumer", "source-settlement"}
    worker, settlement = components["source-consumer"], components["source-settlement"]
    assert worker[worker.index("--review-config") + 1] == str(node)
    assert worker[worker.index("--result-delivery") + 1] == "full"
    assert settlement[settlement.index("--queue-state") + 1] == str(tmp_path / "retained-queue")
    assert settlement[settlement.index("--source-db") + 1] == config["source_db"]
    config["source_settlement"]["enabled"] = False
    assert "source-settlement" not in {item["role"] for item in runtime_plan(config, node)["components"]}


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
    for fields in ({"state": "degraded"}, {"state": "idle", "ready": False}):
        (tmp_path / "optical-consumer-test.heartbeat.json").write_text(json.dumps(
            {"pid": os.getpid(), "work_active": False, **fields}))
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
