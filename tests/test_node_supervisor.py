import json
import os
from pathlib import Path
import socket
import sys
import time

import pytest

from creeperman import node_supervisor
from creeperman.process_state import process_identity, process_running


def test_process_inspection_is_read_only_and_rejects_pid_reuse():
    identity = process_identity(os.getpid())
    assert identity and process_running(identity)
    assert not process_running({**identity, "start_id": "not-this-process"})
    assert not process_running({**identity, "exe": "another-program"})


def test_removed_settlement_component_is_still_owned_for_draining(tmp_path):
    (tmp_path / "source-settlement.process.json").write_text("{}")
    assert "source-settlement" in node_supervisor._owned_roles(tmp_path)


@pytest.mark.parametrize("embedded", [False, True])
def test_runtime_fingerprint_tracks_current_research_manifest(tmp_path, embedded):
    assets = tmp_path / "assets.json"
    manifest = {"schema": "historical-source-assets-v1", "assets": [{"id": "disc", "family": "optical",
        "citations": ["https://example.org/disc/"], "operations": [{"kind": "optical_inventory",
            "status": "open", "url": "https://example.org/disc/", "operator": "list-v1", "scope": "one-disc"}]}]}
    assets.write_text(json.dumps(manifest))
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"schema": "source-frontier-v1", "seeds": [], "research_assets": assets.name}))
    config = tmp_path / "optical.json"
    config.write_text(json.dumps({"research_seeds": seeds.name}))
    args = ["--config", str(config)] if embedded else ["--research-seeds", str(seeds)]
    plan = {"components": [{"argv": args}]}
    before = node_supervisor._fingerprint(plan)
    manifest["assets"][0]["operations"][0]["status"] = "closed"
    assets.write_text(json.dumps(manifest))
    after = node_supervisor._fingerprint(plan)
    assert after != before
    assert node_supervisor._fingerprint(plan) == after


def test_non_optical_controller_starts_idempotently_recovers_and_drains(tmp_path):
    root = Path(__file__).resolve().parents[1]
    state = tmp_path / "node"
    config = tmp_path / "node.json"
    config.write_text(json.dumps({
        "runtime": "crawler", "node_role": "controller", "state": str(state), "python": sys.executable,
        "source_db": str(state / "source-frontier.sqlite"),
        "source_discovery": {"seeds": str(root / "config/source_frontier_seeds.json"),
            "providers": ["datacite", "crossref"], "daily_budget": 0, "idle_seconds": 1},
        "source_pages": {"scopes": str(root / "config/source_page_scopes.json"),
            "daily_budget": 0, "idle_seconds": 1}}))
    try:
        first = node_supervisor.operate(config, "start", timeout=10)
        assert first["ready"] and not first["work_active"] and not first["temporal_required"]
        assert set(first["components"]) == {"catalog", "pages"}
        records = {role: json.loads((state / f"{role}.process.json").read_bytes()) for role in first["components"]}
        assert node_supervisor.operate(config, "start", timeout=10)["ready"]
        assert all(json.loads((state / f"{role}.process.json").read_bytes())["pid"] == record["pid"]
                   for role, record in records.items())
        # Simulate a clean process departure, retaining the actual frontier DB.
        node_supervisor._stop(state, ["pages"], 10)
        repaired = node_supervisor.operate(config, "start", timeout=10)
        assert repaired["ready"]
        assert json.loads((state / "pages.process.json").read_bytes())["instance"] != records["pages"]["instance"]
        assert json.loads((state / "catalog.process.json").read_bytes())["pid"] == records["catalog"]["pid"]
        assert (state / "source-frontier.sqlite").exists()
    finally:
        original = config.read_bytes()
        invalid = json.loads(original)
        invalid["source_discovery"]["seeds"] = str(tmp_path / "removed-seeds.json")
        config.write_text(json.dumps(invalid))
        node_supervisor.operate(config, "stop", timeout=10)
        config.write_bytes(original)
    status = node_supervisor.operate(config, "status")
    assert not status["ready"] and not status["work_active"]
    assert not any(row["process_running"] for row in status["components"].values())


def _fixture_services(tmp_path, monkeypatch, *, fail_once=False, blocked=False):
    from creeperman import local_node
    worker = tmp_path / "fixture_service.py"
    worker.write_text('''import argparse, json, os, time
from pathlib import Path
p = argparse.ArgumentParser()
p.add_argument("--role")
p.add_argument("--state", type=Path)
p.add_argument("--stop-file", type=Path)
p.add_argument("--heartbeat", type=Path)
a = p.parse_args()
with (a.state / (a.role + ".starts")).open("a") as f:
    f.write(str(os.getpid()) + "\\n")
if a.role == "pages" and (a.state / "block-pages").exists():
    raise SystemExit(42)
once = a.state / "fail-pages-once"
if a.role == "pages" and once.exists():
    once.unlink()
    raise SystemExit(43)
a.heartbeat.write_text(json.dumps({"pid": os.getpid(), "state": "idle"}))
while not a.stop_file.exists():
    time.sleep(.05)
''')
    state = tmp_path / "state"
    state.mkdir()
    if fail_once:
        (state / "fail-pages-once").touch()
    if blocked:
        (state / "block-pages").touch()
    config = tmp_path / "node.json"
    config.write_text(json.dumps({"runtime": "crawler", "state": str(state)}))
    plan = {"runtime": "crawler", "node_role": "controller", "scheduler": "fixture",
            "components": [{"role": role, "argv": [sys.executable, str(worker), "--role", role, "--state", str(state)]}
                           for role in ("catalog", "pages")]}
    monkeypatch.setattr(local_node, "runtime_plan", lambda *args: plan)
    return state, config


def test_transient_component_start_failure_retries_without_restarting_peer(tmp_path, monkeypatch):
    state, config = _fixture_services(tmp_path, monkeypatch, fail_once=True)
    try:
        assert node_supervisor.operate(config, "start", timeout=10)["ready"]
        assert len((state / "catalog.starts").read_text().splitlines()) == 1
        assert len((state / "pages.starts").read_text().splitlines()) == 2
    finally:
        node_supervisor.operate(config, "stop", timeout=10)


def test_failed_component_leaves_peer_running_then_recovers(tmp_path, monkeypatch):
    state, config = _fixture_services(tmp_path, monkeypatch, blocked=True)
    try:
        with pytest.raises(node_supervisor.StartupIncomplete) as failure:
            node_supervisor.operate(config, "start", timeout=1)
        assert not failure.value.report["ready"]
        catalog = json.loads((state / "catalog.process.json").read_bytes())
        assert process_running(catalog)
        (state / "block-pages").unlink()
        assert node_supervisor.operate(config, "start", timeout=10)["ready"]
        assert len((state / "catalog.starts").read_text().splitlines()) == 1
        assert json.loads((state / "catalog.process.json").read_bytes())["pid"] == catalog["pid"]
    finally:
        node_supervisor.operate(config, "stop", timeout=10)


def test_startup_timeout_reports_only_unready_live_component_and_bounded_stderr(tmp_path, monkeypatch):
    from creeperman import local_node
    state = tmp_path / "state"
    state.mkdir()
    config = tmp_path / "node.json"
    config.write_text(json.dumps({"runtime": "crawler", "state": str(state)}))
    roles = ("catalog", "source-hub")
    plan = {"components": [{"role": role, "argv": []} for role in roles]}
    for role in roles:
        (state / f"{role}.process.json").write_text(json.dumps({
            "runtime_sha256": "fixture", "log": str(state / role)}))
    error = state / "source-hub.err.log"
    error.write_bytes(b"old log lines\n" * 1000 + b"RuntimeError: fixture schema is unavailable\n")
    report = {"ready": False, "components": {
        "catalog": {"process_running": True, "service_ready": True},
        "source-hub": {"process_running": True, "service_ready": False,
                       "heartbeat_age_seconds": 2, "heartbeat": {"phase": "starting"}}}}
    monkeypatch.setattr(local_node, "runtime_plan", lambda *args: plan)
    monkeypatch.setattr(local_node, "optical_runtime_status", lambda *args: report)
    monkeypatch.setattr(node_supervisor, "process_running", lambda record: bool(record))
    monkeypatch.setattr(node_supervisor, "_fingerprint", lambda plan: "fixture")
    monkeypatch.setattr(node_supervisor, "_stop", lambda *args: None)
    clock = iter((0, 0, 1))
    monkeypatch.setattr(node_supervisor.time, "monotonic", lambda: next(clock))
    with pytest.raises(node_supervisor.StartupIncomplete) as failure:
        node_supervisor.operate(config, "start", timeout=.5)
    diagnostics = failure.value.report["startup_diagnostics"]
    assert set(diagnostics) == {"source-hub"}
    entry = diagnostics["source-hub"]
    assert entry["process_running"] and not entry["service_ready"]
    assert entry["heartbeat"] == {"phase": "starting"}
    assert entry["stderr_truncated"] and len(entry["stderr_tail"].encode()) == 4096
    assert entry["stderr_path"] == str(error)
    assert "RuntimeError: fixture schema is unavailable" in str(failure.value)
    assert "catalog" not in str(failure.value)


def test_foreground_supervisor_reports_degraded_without_draining_peers(monkeypatch, tmp_path, capsys):
    # Exercise the run loop's failure boundary without signals or real waiting.
    import signal
    handlers, actions = {}, []
    report = {"ready": False, "components": {"catalog": {"process_running": True}, "pages": {"process_running": False}}}
    def operate(config, action, **kwargs):
        actions.append(action)
        if action == "recover":
            raise node_supervisor.StartupIncomplete(report, ["pages"], {})
        if action == "status":
            assert "stop" not in actions
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            return {"components": {"catalog": {"process_running": True}, "pages": {"process_running": True}}}
        return {"stopped": True}
    monkeypatch.setattr(node_supervisor, "operate", operate)
    monkeypatch.setattr(signal, "signal", lambda sig, handler: handlers.__setitem__(sig, handler))
    monkeypatch.setattr(node_supervisor.time, "sleep", lambda seconds: None)
    node_supervisor.main(["--config", str(tmp_path / "node.json"), "run"])
    assert actions == ["recover", "status", "stop"]
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not lines[0]["ready"] and "supervisor_error" in lines[0]
    assert lines[-1]["stopped"]


def test_real_source_hub_and_consumer_run_beside_paused_collectors(tmp_path):
    from contextlib import closing
    from creeperman.source_frontier import Frontier
    from creeperman.source_queue import SourceQueue
    from relevance_fixtures import target_task
    root = Path(__file__).resolve().parents[1]
    state = tmp_path / "node"
    state.mkdir()
    source = state / "source-frontier.sqlite"
    raw = b'org,example)/ 20010101000000 {"url":"http://example.org/","status":"200"}\n' * 66
    with closing(Frontier(source)) as frontier, frontier.db:
        sha = frontier.put_body(raw)
        frontier.db.execute("INSERT INTO documents VALUES(?,?,?,'cdxj')",
                            ("synthetic-saved-index", sha, "https://data.example.org/fixture.cdxj"))
        scope = target_task({"source_url":"https://data.example.org/fixture.cdxj"},coverage="2001")
        frontier.record_document_role("synthetic-saved-index","original","explicit synthetic 2001 CDX fixture",
                                      scope={"source_semantics":scope["source_semantics"]})
    token = state / "worker.token"
    token.write_text("fixture-token-" + "x" * 40)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    config = tmp_path / "node.json"
    config.write_text(json.dumps({
        "runtime": "crawler", "node_role": "controller", "state": str(state), "python": sys.executable,
        "source_db": str(source),
        "source_discovery": {"seeds": str(root / "config/source_frontier_seeds.json"),
                             "providers": ["datacite", "crossref"], "daily_budget": 0, "idle_seconds": 1},
        "source_pages": {"scopes": str(root / "config/source_page_scopes.json"), "daily_budget": 0, "idle_seconds": 1},
        "source_hub": {"port": port, "token_file": str(token)},
        "source_worker": {"worker_id": "fixture-node", "slots": 1, "idle_seconds": .1}}))
    try:
        report = node_supervisor.operate(config, "start", timeout=20)
        assert report["ready"] and set(report["components"]) == {"catalog", "pages", "source-hub", "source-consumer"}
        deadline = time.monotonic() + 20
        while True:
            with closing(SourceQueue(state / "source-hub", source)) as queue:
                summary = queue.summary()
            report = node_supervisor.operate(config, "status")
            worker = report["components"]["source-consumer"]
            if (summary["states"].get("parsed") == 1 and worker["heartbeat"].get("idle_reason") == "queue_empty"
                    and summary["original_custody"]["consumed_releases"].get("released", {}).get("bytes") == len(raw)):
                break
            assert time.monotonic() < deadline, (summary, report)
            time.sleep(.1)
        assert report["ready"] and not report["work_active"]
        assert summary["observation_records"] == 66 and summary["qualified_new_host_years"] is None
        with closing(Frontier(source)) as frontier:
            assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
            assert frontier.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
            assert frontier.db.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone()[0] == raw
            assert frontier.db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
    finally:
        node_supervisor.operate(config, "stop", timeout=20)
    assert not node_supervisor.operate(config, "status")["ready"]
    with closing(SourceQueue(state / "source-hub", source)) as queue:
        assert queue.summary()["states"] == {"parsed": 1}
        acquired = json.loads(queue.db.execute("SELECT body FROM source_acquisitions").fetchone()[0])
        assert acquired["input"] == {"sha256": sha, "bytes": len(raw)}
    assert not (state / "source-worker" / "objects" / sha).exists()


def test_role_handoff_and_recovery_preserve_live_peer_with_changed_fingerprint(tmp_path, monkeypatch):
    state, config = _fixture_services(tmp_path, monkeypatch)
    try:
        assert node_supervisor.operate(config, "start", timeout=10)["ready"]
        before = {role: json.loads((state / f"{role}.process.json").read_bytes())
                  for role in ("catalog", "pages")}
        monkeypatch.setattr(node_supervisor, "_fingerprint", lambda plan: "changed-revision")
        report = node_supervisor.operate(config, "restart-role", role="catalog", timeout=10)
        assert report["components"]["catalog"]["service_ready"]
        after = {role: json.loads((state / f"{role}.process.json").read_bytes())
                 for role in before}
        assert after["catalog"]["instance"] != before["catalog"]["instance"]
        assert after["pages"] == before["pages"] and process_running(before["pages"])
        assert node_supervisor.operate(config, "recover", timeout=10)["ready"]
        assert json.loads((state / "pages.process.json").read_bytes()) == before["pages"]
        with pytest.raises(ValueError, match="configured component"):
            node_supervisor.operate(config, "restart-role", role="missing", timeout=10)
    finally:
        node_supervisor.operate(config, "stop", timeout=10)


def test_role_handoff_and_recover_keep_other_running_roles(tmp_path, monkeypatch):
    from creeperman import local_node
    state = tmp_path / "state"
    state.mkdir()
    config = tmp_path / "node.json"
    config.write_text(json.dumps({"runtime": "crawler", "state": str(state)}))
    plan = {"components": [{"role": role, "argv": []} for role in ("catalog", "pages")]}
    running = {"catalog": {"instance": "old", "runtime_sha256": "old"},
               "pages": {"instance": "peer", "runtime_sha256": "old"}}
    stopped = []
    monkeypatch.setattr(local_node, "runtime_plan", lambda *args: plan)
    monkeypatch.setattr(node_supervisor, "_fingerprint", lambda plan: "new")
    monkeypatch.setattr(node_supervisor, "_owned_roles", lambda *args: list(running))
    monkeypatch.setattr(node_supervisor, "_read", lambda path: json.loads(config.read_text()) if Path(path) == config else running.get(Path(path).name.split(".")[0]))
    monkeypatch.setattr(node_supervisor, "process_running", lambda record: bool(record))
    def stop(state, roles, timeout):
        stopped.extend(roles)
        for role in roles: running.pop(role, None)
    def launch(component, state, fingerprint):
        running[component["role"]] = {"instance": "new", "runtime_sha256": fingerprint}
    monkeypatch.setattr(node_supervisor, "_stop", stop)
    monkeypatch.setattr(node_supervisor, "_launch", launch)
    monkeypatch.setattr(local_node, "optical_runtime_status", lambda *args: {"ready": True, "components": {
        role: {"service_ready": role in running, "process_running": role in running} for role in ("catalog", "pages")}})
    node_supervisor.operate(config, "restart-role", role="catalog", timeout=1)
    assert stopped == ["catalog"] and running["pages"]["instance"] == "peer"
    stopped.clear()
    running.pop("catalog")
    node_supervisor.operate(config, "recover", timeout=1)
    assert stopped == [] and running["pages"]["instance"] == "peer" and running["catalog"]["instance"] == "new"
