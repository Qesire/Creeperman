import json
import os
from pathlib import Path
import sys
import time

from creeperman import node_supervisor
from creeperman.process_state import process_identity, process_running


def test_process_inspection_is_read_only_and_rejects_pid_reuse():
    identity = process_identity(os.getpid())
    assert identity and process_running(identity)
    assert not process_running({**identity, "start_id": "not-this-process"})
    assert not process_running({**identity, "exe": "another-program"})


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
