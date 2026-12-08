"""Exercise side-by-side catalog adoption beside live isolated sibling roles."""
import json
import os
from pathlib import Path
import shutil
import socket
import sys

import pytest

from creeperman import node_supervisor
from creeperman.core import canonical
from creeperman.process_state import process_running
from test_source_settlement import configured  # noqa: F401


@pytest.mark.skipif(not Path("/proc/self").exists(), reason="real Linux generation and process cwd checks")
def test_catalog_release_handoff_keeps_hub_settlement_and_worker_alive(configured, tmp_path):
    config, _, _ = configured
    root = Path(__file__).resolve().parents[1]
    state = Path(config["state"])
    token = tmp_path / "service.token"
    token.write_text("isolated-catalog-handoff-fixture")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        config["source_hub"]["port"] = listener.getsockname()[1]
    config["source_hub"]["token_file"] = str(token)
    config.update(runtime="crawler", node_role="controller", python=sys.executable,
                  source_worker={"worker_id": "handoff-fixture", "slots": 1, "idle_seconds": .1},
                  source_discovery={"seeds": str(root / "config" / "source_frontier_seeds.json"),
                                    "providers": ["ia"], "daily_budget": 0, "idle_seconds": 1})
    config_path = tmp_path / "node.json"
    config_path.write_bytes(canonical(config))
    peers = ("source-hub", "source-settlement", "source-consumer")
    def records():
        return {role: json.loads((state / f"{role}.process.json").read_bytes())
                for role in ("catalog", *peers)}
    try:
        assert node_supervisor.operate(config_path, "recover", timeout=20)["ready"]
        before = records()

        broken = tmp_path / "broken-release"
        module = broken / "src" / "creeperman" / "source_watch.py"
        module.parent.mkdir(parents=True)
        (module.parent / "__init__.py").write_text("")
        module.write_text("raise RuntimeError('isolated broken candidate')")
        config["source_discovery"]["catalog_release_root"] = str(broken)
        config_path.write_bytes(canonical(config))
        with pytest.raises(ValueError, match="entry-point preflight"):
            node_supervisor.operate(config_path, "restart-role", role="catalog", timeout=15)
        assert records() == before and all(process_running(record) for record in before.values())

        candidate = tmp_path / "catalog-release"
        shutil.copytree(root / "src" / "creeperman", candidate / "src" / "creeperman",
                        ignore=shutil.ignore_patterns("__pycache__"))
        config["source_discovery"]["catalog_release_root"] = str(candidate)
        feed = tmp_path / "epochs.json"
        feed.write_bytes(canonical({"schema": "catalog-epoch-feed-v1", "epochs": []}))
        config["source_discovery"]["catalog_epoch_feed"] = str(feed)
        config_path.write_bytes(canonical(config))
        report = node_supervisor.operate(config_path, "restart-role", role="catalog", timeout=20)
        after = records()
        assert report["components"]["catalog"]["service_ready"]
        assert after["catalog"]["instance"] != before["catalog"]["instance"]
        assert Path(os.readlink(f"/proc/{after['catalog']['pid']}/cwd")) == candidate
        assert after["catalog"]["release_root"] == str(candidate)
        assert node_supervisor.operate(config_path, "recover", timeout=20)["ready"]
        assert all(after[name] == before[name] and process_running(before[name]) for name in peers)
    finally:
        node_supervisor.operate(config_path, "stop", timeout=20)
