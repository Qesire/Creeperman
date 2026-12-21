"""The Worker opt-in covers all source slots, never the control client."""
from contextlib import ExitStack
import json

import pytest

from creeperman.d140 import acquire, channels
from creeperman.d140.cli import Node


def setup_node(root, port, *, kind="recorded"):
    root.mkdir(exist_ok=True)
    (root / "private").mkdir(mode=0o700)
    key = root / "private" / "peer.token"
    key.write_text("1" * 64)
    key.chmod(0o600)
    path = root / "worker.json"
    cfg = dict(role="worker", data_kind=kind, state="slots", node_id="windows-pool",
               outbox=dict(soft=4096, hard=8192, reserve=16384), capabilities=["cdxj"],
               concurrency="auto", push=True, control=dict(
                   origin="https://control.example:8443", token_file="private/peer.token"))
    if port != "off":
        cfg["source_proxy_port"] = port
    path.write_text(json.dumps(cfg))
    return Node(path)


@pytest.mark.parametrize("port", [23514, "off"])
def test_same_proxy_for_auxiliary_and_recovered_slots(tmp_path, port):
    node = setup_node(tmp_path, port)
    for capacity in [3, 1]:
        with ExitStack() as stack:
            workers = channels.open_jobs(node, stack, capacity)
            assert sorted(workers) == [0, 1, 2]
            for worker in workers.values():
                assert worker.opener is workers[0].opener
                assert acquire.is_network_opener(worker.opener)
                if port == "off":
                    assert worker.opener is acquire.open_source
                else:
                    assert worker.opener.port == port and worker.opener is not acquire.open_source
                assert not hasattr(worker.frontier, "opener")


@pytest.mark.parametrize("port", [True, 0, 65536, "http://example:1", None])
def test_malformed_proxy_fails_closed(tmp_path, port):
    with pytest.raises(ValueError):
        setup_node(tmp_path, port).job("work")


def test_offline_pool_rejects_source_connections(tmp_path):
    with pytest.raises(ValueError, match="recorded"):
        setup_node(tmp_path, 23514, kind="synthetic_fixture").job("work")
