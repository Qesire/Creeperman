"""One identity, independently journaled work, and a read-only upgrade path."""
from types import SimpleNamespace
import threading

import pytest

pytest.importorskip("zstandard")

from test_d140_channels import fixture
from test_d140_direct import TOKEN, server
from creeperman.d140 import channels, cli, direct, pool_capacity, transport
from creeperman.d140.common import database
from creeperman.d140.worker import Worker


def args(root, continuous=True):
    return SimpleNamespace(command="work", continuous=continuous, stop_file=root/"stop", pause_file=None)


def test_negotiation_is_per_actor_and_does_not_lease_or_ack(tmp_path):
    f, intake, _, _ = fixture(tmp_path)
    f.enqueue()
    with server(f, intake) as client:
        origin = client.url.geturl()
        assert client.worker_slots("w")
        with pytest.raises(ValueError, match="different worker identity"):
            client.worker_slots("peer")
        peer = transport.Client(origin, TOKEN["peer"])
        assert not peer.worker_slots("peer")
        with pytest.raises(transport.RemoteError) as err:
            transport.Client(origin, TOKEN["pc"]).worker_slots("pc")
        assert err.value.status == 403
        intake.transitioning.add("w")
        assert not client.worker_slots("w")
        intake.transitioning.clear()
        f.central.publisher["claimants"] = None
        assert not client.worker_slots("w")
        f.central.publisher = None
        assert not client.worker_slots("w")
    with database(f.central.path) as db:
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert not db.execute("SELECT 1 FROM operations").fetchone()
        assert db.execute("SELECT state FROM tasks").fetchone()[0] == "READY"


@pytest.mark.parametrize("status", [404, 405, 401, 503])
def test_legacy_negotiation_only_falls_back_on_missing_route(status, monkeypatch):
    client = transport.Client("http://127.0.0.1:10000", TOKEN["w"])

    def missing(path):
        raise transport.RemoteError(status)

    monkeypatch.setattr(client, "_rpc", missing)
    if status in (404, 405):
        assert not client.worker_slots("w")
    else:
        with pytest.raises(transport.RemoteError):
            client.worker_slots("w")


def test_transient_negotiation_retries_and_stop_interrupts_backoff(tmp_path, monkeypatch):
    _, _, _, node = fixture(tmp_path)
    states = iter([503, 200, 429])
    stop = tmp_path/"stop"
    def query(node):
        status = next(states)
        if status != 200:
            raise transport.RemoteError(status, 3)
        return True
    node.client = lambda settings: SimpleNamespace(worker_slots=query)
    waits = []
    def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 4:
            stop.touch()
    monkeypatch.setattr(cli, "time", SimpleNamespace(time=lambda: 1, monotonic=lambda: sum(waits), sleep=sleep))
    assert cli._negotiate_slots(node, stop)
    assert sum(waits) == 3
    assert not cli._negotiate_slots(node, stop)
    assert sum(waits) == 4


@pytest.mark.parametrize("push,continuous,choice,allowed,pool", [
    (False, True, None, True, False), (True, False, None, True, False),
    (True, True, 1, False, True), (True, True, "auto", False, True),
    (True, True, None, False, False), (True, True, None, True, True),
])
def test_selection_respects_explicit_config_and_legacy_mode(tmp_path, monkeypatch, push, continuous,
                                                          choice, allowed, pool):
    _, _, _, node = fixture(tmp_path)
    node.values.update(push=push)
    if choice is None:
        node.values.pop("concurrency")
    else:
        node.values.update(concurrency=choice)
    calls = []
    monkeypatch.setattr(cli, "_negotiate_slots", lambda n, path: calls.append(n) or allowed)
    monkeypatch.setattr(channels, "run", lambda *a: "pool")
    monkeypatch.setattr(cli, "_run", lambda *a: "single")
    node.client = lambda settings: SimpleNamespace()
    assert node.execute(args(tmp_path, continuous)) == ("pool" if pool else "single")
    assert len(calls) == int(push and continuous and choice is None)


def test_second_claim_overlaps_first_before_its_submit_with_one_parser(tmp_path, monkeypatch):
    f, intake, inbox, node = fixture(tmp_path)
    node.values.pop("concurrency")
    for i in range(2):
        f.enqueue(name="page-"+str(i))
    opts = args(tmp_path)
    monkeypatch.setattr(channels, "layout", lambda *a, **kw: (2 if kw.get("preferred") != 1 else 1, 1, 1))
    original = Worker.local_processing
    both = threading.Barrier(2, timeout=12)
    arrivals = []
    completed = []

    def before_parse(worker):
        # Both slots already hold their own durable RUN journal. The parser
        # gate has only one permit, so waiting until after parse deadlocks.
        if not worker.parsing:
            phase, lease, _ = worker.box.journal()
            assert phase == "RUN"
            arrivals.append((worker.box.node, worker.box.stream_slot, lease["task_id"]))
            both.wait()
        return original(worker)

    def log(row):
        if row["state"] == "complete":
            completed.append(row)
            if len(completed) == 2:
                opts.stop_file.touch()

    monkeypatch.setattr(Worker, "local_processing", before_parse)
    monkeypatch.setattr(cli, "_log", log)
    with server(f, intake) as client:
        node.client = lambda settings: transport.Client(client.url.geturl(), TOKEN["w"])
        timeout = threading.Timer(20, opts.stop_file.touch)
        timeout.start()
        try:
            node.execute(opts)
        finally:
            timeout.cancel()
        intake.account("w")
        assert direct.absorb(f.central, intake.root, inbox)["acked"] == 2
    assert {(node_id,slot) for node_id,slot,_ in arrivals} == {("w",0), ("w",1)}
    assert len({task for _,_,task in arrivals}) == len(completed) == 2
    assert {r["parsers"] for r in completed} == {1}


def test_empty_auto_pool_only_starts_one_probe(tmp_path, monkeypatch):
    _, _, _, node = fixture(tmp_path)
    opts = args(tmp_path)
    node.values["concurrency"] = "auto"
    node.client = lambda settings: SimpleNamespace()
    monkeypatch.setattr(channels, "layout", lambda *a,**k: (8, 8, 8))
    seen = []
    def empty(worker, *, paused):
        seen.append(worker.box.stream_slot)
        return dict(state="waiting", reason="queue_wait", retry_after_s=.1)
    monkeypatch.setattr(Worker, "tick", empty)
    def logged(result):
        if len(seen) >= 3:
            opts.stop_file.touch()
    channels.run(node, opts, logged)
    assert seen == [0,0,0]
    assert not (node.root/"concurrent").exists()


def test_local_window_prices_control_round_trips_but_never_limits_network():
    local = pool_capacity.RetainedHTML(4)
    assert local.limit(24) == 24
    local.grant(True)
    assert local.limit(24) == 5
    local.sample(.020,.001)
    assert local.limit(24) == 2 and local.limit(1) == 1
    for _ in range(4):
        local.sample(.020, .080)
    assert local.limit(24) == 5
    local.grant(False)
    assert local.limit(24) == 24 and not local.ratios
