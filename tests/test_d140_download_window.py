"""Separate the source and downstream service clocks from idle long polls."""
from types import SimpleNamespace

from creeperman.d140 import channels, pool_capacity


def test_faster_downloads_shrink_the_limit_and_a_stalled_origin_can_be_replaced():
    window = pool_capacity.DownloadWindow(2)
    window.active = True
    for _ in range(3):
        window.sample(.75, .125, .125)
    assert window.limit(32, 1, ()) == (8, 0)
    assert window.limit(4, 1, ()) == (4, 0)
    # One outlier must not instantaneously reprice the entire fleet.
    window.sample(50, .125, .125)
    assert window.limit(32, 1, ()) == (8, 0)
    for _ in range(3):
        window.sample(.125, .125, .125)
    assert window.limit(32, 1, ()) == (3, 0)
    base, _ = window.limit(32, 1, ())
    assert window.limit(32, 1, [.05, .3, .8]) == (base+2, 2)
    assert window.limit(base, 1, [.3]) == (base, 1)
    assert window.limit(32, 1, ()) == (base, 0)
    for _ in range(3):
        window.sample(1, .125, .125)
    assert window.limit(32, 1, ())[0] > base
    # Retained work uses its separate control-bound window.
    window.active = False
    assert window.limit(32, 1, [100]) == (32, 0)


def test_control_and_parser_capacity_both_limit_download_growth():
    window = pool_capacity.DownloadWindow(2)
    window.active = True
    for _ in range(3):
        window.sample(4, 2, 4)
    assert window.limit(32, 1, ()) == (5, 0)
    assert window.limit(32, 4, ()) == (5, 0)  # still limited by the two sockets
    for _ in range(3):
        window.sample(4, 2, 1)
    assert window.limit(32, 1, ()) == (4, 0)
    assert window.limit(32, 2, ()) == (7, 0)


def test_lane_counts_only_held_parser_and_successful_http_service(monkeypatch):
    gate = channels.ParserGate(1)
    lane = channels.TimedLane(gate)
    now = 0.
    monkeypatch.setattr(channels, "time", SimpleNamespace(monotonic=lambda: now))
    gate.acquire()
    assert not lane.acquire(False) and lane.arrived
    now += 80
    gate.release()
    assert lane.acquire()
    now += .25
    lane.release()
    now += 40  # lent the parser for a control round trip
    assert lane.acquire()
    now += .25
    lane.release()
    assert lane.held == .5
    rpc = SimpleNamespace(network_grant=True, submit_seconds=.125, claim_seconds=180)
    window = pool_capacity.DownloadWindow(2)
    lane.network_sample.update(requests=1, header_ns=200000000, body_ns=50000000)
    complete = dict(state="complete", cost={})
    for reply in [dict(state="retry"), dict(complete, late=True), dict(complete, cost={"unknown":True}),
                  dict(complete, cost={"retry_after_s":10})]:
        assert lane.observe(window, rpc, reply) is None
    rpc.network_grant = False
    assert lane.observe(window, rpc, complete) is None
    assert not window.history
    rpc.network_grant = True
    assert lane.observe(window, rpc, complete) == 250
    assert window.history[-1] == (.25, .5, .125)
    # A negotiated profile already has physical clocks. Don't double-count.
    net = dict(requests=2, header_ns=700000000, body_ns=50000000)
    assert lane.observe(window, rpc, dict(state="partial", cost={"network":net})) == 750
    assert window.history[-1] == (.75, .5, .125)
    lane.reset()
    assert not lane.arrived and not lane.held and not lane.network_sample["requests"]
    assert lane.observe(window, rpc, complete) is None


def test_worker_shrinks_and_refills_when_source_speed_changes(tmp_path, monkeypatch):
    """Exercise the scheduler with deterministic service samples and real slots."""
    from threading import Timer
    from time import sleep
    from test_d140_channels import fixture
    from creeperman.d140.worker import Worker

    _, _, _, node = fixture(tmp_path)
    node.values["concurrency"] = "auto"
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=None)
    grant = dict(transport="https", grant=dict(requests_max=1))
    node.client = lambda cfg: SimpleNamespace(claim_batch=lambda *_: {"tasks": [grant]})
    logs = []
    phase = [False]

    def layout(node, *, preferred=None, **kwargs):
        return preferred or 8, 1, preferred or 8

    def tick(worker, *, paused):
        assert not paused
        rpc = worker.frontier
        rpc.claim_batch("w", {})
        worker.on_claim(3)
        lane = worker.parse_gate
        lane.arrived = True
        sleep(.01)
        lane.network_sample.update(requests=1, header_ns=750000000 if phase[0] else 125000000)
        lane.held = rpc.submit_seconds = .125
        return dict(state="complete")

    def log(row):
        logs.append(row)
        if len(logs) == 18:
            phase[0] = True
        if len(logs) == 54:
            phase[0] = False
        if len(logs) >= 85:
            args.stop_file.touch()

    monkeypatch.setattr(channels, "layout", layout)
    monkeypatch.setattr(Worker, "tick", tick)
    timer = Timer(10, args.stop_file.touch)
    timer.start()
    try:
        channels.run(node, args, log)
    finally:
        timer.cancel()
    assert len(logs) >= 85
    assert logs[17]["download_limit"] == logs[-1]["download_limit"] == 3
    assert all(r["target"] <= r["download_limit"] for r in logs)
    assert logs[17]["admission"] <= 3 and logs[-1]["admission"] <= 3
    assert max(row["admission"] for row in logs[30:54]) > 3
    assert all(row["capacity"] == 8 and row["admission"] <= 8 for row in logs)
