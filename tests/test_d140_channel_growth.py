"""Adaptive I/O and parser reservations across memory pressure."""
from types import SimpleNamespace
import threading

import pytest

from creeperman.d140 import channels
from creeperman.d140.worker import Worker
from test_d140_channels import fixture


def test_gate_keeps_work_while_limit_falls_then_grows():
    gate = channels.ParserGate(2)
    assert gate.acquire(False) and gate.acquire(False)
    gate.resize(1)
    gate.release()
    assert not gate.acquire(False)
    started = threading.Event()
    def take():
        gate.acquire()
        started.set()
        gate.release()
    t = threading.Thread(target=take, daemon=True)
    t.start()
    gate.resize(2)
    assert started.wait(2)
    t.join(2)
    assert gate.active == 1
    gate.release()
    with pytest.raises(ValueError):
        gate.release()


def test_growth_past_startup_without_restart_or_new_claim_for_each_idle_slot(tmp_path, monkeypatch):
    _, _, _, node = fixture(tmp_path)
    node.client = lambda cfg: SimpleNamespace()
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=tmp_path/"pause")
    expected = set(range(3))
    slots = set()
    cold, all_started = threading.Event(), threading.Event()
    observations = []
    def layout(node, *, memory=None, cores=None, preferred=None):
        measurement = (3, 2, 3) if cold.is_set() else (1, 1, 1)
        if preferred is not None:
            assert (memory is None or memory > 0) and cores >= 1
            assert preferred == measurement[0]
        return measurement
    def tick(worker, *, paused=False):
        assert not paused
        slot = worker.box.stream_slot
        if not cold.is_set():
            cold.set()
            return dict(state="waiting", reason="memory_pressure", retry_after_s=120)
        observations.append(worker.box.live_room())
        slots.add(slot)
        if slots == expected:
            args.stop_file.touch()
            all_started.set()
        worker.on_claim(2)
        assert all_started.wait(6)
        return dict(state="complete")
    monkeypatch.setattr(channels, "layout", layout)
    monkeypatch.setattr(Worker, "tick", tick)
    # Reevaluate promptly to avoid a wall-clock wait in this test.
    def log(result):
        if result["state"] == "waiting":
            assert result["slot"] == 0
    stop = threading.Timer(12, args.stop_file.touch)
    try:
        stop.start()
        channels.run(node, args, log)
    finally:
        stop.cancel()
    assert slots == expected
    assert {(r["workers"], r["parsers"]) for r in observations} == {(3, 2)}
    assert len(observations) == 3
