"""Dynamic transport reservations, confirmed grants and verify-time handoff."""
from types import SimpleNamespace
import threading

import pytest

from creeperman.d140 import channels, pool_capacity
from creeperman.d140.common import DEFAULT_LIMITS, MIB


def test_mixed_claims_drive_the_network_mix_and_narrow_lanes_cannot_vote(monkeypatch):
    monkeypatch.setattr(pool_capacity, "file_capacity", lambda n: n)
    node = SimpleNamespace(limits=DEFAULT_LIMITS,
                           values=dict(concurrency="auto", memory_reserve=256*MIB,
                                       capabilities=["periodical", "html"]))
    mix = pool_capacity.TransferMix()

    def fit(target=None, memory=3200*MIB):
        shape = channels.layout(node, memory=memory, cores=2, preferred=target)
        return mix.fit(node.limits, memory, node.values["memory_reserve"], shape)

    assert fit(34) == (34, 2, 34)
    assert mix.observe("periodical", False, 2)
    assert fit(34) == (34, 2, 2)
    assert fit() == (122, 2, 2)
    assert mix.observe("html", False, 2)
    for _ in range(122):
        assert not mix.observe("periodical", True, 2)
    assert fit() == (73, 2, 37)
    assert mix.observe("html", False, 2)
    assert not mix.observe("html", False, 2)
    assert fit() == (52, 2, 52)
    assert fit(memory=128*MIB) == (1, 1, 1)
    mix.observe("periodical", False, 2)
    mix.observe("periodical", False, 2)
    assert fit() == (122, 2, 2)


def test_mix_never_exceeds_the_available_buffers_or_file_limit(monkeypatch):
    monkeypatch.setattr(pool_capacity, "file_capacity", lambda n: min(81, n))
    limits = DEFAULT_LIMITS
    node = SimpleNamespace(limits=limits, values=dict(concurrency="auto",
            memory_reserve=256*MIB, capabilities=["periodical", "html"]))
    parse, general, ocr = pool_capacity.buffers(limits)
    mix = pool_capacity.TransferMix()
    for kind in ("html", "periodical", "periodical", "html", "html"):
        mix.observe(kind, False, 2)
        for mb in range(560, 3800, 47):
            before = channels.layout(node, memory=mb*MIB, cores=2)
            slots, parsers, wide = mix.fit(limits, mb*MIB, 256*MIB, before)
            assert 1 <= parsers <= wide <= slots <= before[0] <= 81
            assert parsers*parse + wide*general + (slots-wide)*ocr <= (mb-256)*MIB


def test_one_stale_offer_does_not_wake_a_pool_and_real_growth_recovers():
    quotes = pool_capacity.Quotes(24)
    assert quotes.room(0, 2, 64) == 2
    assert quotes.room(0, 20, 0) == 0
    quotes.empty(2, 4, 8, 1)
    assert not quotes.grant(1, 8)
    assert quotes.room(4, 8, 64) == 0
    assert quotes.room(4, 5, 64) == 3
    quotes.empty(3, 4.9, 3, 20)  # stale overlapping empty cannot move the deadline
    assert quotes.room(5, 8, 64) == 1
    assert quotes.grant(5, 9) and quotes.room(5.5, 9, 64) == 2
    assert quotes.grant(5.5, 11) and quotes.room(6, 11, 64) == 4
    assert quotes.room(6, 11, 1) == 1


def test_repeated_false_quotes_back_off_until_one_measured_cycle():
    quotes = pool_capacity.Quotes(24)
    for n, delay in enumerate((1, 2, 4, 5, 5)):
        now = 10 * (n + 1)
        quotes.empty(now-1, now, 8, 1, 5)
        assert quotes.forecast == now + delay
        assert quotes.room(now, 7, 99) == 1
        assert not quotes.room(now, 8, 99)
    assert quotes.grant(55, 9)
    quotes.empty(56, 57, 9, 1, 5)
    assert quotes.forecast == 58


@pytest.mark.parametrize("fmt,stage,active,lend", [
    ("periodical", "verify", True, True),
    ("periodical", "parse", True, False),
    ("html", "verify", True, False),
    ("periodical", "verify", False, False),
])
def test_only_an_owned_pre_parse_ocr_permit_can_be_lent(fmt, stage, active, lend):
    gate = channels.ParserGate(1)
    worker = SimpleNamespace(parse_gate=gate, parsing=active)
    gate.acquire()

    class Backend:
        def claim_batch(self, node, body):
            if "renew" not in body:
                return {"tasks": [{"format": fmt}]}
            assert gate.acquire(False) is lend
            if lend:
                gate.release()
            return {"renewal": {"active": True}}

    rpc = channels.Calls(Backend(), threading.BoundedSemaphore(1), worker)
    rpc.claim_batch("worker", {"capabilities": [fmt]})
    rpc.claim_batch("worker", {"renew": {"stage": stage, "network_done": {}}})
    assert rpc.released and rpc.yielded is lend
    assert gate.active == 1
    gate.release()


def test_renewal_transport_failure_returns_the_permit_without_a_false_release():
    gate = channels.ParserGate(1)
    worker = SimpleNamespace(parse_gate=gate, parsing=True)

    class Backend:
        def claim_batch(self, node, body):
            if "renew" not in body:
                return {"tasks": [{"format": "periodical"}]}
            assert gate.active == 0
            raise OSError("controller unavailable")

    gate.acquire()
    rpc = channels.Calls(Backend(), threading.BoundedSemaphore(1), worker)
    rpc.claim_batch("worker", {"capabilities": ["periodical"]})
    with pytest.raises(OSError):
        rpc.claim_batch("worker", {"renew": {"stage": "verify", "network_done": {}}})
    assert gate.active == 1 and not rpc.released
    gate.release()
    rpc.begin_tick()
    assert not rpc.yielded and not rpc.narrow and rpc.format is None
