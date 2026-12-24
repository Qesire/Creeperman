"""Network/parse split, provider contract and durable timing feedback."""
import io
import threading
import time
from types import SimpleNamespace
import pytest

from creeperman.d140 import channels
from creeperman.d140.acquire import Acquisition, Stop
from creeperman.d140.common import DEFAULT_LIMITS, MIB, database
from creeperman.d140.worker import Worker
from d140_support import Fleet, responses
from test_d140_publication import enabled, reserve, release
from test_d140_pacing import sample


def test_parallel_acquisition_uses_real_floors_but_does_not_sleep_an_extra_round_trip(tmp_path):
    f = enabled(Fleet(tmp_path))
    _, grant = reserve(f, "test")
    assert grant["windowed"] is True
    grant.update(source_url="https://archive.example.org/get",requests_max=5)
    cost = dict(unknown=False, bytes=0, requests=0)
    sleeps = []
    def sleep(dt):
        sleeps.append(dt)
        f.now += dt
    tx = Acquisition({"grant":grant},cost,lambda c:None,agent="test",timeout=1,clock=f.clock,sleep=sleep,
                     opener=responses((200,{},b"a"),(200,{},b"a"),
                                      (200,{"x-rate-limit-limit":"1","x-rate-limit-interval":"4s"},b"a"),
                                      (429,{"Retry-After":"123"},b"")))
    for _ in range(3):
        tx.get(tx.url, io.BytesIO(), 1)
    assert not sleeps
    with pytest.raises(Stop):
        tx.get(tx.url, io.BytesIO(), 1)
    assert sleeps == [4] and cost["retry_after_s"] >= 123
    assert cost["requests"] == 4 and cost["pace"]["count"] == 3


def test_one_500_does_not_throttle_the_next_independent_lease(tmp_path):
    f = enabled(Fleet(tmp_path))
    assert reserve(f, "a")
    release(f, "a", sample())
    failed = dict(sample(), last_status=500)
    assert reserve(f, "b")
    release(f, "b", failed)
    assert reserve(f, "c")
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (2,0)
    release(f, "c", failed)
    assert not reserve(f, "d")
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT width,pressure FROM origin_windows").fetchone()) == (1,1)


def test_memory_budget_is_shared_and_parser_failure_releases_reservation():
    f = SimpleNamespace(values=dict(memory_reserve=80*MIB,concurrency="auto"),limits=DEFAULT_LIMITS)
    slots, parsers = channels.capacity(f, memory=520*MIB, cores=2)
    assert slots >= 4 and parsers == 1
    assert channels.capacity(f, memory=100*MIB, cores=2) == (1,1)
    assert channels.capacity(f, memory=3000*MIB, cores=2)[1] == 2
    w = Worker.__new__(Worker)
    w.parse_gate = threading.BoundedSemaphore(1)
    w.parsing = False
    w.http_memory = None
    w.clock = time.time
    w._report = lambda lease,state,reason,cost: (state,reason)
    def fail(lease,cost):
        w.local_processing()
        assert not w.parse_gate.acquire(blocking=False)
        w.local_processing()
        raise Stop("service_backoff_429")
    w._run = fail
    assert w._execute({}, {})[0] == "retry"
    assert w.parse_gate.acquire(blocking=False)
