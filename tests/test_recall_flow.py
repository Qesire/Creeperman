import json
import threading
import pytest

from creeperman.recall_flow import downloads, valid_metadata


@pytest.mark.parametrize("doc", [{}, [], None, {"metadata": {}},
    {"metadata": {"identifier": "other"}, "files": []},
    {"metadata": {"identifier": "mag"}, "files": [{}]}])
def test_empty_or_wrong_cache_is_retryable(doc):
    assert not valid_metadata("mag", json.dumps(doc))


def test_well_formed_metadata_is_reusable():
    assert valid_metadata("mag", b'{"metadata":{"identifier":"mag"},"files":[{"name":"a_djvu.txt"}]}')
    assert not valid_metadata("mag", b'{"metadata":')


def test_slow_issue_does_not_hold_up_new_scheduling():
    fourth = threading.Event()
    active = 0
    high = 0
    lock = threading.Lock()

    def fetch(n):
        nonlocal active, high
        with lock:
            active += 1
            high = max(high, active)
        if n == 0:
            assert fourth.wait(5)
        if n == 3:
            fourth.set()
        with lock:
            active -= 1
        return n * n

    pairs = list(downloads(range(9), fetch, lambda: False))
    assert sorted(pairs) == [(n, n*n) for n in range(9)]
    assert high <= 3 and not active


def test_provider_backoff_preserves_completed_work():
    stop = threading.Event()
    def fetch(n):
        stop.set()
        return "cooldown"
    assert list(downloads(range(100), fetch, stop.is_set, workers=1)) == [(0, "cooldown")]
    assert not list(downloads(range(100), fetch, stop.is_set))


def test_recheck_if_source_stops_during_refresh():
    stop = threading.Event()
    def items():
        stop.set()
        yield "no"
    assert list(downloads(items(), pytest.fail, stop.is_set)) == []
    with pytest.raises(ValueError):
        list(downloads([], pytest.fail, stop.is_set, workers=4))


def test_adaptive_archive_window():
    from creeperman.recall_flow import AdaptiveWindow
    w=AdaptiveWindow()
    assert w.allowed(3)==3
    for i in range(20):w.observe('')
    assert w.allowed(3)==5 and w.allowed(1)==1
    for x in ['','','','ReadTimeout','HTTP 500']:w.observe(x)
    assert w.allowed(3)==4
    w.observe('HTTP 429')
    for i in range(25):w.observe('')
    assert w.allowed(3)==0
    with pytest.raises(ValueError):
        list(downloads([],pytest.fail,lambda:False,workers=6,capacity=lambda:6))

def test_general_memory_mode_never_reads_game(monkeypatch):
    from creeperman import recall_memory as m
    monkeypatch.setattr(m,'GAME_RESERVE_ENABLED',False)
    monkeypatch.setattr(m,'game_bytes',lambda:pytest.fail('game sampling disabled'))
    assert m.game_sample()==(0,0)
