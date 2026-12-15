from types import SimpleNamespace

import pytest

from creeperman import recall_offline as ocr
from creeperman.recall_stage_gate import StageGate, measured_archive_get


class Clock:
    t = 0.

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


def test_metadata_is_bounded_and_body_stays_spaced():
    clock = Clock()
    gate = StageGate(clock, clock.advance)
    assert gate.begin(True, 100)
    gate.request(True, clock.advance, 4)
    assert gate.begin(False, 100)
    gate.request(False, clock.advance, 3)
    gate.finish(True)
    assert gate.begin(True, 100)
    assert clock() == 7.5
    gate.request(True, clock.advance, .25)
    assert gate.begin(False, 100)
    assert clock() == 10
    gate.request(False, clock.advance, .25)
    gate.finish(True)
    report = gate.close()
    assert clock() == 13.25
    assert report['early_seconds'] == .25
    assert report['editions'] == 2


def test_deadline_error_and_changing_clock():
    clock = Clock()
    gate = StageGate(clock, clock.advance)
    with pytest.raises(ValueError):
        StageGate(clock, clock.advance, interval=.01)
    gate.request(True, clock.advance, 1)
    gate.request(False, clock.advance, 10)
    gate.finish(False)
    assert not gate.begin(True, 14)
    assert clock() == 11
    assert gate.begin(True, 15)
    assert clock() == 14
    assert not gate.close()['early_metadata']


class Response:
    def __init__(self, code, hop='/download/p/name'):
        self.status_code = code
        self.headers = {'Location': hop}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def iter_content(self, n):
        assert n == 65536
        yield b'check'


def read(replies, samples, cap=10):
    def get(url, **opts):
        assert opts['stream'] and not opts['allow_redirects']
        return next(replies)
    session = SimpleNamespace(cookies={}, get=get)
    return measured_archive_get(ocr, session, 'https://archive.org/download/p/name', cap, samples)


def test_trace_has_no_url_and_never_follows_off_archive():
    log = []
    assert read(iter([Response(302), Response(200)]), log) == b'check'
    assert [r[-1] for r in log] == ['redirect', 'read']
    assert 'download' not in str(log)
    assert log[1][5] == 5
    with pytest.raises(ValueError, match='archive only'):
        read(iter([Response(302, 'https://example.org/')]), log)
    with pytest.raises(ValueError, match='too large'):
        read(iter([Response(200)]), log, 4)
    assert log[-1][-1] == 'error'


@pytest.mark.parametrize('code', [403, 429, 503])
def test_provider_stop_passes_through(code):
    log = []
    with pytest.raises(ocr.Status) as exc:
        read(iter([Response(code)]), log)
    assert exc.value.code == code and log[0][1] == code
