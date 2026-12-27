"""Separate a query's GET time from the origin's shared acquisition costs."""
from contextlib import contextmanager
from time import monotonic
from types import SimpleNamespace

import pytest

from creeperman.d140 import acquire, publisher_discovery as d, publisher_window as pw
from creeperman.d140.common import database, decode, fingerprint
from d140_support import responses
from test_d140_publisher_directories import book, catalogue
from test_d140_publisher_discovery import ROOT, url
from test_d140_publisher_feed import content, make, setup, take
from test_d140_publisher_window import AGENT, ROBOTS, project


def test_feed_charges_full_attempt_but_prices_the_single_get(tmp_path, monkeypatch):
    hub, worker, inbox, out, now = setup(tmp_path)
    assert worker.tick()["state"] == "waiting"
    fake = responses(ROBOTS, (200, {}, content(1)), (200, {}, content(2)), (503, {}, b""))
    meter = [0]
    monkeypatch.setattr(acquire, "time", SimpleNamespace(monotonic=monotonic, perf_counter_ns=lambda: meter[0]))

    @contextmanager
    def transport(uri, agent, timeout, *, check_deadline):
        check_deadline()
        rules = uri.endswith("/robots.txt")
        with fake(uri, agent, timeout) as response:
            meter[0] += 6_000_000_000 if rules else 100_000_001
            original = response.read

            def read(n):
                block = original(n)
                if block:
                    meter[0] += 1_000_000_000 if rules else 200_000_000
                return block

            response.read = read
            yield response
            # Include time outside network reads in the full receipt only.
            now[0] += 10 if rules else 1

    transport._d140_source_network = True
    service = make(tmp_path, hub, transport)
    for uri, requests, seconds in ((ROOT, 2, 11), (url(2), 1, 1)):
        assert service.tick()["wave"]["requests"] == requests
        ref, raw = d._receipt(tmp_path, "print", uri)
        assert ref["seconds"] == seconds and ref["page_get_ns"] == 300_000_001
        assert ref["cost"]["network"] == dict(requests=requests, header_ns=100_000_001+6_000_000_000*(requests-1),
                                                body_ns=200_000_000+1_000_000_000*(requests-1))
        assert d.retained_record(ref, raw)[1]["elapsed_ms"] == 301
        take(worker, inbox, out, hub)
    # Rebuild from stored receipts. Repricing does not need the in-memory cache.
    offline = make(tmp_path, hub, responses(), acquire=False)
    prices = offline._prices(offline._read(), catalogue(book("Directory")))
    assert {u: row["elapsed_ms"] for u, row in prices.items()} == {ROOT: 301, url(2): 301}
    assert service.tick()["wave"]["failed_pages"] == 1
    [failed] = [r for p in (tmp_path/"print"/"attempts").glob("*.json")
                if (r := decode(p.read_bytes()))["state"] == "incomplete"]
    assert "page_get_ns" not in failed and failed["code"] == 503
    assert not d._receipt(tmp_path, "print", url(3))
    with database(hub.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 4
    worker.close()


def test_offline_replay_uses_recorded_duration_not_memory_speed(tmp_path):
    base, _, state = project(tmp_path)
    now = [100]
    fake = responses(ROBOTS, (200, {}, b"page"))

    def playback(uri, agent, timeout):
        if uri == url(2):
            now[0] += 7.125
        return fake(uri, agent, timeout)

    assert pw.advance(tmp_path, state, {}, agent=AGENT, clock=lambda: now[0], opener=playback)["pages"] == 1
    ref = decode((base/(fingerprint(url(2))+".json")).read_bytes())
    assert "page_get_ns" not in ref
    assert d.retained_record(ref, b"page")[1]["elapsed_ms"] == 7125


@pytest.mark.parametrize("ns", [True, None, 0, -1, 2.25, "1000000", 2**63])
def test_invalid_page_timing_cannot_gain_priority(ns):
    with pytest.raises(ValueError):
        d.retained_record(dict(url=ROOT, sha256="0"*64, bytes=1, page_get_ns=ns, seconds=20), b"x")
