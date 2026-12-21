"""The publisher clock, grants and links must survive interruptions."""
import json

import pytest

from creeperman.d140 import publisher_window as pw
from creeperman.d140.common import fingerprint, save
from d140_support import responses
from test_d140_publisher_discovery import d, PLAN, body, first, url

AGENT = "Creeperman/0.3"
ROBOTS = (200, {}, b"User-agent: *\nAllow: /\n")


def project(tmp_path):
    base = tmp_path / "print"
    base.mkdir()
    for u, raw in first().items():
        save(base / (fingerprint(u)+".json"), dict(url=u, code=200, bytes=len(raw), sha256=pw._store(base, raw)))
    load = d.retained(tmp_path)
    return base, load, d.discover(PLAN, load)


def test_restart_recovers_success_before_sending_again(tmp_path):
    base, load, state = project(tmp_path)
    assert [t["url"] for t in pw.verified(tmp_path, state, {})] == [url(2)]
    raw = body(2, [3, 4], next_url=url(3))
    result = pw.advance(tmp_path, state, {}, agent=AGENT, opener=responses(ROBOTS, (200, {}, raw)))
    assert result["requests"] == 2 and result["pages"] == 1 and load("print", url(2)) == raw
    path = base / (fingerprint(url(2)) + ".json")
    path.unlink()
    assert pw.advance(tmp_path, state, {}, agent=AGENT, opener=responses())["state"] == "idle"
    assert path.exists() and load("print", url(2)) == raw
    updated = d.discover(PLAN, load, previous=state)
    assert [t["url"] for t in pw.verified(tmp_path, updated, {})] == [url(3)]


def test_foreign_children_and_bad_receipts(tmp_path):
    base, load, state = project(tmp_path)
    page = state["pending"][0]
    page["url"] = "https://else.invalid/search?p=1"
    with pytest.raises(ValueError):
        pw.verified(tmp_path, state, {})
    state = d.discover(PLAN, load)
    parent = json.loads((base / (fingerprint(state["pending"][0]["parent"]["url"])+".json")).read_bytes())
    (base / (parent["sha256"]+".body")).write_bytes(b"modified")
    with pytest.raises(ValueError, match="changed original"):
        pw.advance(tmp_path, state, {}, agent=AGENT, opener=responses())


def test_outstanding_stays_reserved(tmp_path):
    base, _, state = project(tmp_path)
    path = base/"attempts"
    path.mkdir()
    save(path/"reserved.json", dict(url=url(2), state="reserved"))
    assert pw.advance(tmp_path, state, {}, agent=AGENT, opener=responses()) == dict(state="idle", outstanding=1)


def test_adapt_and_only_shrink_once_for_an_overlapping_wave():
    window = pw.Window(4, 7, latency=1)
    for sample in (1, 1, 1, 30):
        window.response(sample, started=1, now=5)
    assert window.width == 5 and window.latency == 1
    window.response(None, hard=True, started=2, now=9)
    window.response(None, hard=True, started=3, now=10)
    assert window.width == 2
    for _ in range(sum((2, 3, 4, 5, 6, 7, 7))):
        window.response(1, started=11, now=12)
    assert window.width == window.peak == 7
    for _ in range(7):
        window.response(2, started=12, now=14)
    assert window.width == 5


def test_adaptive_timeout_handles_slow_queries_without_runaway():
    assert pw.timeout_for([]) == 30
    stalled = [(i, 301, False) for i in range(128)]
    assert pw.timeout_for(stalled) == 30
    assert pw.timeout_for(stalled + [(129, 16, True)]) == 32
    assert pw.timeout_for(stalled + [(130+i, 3, True) for i in range(128)]) == 30
    assert pw.timeout_for([(1, 11, True), (2, 29, True), (3, 30, False)]) == 50


def test_retry_after_survives_reopen(tmp_path):
    base, load, state = project(tmp_path)
    def clock():
        return 1700000000
    r = pw.advance(tmp_path, state, {}, agent=AGENT, clock=clock,
                   opener=responses(ROBOTS, (429, {"Retry-After": "125"}, b"")))
    assert r["state"] == "incomplete" and r["until"] >= clock()+125 and not load("print", url(2))
    assert pw.advance(tmp_path, state, {}, agent=AGENT, clock=clock, opener=responses()) == dict(
        state="cooldown", until=r["until"])


def test_robots_disallow_prevents_page_request(tmp_path):
    _, load, state = project(tmp_path)
    r = pw.advance(tmp_path, state, {}, agent=AGENT,
                   opener=responses((200, {}, b"User-agent: *\nDisallow: /search\n")))
    assert r["requests"] == 1 and r["state"] == "incomplete" and not load("print", url(2))
