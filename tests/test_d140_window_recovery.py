"""Physical debits, grant expiry and individual page cooldowns across restarts."""
import json

import pytest

from creeperman.d140 import publisher_discovery as dc, publisher_window as pw
from creeperman.d140.common import fingerprint, save
from d140_support import responses
from test_d140_publisher_discovery import FORM, body, url
from test_d140_publisher_window import AGENT, ROBOTS, project


NOW = 1_700_000_000


def run(root, state, now, *events, opener=None, **kwargs):
    return pw.advance(root, state, {}, agent=AGENT, clock=lambda: now, capacity=1,
                      opener=opener or responses(*events), **kwargs)


def test_interrupted_grant_keeps_charge_once_and_new_attempt_only_after_expiry(tmp_path):
    base, load, state = project(tmp_path)

    class Interrupted(Exception):
        pass

    def interrupt(address, agent, timeout):
        if address.endswith("/robots.txt"):
            return responses(ROBOTS)(address, agent, timeout)
        assert address == url(2)
        raise Interrupted

    with pytest.raises(Interrupted):
        run(tmp_path, state, NOW, opener=interrupt)
    [path] = (base/"attempts").glob("*.json")
    original = json.loads(path.read_bytes())
    expires = original["expires_at"]
    assert expires > NOW and original["state"] == "reserved"
    assert original["cost"]["requests"] == 2 and original["cost"]["unknown"]
    assert original["cost"]["bytes"] == len(ROBOTS[2])
    wait = run(tmp_path, state, expires - 1)
    assert wait["state"] == "cooldown" and wait["until"] == expires and wait["outstanding"] == 1
    after = run(tmp_path, state, expires)
    assert after["state"] == "cooldown" and after["until"] == expires + 30
    assert after["deferred"] == 1 and not after["outstanding"]
    recovered = path.read_bytes()
    item = json.loads(recovered)
    assert item["state"] == "incomplete" and item["error"] == "interrupted"
    assert item["cost"] == original["cost"] and item["attempt"] == original["attempt"]
    assert run(tmp_path, state, expires + 29) == after
    page = body(2, [3, 4], next_url=url(3))
    result = run(tmp_path, state, expires + 30, ROBOTS, (200, {}, page))
    assert result["state"] == "received" and result["requests"] == 2
    assert load("print", url(2)) == page
    assert run(tmp_path, state, expires + 120)["state"] == "idle"
    assert path.read_bytes() == recovered
    journals = [json.loads(p.read_bytes()) for p in (base/"attempts").glob("*.json")]
    assert len(journals) == 2 and sum(v["cost"]["requests"] for v in journals) == 4


@pytest.mark.parametrize("code", [404, 410, 500])
def test_failed_url_backoff_progresses_and_caps_without_latest_pointer(tmp_path, code):
    base, _, state = project(tmp_path)
    now = NOW
    for wait in (30, 60, 120, 240, 480, 960, 1920, 3600, 3600):
        wave = run(tmp_path, state, now, ROBOTS, (code, {}, b""))
        assert wave["state"] == "incomplete" and wave["failed_pages"] == 1
        assert wave["page_until"] == wave["until"] == now + wait
        (base/"latest.json").unlink()
        now += wait
        blocked = run(tmp_path, state, now-1)
        assert blocked["state"] == "cooldown" and blocked["until"] == now
    assert len(list((base/"attempts").glob("*.json"))) == 9


def test_new_sibling_next_can_run_while_a_failed_page_waits(tmp_path):
    plan = dc.partitions({"zh": ["甲", "乙"]}, ())
    inputs = {dc.HOME: FORM}
    for t in ("甲", "乙"):
        inputs[dc.query(t, "zh")] = body(1, [1], total=3, count=3, term=t, next_url=url(2, t))
    base = tmp_path/"print"
    base.mkdir()
    for u, raw in inputs.items():
        save(base/(fingerprint(u)+".json"), dict(url=u, code=200, bytes=len(raw), sha256=pw._store(base, raw)))
    load = dc.retained(tmp_path)
    state = dc.discover(plan, load)
    first, second = dc.ranked(state)
    start = run(tmp_path, state, NOW, ROBOTS, (404, {}, b""), max_starts=1)
    assert start["remaining"] == 1 and start["until"] == NOW and start["page_until"] == NOW+30
    third = url(3, second["term"])
    other = body(2, [2], total=3, count=3, term=second["term"], next_url=third)
    ok = run(tmp_path, state, NOW, ROBOTS, (200, {}, other))
    assert ok["received_pages"] == 1 and ok["page_until"] == NOW+30 and ok["until"] == NOW
    assert load("print", second["url"]) == other and load("print", first["url"]) is None
    new = dc.discover(plan, load, previous=state)
    assert not new["problems"] and {t["url"] for t in new["pending"]} == {first["url"], third}
    tail = body(3, [3], total=3, count=3, term=second["term"])
    advance = run(tmp_path, new, NOW, ROBOTS, (200, {}, tail))
    assert advance["received_pages"] == 1 and load("print", third) == tail
    new = dc.discover(plan, load, previous=new)
    assert not new["problems"] and new["pending"] == [first]
    assert run(tmp_path, new, NOW+1)["until"] == NOW+30
    assert json.loads((base/"latest.json").read_bytes())["until"] == NOW


def test_an_earlier_overlapping_backoff_survives_a_later_clock_write(tmp_path):
    base, _, state = project(tmp_path)
    wave = run(tmp_path, state, NOW, ROBOTS, (429, {"Retry-After": "170"}, b""))
    assert wave["until"] == NOW+170
    # A different job wrote the pointer while the 429 awaited owner collection.
    save(base/"latest.json", dict(host=pw.HOST, at=NOW+1, width=1, cost={}, until=NOW+1), replace=True)
    assert run(tmp_path, state, NOW+2) == dict(state="cooldown", until=NOW+170)
