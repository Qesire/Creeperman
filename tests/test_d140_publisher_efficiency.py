"""The timing signal buys dispatch order, never an award or permission to fetch."""
import json

import pytest

from creeperman.d140 import publisher_discovery as dc, publisher_window as pw, source_tree
from creeperman.d140.common import fingerprint, save
from d140_support import responses
from test_d140_publisher_discovery import FORM, body, loader, url
from test_d140_publisher_window import AGENT, ROBOTS


def period(terms, n=1):
    inputs = {dc.HOME: FORM}
    for t in terms:
        for i in range(1, n + 1):
            u = dc.query(t, "zh") if i == 1 else url(i, t)
            inputs[u] = body(i, [i], next_url=url(i+1, t), total=n+1, count=n+1, term=t)
    state = dc.discover(dc.partitions({"zh": terms}, ()), loader(inputs))
    assert len(state["pending"]) == len(terms) and not state["problems"]
    return state, inputs


def credits(state, samples):
    return {p["url"]: dict(sha256=p["sha256"], units=v, elapsed_ms=ms)
            for p in state["pages"].values() if p["kind"] == "search"
            for v, ms in [samples(p["term"], p["number"])]}


def test_marginal_time_order_fallback_and_no_future_samples():
    state, _ = period(["快", "慢"])
    feedback = credits(state, lambda term, i: (10, 3000) if term == "快" else (20, 30000))
    legacy = {u: dict(sha256=r["sha256"], units=r["units"]) for u, r in feedback.items()}
    assert dc.ranked(state, credits=legacy)[0]["term"] == "慢"
    first, other = dc.ranked(state, credits=feedback)
    assert first["term"] == "快"
    feedback[other["url"]] = dict(sha256="0"*64, units=10**8, elapsed_ms=1)
    assert dc.ranked(state, credits=feedback)[0] == first
    assert dc.ranked(state, credits=feedback, reserved=[first["key"]]) == [other]
    del feedback[dc.query("慢", "zh")]["elapsed_ms"]
    assert dc.ranked(state, credits=feedback)[0] == other  # use pooled time
    for wrong in [0, -1, False, 1.5, "10"]:
        feedback[dc.query("快", "zh")]["elapsed_ms"] = wrong
        with pytest.raises(ValueError):
            dc.ranked(state, credits=feedback)


def test_recent_depletion_is_seen_after_checkpoint_restore(tmp_path):
    state, _ = period(["旧", "新"], 5)
    feedback = credits(state, lambda t, n: ((500 if n == 1 else 0) if t == "旧" else 5, 1000))
    stamp = dc.checkpoint(tmp_path/"state", state)
    assert dc.ranked(dc.restore(tmp_path/"state", expected=stamp), credits=feedback)[0]["term"] == "新"


def test_pricing_preserves_languages_and_lot_identity():
    def leaf(u):
        return source_tree.classify(dict(provider="print", source_id="pastinter-page-x",
            format="html", source_url=u))

    first = leaf(dc.query("software", "en"))
    assert first.area == "en" and first != leaf(dc.query("software", "zh"))
    assert leaf(url(2)) == leaf(url(5))
    assert leaf(url(2)) != leaf(url(3, token="a124"))
    assert leaf(url(2)) != leaf(url(2)+"&lot_8e5e=on")
    assert leaf(url(2)) != leaf(url(3).replace("si_url=on", "si_url=off"))
    assert leaf(url(2)).area == ""
    assert leaf(dc.PRINT+"/url/"+"1"*24) != leaf(dc.PRINT+"/url/"+"2"*24)


def test_bounded_window_receipts_and_failure_rotation(tmp_path):
    state, inputs = period(["快", "慢"])
    base = tmp_path/"print"
    base.mkdir()
    for u, raw in inputs.items():
        save(base/(fingerprint(u)+".json"), dict(url=u, code=200, sha256=pw._store(base, raw),
                                                bytes=len(raw), seconds=2.125))
    result = list(dc.retained_inputs(tmp_path, state))
    assert [r["elapsed_ms"] for _, r, _ in result] == [2125]*2
    feedback = credits(state, lambda term, i: (10, 1000) if term == "快" else (20, 30000))
    assert pw.advance(tmp_path, state, feedback, agent=AGENT, max_starts=0, opener=responses())["requests"] == 0
    first = pw.advance(tmp_path, state, feedback, agent=AGENT, max_starts=1,
                       opener=responses(ROBOTS, (404, {}, b"")))
    assert first["pages"] == first["remaining"] == 1
    latest = json.loads((base/"latest.json").read_bytes())
    attempt = json.loads((base/"attempts"/(latest["attempt"]+".json")).read_bytes())
    assert attempt["url"] == url(2, "快")
    raw = body(2, [2], total=2, count=2, term="慢")
    second = pw.advance(tmp_path, state, feedback, agent=AGENT, max_starts=1,
                        opener=responses(ROBOTS, (200, {}, raw)))
    assert second["pages"] == 1
    assert dc.retained(tmp_path)("print", url(2, "慢")) == raw


def test_rotation_survives_new_pages_and_restarts():
    rotation = dict(starts=0, cursor="")
    starts = []
    for turn in range(24):
        tasks = [dict(url=f"{word}/{turn}", key=f"{word}-{turn}", term=word, language="en")
                 for word in ("winner", "cold", "depleted", "new")]
        queue = pw.Dispatch(tasks, set(), [], {}, rotation=dict(rotation))
        starts.append(queue.take(1)["term"])
        rotation = queue.rotation
    assert starts.count("winner") == 21 and set(starts[7::8]) == {"cold", "depleted", "new"}


def test_timing_credit_propagates_only_from_receipt(tmp_path):
    from test_d140_publisher_stream import harness, original
    at, receipt, raw = original()
    with_cost = harness(tmp_path, inputs=[(at, dict(receipt, elapsed_ms=1500), raw)])
    assert with_cost["credits"][receipt["url"]]["elapsed_ms"] == 1500
    assert "elapsed_ms" not in harness(tmp_path)["credits"][receipt["url"]]


def test_actual_dns_exception_cannot_be_reported_as_received_or_fan_out(tmp_path):
    import socket
    state, inputs = period(["快", "慢"])
    base = tmp_path/"print"
    base.mkdir()
    for u, raw in inputs.items():
        save(base/(fingerprint(u)+".json"), dict(url=u, code=200, sha256=pw._store(base, raw), bytes=len(raw)))

    calls = []
    def dns(url, agent, timeout):
        calls.append(url)
        raise socket.gaierror("unavailable")

    args = dict(agent=AGENT, clock=lambda: 1700000000, capacity=2, opener=dns)
    failed = pw.advance(tmp_path, state, {}, **args)
    assert failed["state"] == "incomplete" and failed["received_pages"] == 0
    assert failed["pages"] == failed["failed_pages"] == failed["remaining"] == 1
    assert failed["bytes"] == 0 and failed["statuses"] == {"network_gaierror": 1}
    assert failed["until"] >= args["clock"]() + 30
    assert pw.advance(tmp_path, state, {}, **args)["state"] == "cooldown"
    (base/"latest.json").unlink()
    assert pw.advance(tmp_path, state, {}, **args)["state"] == "cooldown"
    assert calls == [dc.HOME+"robots.txt"]


def test_incomplete_wave_retains_successful_sibling(tmp_path):
    state, inputs = period(["快", "慢"])
    base = tmp_path/"print"
    base.mkdir()
    for u, raw in inputs.items():
        save(base/(fingerprint(u)+".json"), dict(url=u, code=200, sha256=pw._store(base, raw), bytes=len(raw)))
    result = pw.advance(tmp_path, state, {}, capacity=1, agent=AGENT,
                        opener=responses(ROBOTS, (404, {}, b""), (200, {}, b"available")))
    assert result["state"] == "incomplete" and result["pages"] == 2
    assert result["received_pages"] == result["failed_pages"] == 1
    assert len(pw.verified(tmp_path, state, {})) == 1
