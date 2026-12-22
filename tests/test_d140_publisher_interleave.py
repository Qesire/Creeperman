"""Interleave only previously authenticated pages. No HTTP calls."""
import json

import pytest

from creeperman.d140 import publisher_discovery as dc
from creeperman.d140 import publisher_partitions as pp
from creeperman.d140 import publisher_window as pw
from creeperman.d140.common import fingerprint, save
from d140_support import responses
from test_d140_publisher_discovery import PLAN, body, first, url
from test_d140_publisher_partitions import CATEGORIES, FORM, library
from test_d140_publisher_window import AGENT, ROBOTS


def inputs(tmp_path, *, source=True, unrelated=False):
    base = tmp_path / "print"
    base.mkdir()
    pages = dict(first())
    pages[dc.HOME] = FORM
    if source:
        pages[pp.CATEGORIES] = CATEGORIES
        pages[pp.CATALOG] = library()
    for u, raw in pages.items():
        save(base / (fingerprint(u)+".json"), dict(url=u, code=200, bytes=len(raw), sha256=pw._store(base, raw)))
    load = dc.retained(tmp_path)
    old = dc.discover(PLAN, load)
    words = ["餐饮", "橡塑"] + (["未见章节"] if unrelated else [])
    rows = [dict(language="zh", term=w, url=dc.query(w, "zh")) for w in words]
    merged = pp.extend(old, load, rows)
    credits = {p["url"]: dict(sha256=p["sha256"], units=10)
               for p in old["pages"].values() if p["kind"] == "search"}
    return base, merged, credits


def test_book_bound_terms_only_and_legacy_without_chapters(tmp_path):
    for present in (True, False):
        dest = tmp_path / str(present)
        dest.mkdir()
        _, state, credits = inputs(dest, source=present, unrelated=True)
        tasks = pw.verified(dest, state, credits)
        found = pw._chapters(dest, tasks)
        assert {t["term"] for t in tasks if t["key"] in found} == ({"餐饮", "橡塑"} if present else set())
        if not present:
            d = pw.Dispatch(tasks, found, state["plan"]["searches"], {})
            assert [d.take(100) for _ in tasks] == tasks


@pytest.mark.parametrize("width", [1, 2, 4, 9, 16, 64])
def test_preserve_old_order_and_new_fairness_across_overloads(width):
    roots = [dict(key=f"q{i}", url=f"root-{i}") for i in range(12)]
    pages = [dict(key=f"p{i}", url=f"page-{i}") for i in range(80)]
    tasks = pages + roots[::-1]
    root_ids = {t["key"] for t in roots}
    d = pw.Dispatch(tasks, root_ids, roots, {})
    dispatched = [d.take(width) for _ in tasks]
    assert dispatched[0] == roots[0] and dispatched[1] == pages[0]
    assert [t for t in dispatched if t["key"] in root_ids] == roots
    assert [t for t in dispatched if t["key"] not in root_ids] == pages
    assert len({t["key"] for t in dispatched}) == len(tasks)
    assert d.explored == len(roots)
    expected = 2 if width in (1, 2, 4) else {9: 3, 16: 4, 64: 8}[width]
    assert dispatched[expected] == roots[1]


def test_gap_keeps_up_with_live_congestion_and_prior_failures():
    roots = [dict(key=f"q{i}", url=f"root-{i}") for i in range(3)]
    pages = [dict(key=f"p{i}", url=f"page-{i}") for i in range(6)]
    tasks = pages + roots
    d = pw.Dispatch(tasks, {t["key"] for t in roots}, roots, {"root-0": 32, "root-2": 9})
    assert [d.take(w) for w in (16, 16, 16, 4, 1, 1)] == [roots[1], pages[0], pages[1], roots[2], pages[2], roots[0]]
    assert d.explored == 3


def test_failure_reopen_alternates_and_obeys_retry_after(tmp_path):
    base, state, credits = inputs(tmp_path)
    now = [1700000000]

    def run(*events):
        return pw.advance(tmp_path, state, credits, agent=AGENT, capacity=1, clock=lambda: now[0],
                          opener=responses(*events))

    def last():
        record = json.loads((base / "latest.json").read_bytes())
        return json.loads((base / "attempts" / (record["attempt"] + ".json")).read_bytes())

    first_wave = run(ROBOTS, (503, {"Retry-After": "135"}, b""))
    assert first_wave["chapter_starts"] == 1 and first_wave["state"] == "incomplete"
    assert last()["url"] == dc.query("餐饮", "zh")
    assert run() == dict(state="cooldown", until=first_wave["until"])
    now[0] += 136
    second = run(ROBOTS, (503, {"Retry-After": "123"}, b""))
    assert second["chapter_starts"] == 0 and last()["url"] == url(2)
    assert run() == dict(state="cooldown", until=second["until"])
    now[0] += 124
    third = run(ROBOTS, (503, {"Retry-After": "123"}, b""))
    assert third["chapter_starts"] == 1 and last()["url"] == dc.query("橡塑", "zh")


def test_reserved_and_received_chapters_are_not_reissued(tmp_path):
    base, state, credits = inputs(tmp_path)
    waiting = base / "attempts"
    waiting.mkdir()
    a, b = (dc.query(word, "zh") for word in ("餐饮", "橡塑"))
    save(waiting / "reservation.json", dict(url=a, state="reserved"))
    raw = body(1, [1], total=1, count=1, term="橡塑")
    save(base / (fingerprint(b)+".json"), dict(url=b, code=200, bytes=len(raw), sha256=pw._store(base, raw)))
    result = pw.advance(tmp_path, state, credits, agent=AGENT,
                        opener=responses(ROBOTS, (503, {"Retry-After": "61"}, b"")))
    assert result["state"] == "incomplete" and result["outstanding"] == 1
    assert result["chapter_starts"] == 0
    latest = json.loads((base / "latest.json").read_bytes())
    tried = json.loads((waiting / (latest["attempt"] + ".json")).read_bytes())
    assert tried["url"] not in (a, b)
