"""Independent receipt and scheduling fixtures. No live ledger or archive needed."""
from collections import Counter
from copy import deepcopy
import hashlib
import json
from types import SimpleNamespace

import pytest

from creeperman.recall_recent_yield import RecentYield, mixed_recent, recent_scores
from creeperman.recall_series_policy import VERSION, LiveRank, rank_series


def snapshot(samples):
    series = rank_series(samples)
    scores = {k: v["score"] for k, v in series.items() if v["promote"] and v["score"] > 0}
    done = sum(r[-1] for r in samples)
    return dict(cursor=15302 + done, started=1, through=len(samples), successes=done,
                version=VERSION, series=series, scores=scores)


def reports():
    # Historically strong A is now slow and empty. C has the same capped units
    # as B but more attributable literals. D has matching results and failed requests.
    historic = [("A", 5, 100000, 4, 45000, True)] * 100
    for s in "BCD":
        historic += [(s, 5, 10000, 1, 10000, True)] * 2
    recent = [("A", 30, 0, 0, 0, True), ("B", 5, 10000, 0, 0, True),
              ("C", 5, 10000, 1, 10000, True), ("D", 5, 10000, 1, 10000, True),
              ("D", 15, 0, 0, 0, False)] * 300
    return snapshot(historic), snapshot(historic + recent)


def test_closed_deltas_include_empty_failure_and_literal():
    start, end = reports()
    before = deepcopy((start, end))
    assert end["scores"]["A"] > end["scores"]["B"]
    s = recent_scores(start, end, end["scores"])
    assert s["C"] > s["D"] > s["B"] > s["A"] > 0
    assert s["C"] == pytest.approx((1500 + 120 * 10 / 40) / 1620)
    assert s["D"] == pytest.approx((1500 + 120 * 10 / 40) / 6120)
    assert before == (start, end)


def test_cap_and_minimum_promoted_editions():
    past = [("A", 1, 0, 0, 0, True)]
    end = snapshot(past + [("B", 2, 10**9, 900, 10**8, True)] * 2
                   + [("C", 1, 10**9, 900, 10**8, True)])
    assert recent_scores(snapshot(past), end, end["scores"]) == {"B": pytest.approx(80 / 124)}


@pytest.mark.parametrize("damage", ["rewind", "series", "negative", "origin", "unpublished", "nan"])
def test_no_unmatched_deltas(damage):
    start, end = reports()
    published = end["scores"].copy()
    if damage == "rewind":
        end["cursor"] = start["cursor"]
    if damage == "series":
        end["series"].pop("B")
    if damage == "negative":
        end["series"]["A"]["seconds"] = 0
    if damage == "origin":
        start["started"] += 1
    if damage == "unpublished":
        published["A"] += 1
    if damage == "nan":
        start["series"]["A"]["seconds"] = float("nan")
    with pytest.raises(ValueError):
        recent_scores(start, end, published)


def test_live_refresh_pins_current_and_retains_fallback(tmp_path):
    low, high = reports()
    path = tmp_path / "priority.json"
    def publish(data):
        payload = json.dumps(data)
        path.write_text(json.dumps(dict(payload=payload, sha256=hashlib.sha256(payload.encode()).hexdigest())))
    def detail(data):
        (tmp_path / f"score-{data['cursor']}.json").write_text(json.dumps(data))
    policy = RecentYield(SimpleNamespace(_rank=LiveRank(path), select_due=lambda *args: "fallback"), {})
    assert policy.current() == {}
    publish(low)
    detail(low)
    detail(high)
    assert policy.current() == low["scores"]
    assert policy.select_due([], [], 1, (), None) == "fallback"
    publish(high)
    expected = recent_scores(low, high, high["scores"])
    assert policy.current() == expected
    publish(low)
    assert policy.current() == expected
    path.write_text("bad")
    assert policy.current() == expected
    damaged = deepcopy(high)
    damaged["cursor"] += 1
    publish(damaged)
    assert policy.current() == damaged["scores"]
    assert policy.select_due([], [], 1, (), None) == "fallback"


def test_slots_retries_pilots_novel_and_title_preserved():
    learning = {s: dict(issues=2) for s in "ABCDT"}
    policy = RecentYield(None, learning)
    policy.scores = {"A": 1, "B": 3, "C": 1, "D": 1}
    rows = [(f"id{n}", s, dict(year=2001, resource_title=int(s == "T")))
            for n, s in enumerate("AABANT" + "A" * 10 + "B" * 10 + "C" * 10 + "D" * 10)]
    selected = policy.select_due(rows, rows[:2], 10, ["absent", "ID1", "id2", "id3"], lambda xs, n: xs[:n])
    assert selected[:4] == rows[:4]
    assert rows[4] in selected and rows[5] in selected
    assert len(set(r[0] for r in selected)) == len(selected) == 10
    assert all(r in rows for r in selected)
    assert policy.select_due(rows, rows[:2], 2, (), lambda xs, n: []) == rows[:2]


def test_diverse_when_available_and_fill_when_not():
    learning = {s: dict(issues=2) for s in "ABCD"}
    rows = [(f"id{n}", s, dict(year=2001)) for n, s in enumerate("AAAABBBBCCCCDDDD")]
    scores = {"A": 10, "B": 1, "C": 1, "D": 1}
    def choose(pool, n):
        return pool[:n]
    selected = mixed_recent(rows, 8, choose, scores, Counter("AB"), learning)
    # The strongest series can use its fourth row. Weaker series still compete.
    assert Counter(r[1] for r in selected)["A"] == 4
    assert len(set(r[1] for r in selected)) == 4
    equal = mixed_recent(rows, 8, choose, dict.fromkeys(scores, 1), Counter("AB"), learning)
    counts = Counter(r[1] for r in equal) + Counter("AB")
    assert max(counts.values()) - min(counts.values()) <= 1
    assert len(selected) == 8
    assert len(mixed_recent(rows[:4], 8, choose, scores, Counter("AB"), learning)) == 4
    assert mixed_recent(rows, 8, choose, {}, Counter(), learning) == rows[:8]
