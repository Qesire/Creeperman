"""Directory discovery is ranked by dated, deduplicated review yield."""
import copy
import math

import pytest

from creeperman.d140 import directory_yield as policy
from creeperman.d140.common import MIB


def receipts(**overrides):
    return dict(dict(objects=4, distinct_pairs=20, failures=0, requests=10,
                     bytes=MIB, seconds=5.), **overrides)


def test_no_history_and_equal_scores_preserve_operator_order():
    names = ["z", "a", "b"]
    assert policy.rank(names, {}) == names
    assert policy.rank([], {"paid": receipts()}) == []
    assert policy.rank(iter(names), {k: receipts() for k in reversed(names)}) == names
    empty = receipts(objects=0, requests=0, distinct_pairs=0, bytes=0, seconds=0)
    assert policy.scores(names, {"z": empty}) == policy.scores(names, {})


def test_one_provider_one_reward_and_cost_with_out_of_pool_parent():
    # Total cost 16 spread over eight attempts. The cold prior is .5/2.
    data = {"parent": receipts(), "dry": receipts(distinct_pairs=0)}
    before = copy.deepcopy(data)
    result = policy.scores(["dry", "cold", "parent"], data)
    assert result == pytest.approx({"parent": 20.5/10, "dry": .5/10, "cold": .5/2})
    assert policy.scores(["parent"], data)["parent"] == result["parent"]
    assert policy.rank(["dry", "cold"], data) == ["cold", "dry"]
    assert policy.rank(["dry", "cold", "parent"], data) == ["parent", "cold", "dry"]
    assert data == before


@pytest.mark.parametrize("worse", [
    dict(distinct_pairs=19), dict(requests=11), dict(bytes=2*MIB), dict(seconds=6),
    dict(failures=2),
])
def test_rank_uses_every_cost_and_failure_pressure(worse):
    data = {"second": receipts(**worse), "first": receipts()}
    assert policy.rank(list(data), data) == ["first", "second"]


def test_faster_replacement_overtakes_a_larger_archive_then_stalls():
    data = dict(large=receipts(distinct_pairs=100, seconds=100), small=receipts())
    names = ["large", "small", "new"]
    assert policy.rank(names, data) == ["small", "large", "new"]
    # New costs without any new distinct pairs reduce expected efficiency.
    data["small"] = receipts(requests=100, seconds=200, failures=70)
    assert policy.rank(names, data)[0] == "large"
    data["new"] = receipts(distinct_pairs=50)
    assert policy.rank(names, data)[0] == "new"


def test_cold_exploration_survives_empty_indexes_and_extreme_yield():
    data = dict(dry=receipts(objects=0, distinct_pairs=0),
                unavailable=receipts(objects=0, distinct_pairs=0, failures=1))
    assert policy.rank(["unavailable", "dry", "cold"], data) == ["cold", "dry", "unavailable"]
    data["dense"] = receipts(distinct_pairs=1)
    old = policy.scores(["cold"], data)
    data["dense"]["distinct_pairs"] = 10**9
    assert policy.scores(["cold"], data) == old
    assert policy.scores(["cold", "dense"], dict(reversed(data.items()))) == policy.scores(["cold", "dense"], data)


@pytest.mark.parametrize("row", [
    receipts(seconds=math.nan), receipts(seconds=math.inf), receipts(seconds=-1),
    receipts(bytes=-1), receipts(requests=True), receipts(distinct_pairs=1.5),
    receipts(distinct_pairs=-1), receipts(objects=0), receipts(failures=11),
    receipts(objects=9, failures=2), receipts(bytes=1, requests=0, objects=0, distinct_pairs=0),
    receipts(requests=0, seconds=1, bytes=0, objects=0, distinct_pairs=0),
    receipts(net_eed=1), {"distinct_pairs": 25}, None,
])
def test_missing_or_contradictory_receipts_cannot_influence_prior(row):
    with pytest.raises(ValueError):
        policy.rank(["first"], {"first": receipts(), "other": row})
