import pytest
from creeperman.recall_yield_follow import follow_yield, reference_rate

OK = ('regular', 'x', 'ok', 0, 1)
A = ('a','new',140,0,False)
B = ('b','next',50,0,True)


def test_trim_max_keep_costs():
    assert reference_rate([(10, 2000)] * 39 + [(10, 999999)]) == pytest.approx(70.2)


@pytest.mark.parametrize('rows', [
    [(10, 2000)] * 39, [(10, 2000)] * 9 + [(10, 0)] * 31,
    [(10, 2000)] * 40 + [(0, 20)], [(10, 2000)] * 40 + [(1, -1)],
])
def test_weak_or_invalid(rows):
    assert reference_rate(rows) == 0


def test_continuation_then_other_family():
    assert follow_yield([OK]*2, [A,B], set()) == ('yield75-b','next')
    assert follow_yield([('yield75-b','old','ok',0,2),OK,OK], [A,B], set()) == ('yield75-a','new')
    assert follow_yield([OK]*2, [A,B], {'next'}) == ('yield75-a','new')
    assert follow_yield([OK]*2, [A,B], {'next','new'}) is None


def test_retry_intervals_and_dry_recovery():
    assert follow_yield([OK,('yield75-b','old','HTTP 507',0,None),OK], [A], set()) is None
    assert follow_yield([('dry','x','ok',0,0)]*3, [A], set()) is None
    assert follow_yield([OK]*2, [('weak','url',39.99,0,True)], set()) is None

