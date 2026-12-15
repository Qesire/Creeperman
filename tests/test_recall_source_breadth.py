from creeperman.recall_source_breadth import broad_searches, dominant_series, interleave_series


def test_recent_assignments_drive_discovery():
    assert dominant_series(['dticarchive'] * 3989 + ['ericarchive'] * 11) == 'dticarchive'
    assert dominant_series(['a'] * 249) is None
    assert dominant_series(['a'] * 300 + ['b'] * 100) == 'a'
    assert dominant_series(['a'] * 299 + ['b'] * 101) is None
    assert dominant_series([]) is None


def test_exploratory_years_and_scope():
    queries = list(broad_searches())
    assert len(queries) == len(dict(queries)) == len(set(dict(queries).values())) == 36
    assert {int(x[-4:]) for x, _ in queries} == set(range(1996, 2002))
    for topic, expr in queries:
        assert expr.startswith('year:' + topic[-4:] + ' AND ')
        assert 'AND NOT collection:(dticarchive OR ericarchive' in expr
        assert expr.count('(') == expr.count(')') and len(expr) < 1000


def test_source_order_preserves_all_provenance():
    rows = [(1,'a'),(2,'a'),(3,'a'),(4,'b'),(5,'b'),(6,'c')]
    assert [r[0] for r in interleave_series(rows)] == [1,4,6,2,5,3]
    assert sorted(interleave_series(iter(rows))) == rows
    assert interleave_series([]) == []
