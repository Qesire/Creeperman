from collections import Counter
from creeperman.recall_velocity import select, credit


def row(name, series, year=1999):
    return name, series, {'year':year}


def test_new_late_slot_and_no_duplicate_id():
    items = [row(f"issue-{n}",'fast') for n in range(9)] + [row('other','new'),row('OTHER','new')]
    prior={'fast':dict(issues=10, eed='900', seconds=50)}
    chosen = select(items, prior, {}, 10)
    assert chosen[4][1] == 'new' and len(chosen) == 10
    assert len({v[0].lower() for v in chosen}) == 10
    assert select(items, prior, {}, 0) == []


def test_only_first_new_web_keys_affect_priority():
    score = Counter()
    r = dict(role='literal_web_address', series='b')
    credit(score, dict(r, support_only=True), 6321)
    credit(score, dict(r, role='literal_name'), 6321)
    assert not score
    credit(score, r, 6321)
    credit(score, dict(r, literal_url='http://www.example.com/'), 6321)
    assert score=={'b':18963}
    items = [row('a','a'),row('b','b')]
    assert select(items, {}, score, 1) == [items[1]]


def test_measured_bad_series_and_misses_lose_priority():
    items=[row('internet-magazine','slow'),row('letter','fast')]
    history={'slow':dict(issues=1,eed='2',seconds=171),'fast':dict(issues=5,eed=180,seconds=60)}
    assert select(items, history, {}, 1)==[items[1]]
    assert select(items, {'slow':dict(issues=0,misses=4,seconds=200)}, {}, 1)==[items[1]]
    assert select(items, {}, {}, 1)==[items[0]]


def test_mixed_series_keeps_all_rows_with_reproducible_order():
    rows=[row('internet-guide','shared',1997),row('letter','shared',2001),row('memo','shared',1999)]
    for items in [rows, rows[::-1]]:
        assert select(items,{}, {}, 9)==rows
        assert select(items,{}, {}, 0)==[]


def test_exploration_does_not_displace_proven_or_directory_sources():
    from creeperman.recall_velocity import mixed_batch, title_rank
    items = [row(f"new-{i}",f"new-{i}") for i in range(70)] + [row(f"known-{i}","prod") for i in range(9)]
    for i in range(9):
        items.append((str(i),"eric",dict(year=2000,resource_title=title_rank("Guide to Internet resources"))))
    assert title_rank("Course catalogue")==0 and title_rank("Selected Web Sites")==2
    history = {"prod":dict(issues=12,eed=60,seconds=120)}
    batch=mixed_batch(items,history,{},10)
    assert len({r[0] for r in batch})==10
    assert sum(r[1]=='prod' for r in batch)==5
    assert sum(r[1]=='eric' for r in batch)==3
    assert len(mixed_batch(items[:5],history,{},10))==5
    assert not mixed_batch(items,history,{},0)
