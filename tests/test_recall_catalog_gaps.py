import pytest
from creeperman.recall_catalog_gaps import order_targets, follow_order
from creeperman.recall_discovery import valid_hints, source_choices, discovery_hints


def test_aws_previously_reserved_year_is_not_a_global_hole():
    past = {'il-piccolo': [458,451,457,386,437,350]}
    jobs = [('il-piccolo', 2000), ('another', 1999), ('new', 1998)]
    assert order_targets(jobs, past, {('another', 1999): 8}) == jobs[::-1]


def test_overlapping_counters_never_exclude_a_candidate():
    choices = [('a', 2000), ('b', 2000)]
    assert order_targets(choices, {'a':[0,0,0,0,16,0]},
                         {('a',2000): 16, ('b',2000): 18}) == choices


def test_no_bias_for_low_yield_or_stalled_page():
    links = [('bad', 'failing'), ('thin', 'next'), ('rich', 'other')]
    log = {'bad':(200,200,0), 'failing':(0,0,4), 'thin':(12,2500,0), 'rich':(1280,2500,0)}
    assert follow_order(links,log) == links[::-1]


def test_offline_cloud_replaces_stale_hints():
    live={'new':dict(success=7,urls=3,url_units=24000,seconds=45)}
    assert len(list(source_choices([],live,{},[])))==6
    assert not list(source_choices([],live,{'new':40},[]))
    assert not valid_hints([['injected OR query',list(range(1996,2002)),0]])


def test_signed_increments_and_stock():
    start=dict(started=1, through=10,cursor=10,successes=10,series={})
    row=dict(attempts=5,success=5,capped_units=30000,capped_url_units=10000,
             capped_urls=2,url_editions=2,promote=True,score=2,seconds=30)
    end=dict(started=1,through=20,cursor=20,successes=20,scores={'a':2,'b':2},series={'a':row,'b':row})
    hints=discovery_hints(start,end,{'a':90},{'b':{2001:30}})
    assert hints[0]==['b',[2000,1999,1998,1997,1996,2001],0]
    with pytest.raises(ValueError):
        discovery_hints(start,dict(end,started=2),{}, {})
