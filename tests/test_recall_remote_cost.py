import pytest

from creeperman.recall_remote_cost import azure_trace, compare_remote


def aws(at,seq=0):
    r=dict(at=at,finished=at+15,side="send",scheduler="aws-fallback-39",
           items=[],stream41={},http=[],setup={},ahead43={})
    if seq:
        r.update(resident45=dict(version="aws-resident-45",pid=43,round=seq))
    return r


def azure():
    trace = dict(version="az-trace-v1",hits=0,cache=dict(raw_bytes=0,entries=0),rows=[
        ["a",0,0,5500,200,5500,9500,200,10300,120,None,1],
        ["b",2200,12500,15000,200,15000,18800,500,18810,155,None,0]])
    return dict(at=100,end=122,attempted=2,success=1,transport=dict(
        ranking=dict(version="az-ranked-v1",items=[["P","a"],["I","b"]]),
        trace45=trace, ahead={"sent":0}, setup={},requests=6, network_s=15.8,
        metadata=dict(statuses={"200":2}),ocr=dict(statuses={"302":2,"200":1,"500":1})))


def test_reuse_and_old_gap():
    out=compare_remote("aws",[aws(1),aws(24),aws(54,1),aws(54,1),aws(70,2)])
    assert out["before"]["gaps_s"]==8 and out["after"]["gaps_s"]==1
    assert out["after"]["reused"]==1 and out["current"]["empty"]==2
    assert out["current"]["elapsed_s"]==31


def test_abort_is_not_a_completed_round():
    abort = dict(at=20, event="ahead43_abort", ahead43={})
    out=compare_remote("aws",[aws(1,1),abort,abort,aws(34,1)])
    assert out["interruptions"]==1
    assert out["current"]["network"]["rounds"]==2


@pytest.mark.parametrize("records",[[aws(4,1),aws(19,3)], [aws(4,1),aws(22)],
                                     [aws(4,1),aws(14,2)], [aws(4),aws(4,1)]])
def test_reject_invalid_release(records):
    with pytest.raises(ValueError):
        compare_remote("aws",records)


def test_observed_vs_replay():
    out=compare_remote("azure",[azure()])
    t=out["current"]["trace"]
    assert t["body_500"]==1 and t["body_500_ms"]==3800
    assert t["global_ms"]==21800 and t["phase_ms"]==19600
    assert out["current"]["elapsed_s"]==22 and out["before"] is None


def test_slow_clock_can_lose_time():
    e=azure()
    e["transport"]["trace45"]["rows"][0]=["a",0,0,300,200,300,1200,200,1300,80,None,1]
    assert azure_trace([e])["model_delta_ms"]<0


def test_no_extrapolation_on_retry_header_or_cache():
    e=azure()
    t=e["transport"]["trace45"]
    t["rows"][1][10]=900
    assert azure_trace([e])["excluded_rounds"]==1
    t["rows"][1][10]=None
    t["rows"][0][3:5]=[0,-2]
    t["hits"]=1
    assert azure_trace([e])["excluded_rounds"]==1
    t["hits"]=0
    with pytest.raises(ValueError):
        azure_trace([e])


def test_trace_has_to_match_ranked_item():
    e=azure()
    e["transport"]["ranking"]["items"].reverse()
    with pytest.raises(ValueError):
        compare_remote("azure",[e])
