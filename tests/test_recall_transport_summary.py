from copy import deepcopy
import pytest

from creeperman.recall_transport_summary import summarize, compare_prefetch


def aws():
    return dict(side="send", scheduler="aws-fallback-39", at=10, finished=12,
                http=[["m", 200, 900, 996, 1000, 50, "read"]],
                items=[dict(ok=1)], stream41={"reads": 1, "overlap_us": 20, "scan_us": 80},
                setup={"calls": 1, "headers": 1, "tcp": 1, "tcp_us": 100000,
                       "headers_us": 800000, "until_headers_us": 900000})


def test_overlay_does_not_count_twice():
    report = summarize("aws", [aws(), aws(), {"at": 1}])
    assert report["rounds"] == 1 and report["http_s"] == 1
    assert report["header_pct"] == 80 and report["phase_s"]["tcp"] == 0.1


def test_reject_overlap_or_conflict():
    for at in (10, 11):
        event = deepcopy(aws())
        event.update(at=at, finished=30)
        with pytest.raises(ValueError):
            summarize("aws", [aws(), event])
    row = aws()
    row["setup"]["headers_us"] = 2_000_000
    with pytest.raises(ValueError):
        summarize("aws", [row])


def test_azure_partial_coverage_has_no_percentage():
    t = dict(ranking=dict(version="az-ranked-v1"), requests=2, network_s=3,
             metadata=dict(statuses={"200": 1}), ocr=dict(statuses={"500": 1}),
             setup=aws()["setup"])
    event = dict(at=20, end=26, attempted=1, success=0, transport=t)
    report = summarize("azure", [event])
    assert report["header_pct"] is None and report["status"]["500"] == 1
    assert summarize("azure", [dict(transport={})])["rounds"] == 0


def test_discarded_metadata_charged_once():
    r = aws()
    r['ahead43'] = dict(discard_http=[['m', 500, 205, None, 205, 0, 'error']])
    r['setup']['calls'] = 2
    s = summarize("aws", [r, deepcopy(r)])
    assert s["requests"] == 2 and s["http_s"] == 1.205 and s['status']['500'] == 1
    r['ahead43']['discard_http'][0][0] = 'b'
    with pytest.raises(ValueError):
        summarize("aws", [r])


def test_prefetch_wall_clock_keeps_empty_rounds_and_gaps():
    after = dict(aws(), at=17, finished=19, items=[],
                 ahead43=dict(used=0, started=0, discarded=0, events=[]))
    last = dict(aws(), at=23, finished=27,
                ahead43=dict(used=1, started=1, discarded=0, events=[{}]))
    report = compare_prefetch("aws", [after, last, aws(), after, dict(at=20, event="ahead43_abort")])
    assert report["current"]["empty_rounds"] == 1
    assert report["current"]["successful_per_h"] == 360
    assert report["current"]["median_gap_s"] == 4
    assert report["after_equal"]["ok"] == 0 and report["interrupted_reports"] == 1
    with pytest.raises(ValueError):
        compare_prefetch("aws", [after, dict(after, finished=21)])


def test_prefetch_validation_on_azure():
    ahead = dict(sent=1, used=1, wasted=0, events=[{}])
    row = dict(at=1, end=20, attempted=2, success=1, transport=dict(ahead=ahead, setup={}))
    result = compare_prefetch("azure", [row])
    assert result["before_equal"] is None and result["current"]["ok"] == 1
    ahead["sent"] = 2
    with pytest.raises(ValueError):
        compare_prefetch("azure", [row])
