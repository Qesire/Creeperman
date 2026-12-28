"""Separate impressions, old inventory, first deliveries and retried tasks."""
import importlib.util
from pathlib import Path

import pytest


@pytest.fixture()
def audit(monkeypatch):
    place = Path(__file__).resolve().parents[1]/"audit/engineering"
    monkeypatch.syspath_prepend(str(place))
    spec = importlib.util.spec_from_file_location("adaptive", place/"check_d140_adaptive_hour_20261228.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_search_conversion_requires_exact_approved_result_and_new_admission(audit):
    data = dict(searches=[dict(query="Q", start=1, at=2, count=2, elapsed_s=1, strategy="directory",
                              reason="search_latency")],
                approvals=[dict(search=0, card=1, at=4, provider="d", url_sha256="u")])
    tasks = {"d0": dict(url_sha256="u"), "d1": dict(url_sha256="another")}
    doc = dict(site="d", task_id="d0", enqueued=5, reported=11)
    rows = [dict(doc, task_id="d1"), dict(doc, site="other"), dict(doc, enqueued=3)]
    assert audit.searches(data, 0, 15, tasks, rows)["queries_with_exact_receipt"] == 0
    earned = audit.searches(data, 0, 15, tasks, rows+[doc])
    assert earned["queries_with_exact_receipt"] == 1
    assert earned["first_receipt_s"]["mean"] == 10
    assert earned["receipts_by_search"][0]["approval_s"] == 3
    data["approvals"][0]["card"] = 2
    with pytest.raises(ValueError):
        audit.searches(data, 0, 15, tasks, [doc])


def test_arms_count_independent_origins_and_successful_backlog(audit):
    rows = [dict(site=site, enqueued=t, input_sha256="same") for site,t in (("a",4), ("b",12), ("c",16))]
    sent = [dict(site="a", first=False), dict(site="b", first=True), dict(site="b", first=False)]
    stats = audit.group_stats({"a","b","e"}, [dict(provider="b")], sent,
                              rows, {"a":1,"b":3,"e":0}, {"a":4,"b":12,"c":16}, 10, 20)
    assert stats["registered"] == 3 and stats["productive"] == 2
    assert stats["consumed"] == stats["from_new"] == stats["from_carry"] == 1
    assert stats["issued"] == 3 and stats["balance"] == 0
    assert stats["unique_sha256"] == 1 and stats["receipts"] == 2
    assert stats["first_ever_enqueuing_and_productive"] == ["b"]


def test_prefix_observation_preserves_hourly_quota_and_full_hour_default(audit, monkeypatch):
    from collections import defaultdict
    import check_fleet_flow_20261228 as flow
    events = defaultdict(list, start_run=[dict(window_start=3600, window_end=7200)],
                         worker_open=[dict(node=n, t=3599) for n in "ab"])
    run = dict(partial=False, fixture=False, nodes=["a", "b"], services=[], grants=[])
    data = dict(tags={}, excluded_sha256=[], prior_hosts=[], start_services=[], sources={},
                items_by_route={}, searches=[], approvals=[])
    def validated(_):
        return 3597, 5400.1, {}, [], events, {}
    monkeypatch.setattr(audit, "validate", validated)
    monkeypatch.setattr(flow, "validate", validated)
    for f in (lambda **kw: audit.evaluate(run, data, **kw), lambda **kw: flow.flow(run, **kw)):
        for kwargs in ({}, dict(seconds=1801), dict(seconds=0), dict(seconds=True), dict(seconds=3601)):
            with pytest.raises(ValueError):
                f(**kwargs)
        assert f(seconds=1800)["scope"] == "quota_prefix"
        events["start_run"][0]["window_end"] = 5400
        with pytest.raises(ValueError):
            f(seconds=1800)
        events["start_run"][0]["window_end"] = 7200
    snapshot = flow.flow(run, seconds=1800)
    assert len(snapshot["slices"]) == 6
    assert snapshot["overall"]["idle_worker_s"] == 3600
    with pytest.raises(ValueError):
        flow.flow(run, seconds=1800, run_window=True)
