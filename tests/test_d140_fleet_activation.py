"""Offline activation cohorts for a sealed D140 fleet window."""
import importlib.util
from pathlib import Path

import pytest

SPEC = importlib.util.spec_from_file_location(
    "fleet_cycle", Path(__file__).resolve().parents[1] / "audit/engineering/check_fleet_cycle_20261228.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


def attempt(key, issued, reported, outcome="complete", **extra):
    return dict(task_id=key, issued=issued, reported=reported, outcome=outcome, site="library", **extra)


def analyze(enqueued, attempts, *, runway=10, stop=140, legacy=False):
    events = dict(start_run=[dict(t=80)], forecast=[dict(t=95), dict(t=100)], inventory=[], new_roots=[],
                  activated=[dict(t=100, activated=["library"], runway_s=runway)])
    tasks = {key: dict(provider="library", enqueued=t) for key, t in enqueued.items()}
    run = dict(grants=[dict(provider="library", issued=t) for t in (88, 104)])
    return audit.replenishment(events, run, tasks, attempts, 80, stop, legacy=legacy)


def test_exclude_historical_and_inherited_work_even_when_reports_follow_activation():
    queue = {"inherited": 70, "before": 92}
    rows = [attempt("inherited", 86, 88, "retry"), attempt("inherited", 94, 102),
            attempt("before", 101, 103)]
    historical = analyze(queue, rows, legacy=True)["activated"]["library"]
    assert historical["grant_inside_runway"] and historical["offsets"]["grant_s"] == -14
    report = analyze(queue, rows)
    site = report["activated"]["library"]
    assert site["offsets"] == {"index_grant_s": 4}
    assert site["grant_inside_runway"] is site["completion_inside_runway"] is False
    assert report["excluded_historical"] == dict(enqueued=1, granted=2, completed=2)
    assert report["new_tasks"] == dict(enqueued=0, granted=0, completed=0)


@pytest.mark.parametrize("at", [99.9, 100])
def test_same_tick_order_cannot_prove_timely_dispatch_or_completion(at):
    report = analyze({"same": at}, [attempt("same", 100.1, 102)])
    site = report["activated"]["library"]
    assert site["grant_inside_runway"] is site["completion_inside_runway"] is None
    assert site["grant_timing"] == site["completion_timing"] == "same_tick_unproven"
    assert report["same_tick_unproven"] == dict(enqueued=1, granted=1, completed=1)
    assert report["new_tasks"] == dict(enqueued=0, granted=0, completed=0)


def test_new_task_first_grant_and_success_are_distinct_and_retry_counted_once():
    report = analyze({"same": 99, "new": 101, "waiting": 102}, [
        attempt("same", 99.5, 100.5, "retry"), attempt("new", 103, 105, "retry"),
        attempt("new", 108, 114)])
    site = report["activated"]["library"]
    assert site["offsets"] == dict(index_grant_s=4, enqueue_s=1, grant_s=3, completed_s=14)
    assert site["grant_inside_runway"] is True and site["completion_inside_runway"] is False
    assert report["grant_timing"] == {"within_runway": 1}
    assert report["completion_timing"] == {"missed": 1}
    assert report["new_tasks"] == dict(enqueued=2, granted=1, completed=1)


@pytest.mark.parametrize("runway, stop, expected, timely", [
    (10, 110, "right_censored", None),
    (10, 109, "right_censored", None),
    (10, 111, "within_runway", True),
    (9, 111, "missed", False),
    (None, 111, "no_runway", None),
])
def test_observation_cut_excludes_drain_and_deadline_itself_is_inclusive(runway, stop, expected, timely):
    report = analyze({"new": 101}, [attempt("new", 102, 110)], runway=runway, stop=stop)
    site = report["activated"]["library"]
    assert site["completion_timing"] == expected
    assert site["completion_inside_runway"] is timely
    assert site["new_tasks"]["completed"] == int(stop > 110)
    assert site["grant_inside_runway"] is (True if runway is not None else None)


def test_unobserved_grant_is_censored_and_late_receipts_never_prove_delivery():
    report = analyze({"new": 101}, [attempt("new", 107, 109)], stop=107)
    assert report["grant_timing"] == report["completion_timing"] == {"right_censored": 1}
    assert report["new_tasks"] == dict(enqueued=1, granted=0, completed=0)
    report = analyze({"new": 101}, [attempt("new", 102, 106, late=1)])
    assert report["completion_timing"] == {"missed": 1}
    assert report["new_tasks"]["completed"] == 0


@pytest.mark.parametrize("stop", [7100, 7300])
def test_hourly_cohort_excludes_warmup_reactivation_and_tail_without_changing_legacy_output(stop):
    trace = [dict(k="start_run", t=3000, window_start=3600, window_end=7200),
             dict(k="worker_open", t=3010, node="a", pid=1)]
    for t, sites, demand in [(3500, ["old"], 1), (3600, ["old", "library"], 2),
                             (3700, ["library"], 3), (7200, ["later"], 4)]:
        if t >= stop:
            continue
        trace.extend([dict(k="activated", t=t, activated=sites, runway_s=10),
                      dict(k="forecast", t=t, demand=demand),
                      dict(k="inventory", t=t, service="library", target=demand),
                      dict(k="new_roots", t=t, by_service={"library": 1})])
    trace.extend([dict(k="finish_run", t=stop), dict(k="worker_stop", t=stop+1, node="a", pid=1),
                  dict(k="clean_exit", t=stop+2)])
    run = dict(schema=audit.SCHEMA, trace=trace, stream_sha256="0"*64, nodes=["a"], partial=False,
               services=[dict(provider=p, policy={"hosts": [p+".example"]}) for p in ("old", "library", "later")],
               counts={}, claims=[], grants=[], attempts=[], queue=[], parts=[])
    result = audit.evaluate(run)
    legacy = result["replenishment"]
    assert "new_tasks" not in legacy and legacy["activated"]["old"]["at_s"] == 500
    target = result["target_clock_hour"]
    if stop < 7200:
        assert target["natural_hours_index"] is None and "replenishment" not in target
        return
    cohort = target["replenishment"]
    assert list(cohort["activated"]) == ["library"] and cohort["activated"]["library"]["at_s"] == 0
    assert cohort["forecast_samples"] == 2 and cohort["forecast_demand"]["mean"] == 2.5
    assert cohort["added_roots_by_service"] == {"library": 2}
    assert cohort["observed_target_min_max"] == {"library": [2, 3]}
