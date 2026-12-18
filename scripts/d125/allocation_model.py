"""Offline resource arithmetic and fixed-mix allocation; never configures a node.

The default report uses stdlib only. The optional LP uses scipy when requested.
An optimum is for the supplied fluid resource model, not a deployment forecast.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path


KINDS = {"cpu", "memory", "storage", "disk_read", "disk_write", "network", "writer", "provider"}
LOCAL_KINDS = KINDS - {"writer", "provider"}


def number(value, name, *, positive=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(name + " must be finite numeric data")
    if value < 0 or positive and value == 0:
        raise ValueError(name + " must be " + ("positive" if positive else "nonnegative"))
    return float(value)


def credit_cpu_budget(vcpus, baseline_fraction, credits, hours, reserve=0):
    """Constant-average CPU budget, with credits in vCPU-minutes and H in hours."""
    n = number(vcpus, "vcpus", positive=True)
    b = number(baseline_fraction, "baseline_fraction")
    c, h = number(credits, "credits"), number(hours, "hours", positive=True)
    floor = number(reserve, "reserve")
    if b > 1 or floor > c:
        raise ValueError("invalid baseline or credit reserve")
    return min(n, n * b + (c - floor) / (60 * h))


def fit_batch(points):
    """Fit T(n)=a+b*n to the measured full-flow n/q(n), without extrapolation."""
    if len(points) < 2:
        raise ValueError("at least two batch measurements required")
    xs = [number(p["keys"], "keys", positive=True) for p in points]
    ys = [x / number(p["keys_per_second"], "keys_per_second", positive=True)
          for x, p in zip(xs, points)]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    variance = sum((x - mx) ** 2 for x in xs)
    if not variance:
        raise ValueError("distinct batch sizes required")
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / variance
    intercept = my - slope * mx
    return {"fixed_seconds_per_batch": intercept, "seconds_per_key": slope,
            "measured_keys_min": min(xs), "measured_keys_max": max(xs),
            "observed_seconds": ys,
            "predicted_seconds_at_measured_sizes": [intercept + slope * x for x in xs],
            "interpretation": "three-point empirical full-flow fit; not writer-lock service time or extrapolated throughput"}


def report(data):
    reserve = number(data["prospective_disk_reserve_gib"], "disk reserve")
    nodes = {}
    for name, row in data["cloud_nodes"].items():
        n = number(row["vcpus"], name + " vcpus", positive=True)
        base = number(row["sustained_vcpus"], name + " sustained_vcpus")
        busy = number(row["d124_cpu_busy_percent"], name + " CPU percent")
        if busy > 100 or base > n:
            raise ValueError("invalid CPU capacity or utilization")
        observed = n * busy / 100
        result = {"sustained_vcpus": base, "observed_busy_vcpu_equivalent": observed,
                  "signed_sustained_cpu_margin": base - observed,
                  "cpu_margin_is_not_a_task_allocation": True,
                  "prospective_original_gib_upper_bound": max(0, row["d124_free_disk_gib"] - reserve),
                  "disk_condition": "only if existing cloud-worker reserve applies; subtract live reservations and workspace too",
                  "iowait_percent_is_not_disk_utilization": row["d124_iowait_percent"]}
        if row.get("credits_earned_per_hour") is not None:
            earned = number(row["credits_earned_per_hour"], "credits earned")
            result["credit_drift_per_hour_at_observed_busy"] = earned - 60 * observed
            if row.get("d123_credit_balance") is not None:
                old = number(row["d123_credit_balance"], "historical credits")
                result["historical_credit_scenarios"] = {
                    "balance": old, "basis": "D123 user report; not a current balance",
                    "constant_average_vcpus_for_hours": {
                        str(h): credit_cpu_budget(n, base / n, old, h) for h in (1, 6, 24)},
                    "full_cpu_hours_until_empty": old / (60 * n - earned),
                    "observed_busy_hours_until_empty": old / (60 * observed - earned)
                    if 60 * observed > earned else None}
        nodes[name] = result
    kernel = {}
    for task, measurement in data["d120_single_process"].items():
        kernel[task] = {"unit": measurement["unit"], "conditional_units_per_second": {
            node: measurement["rates"][node] * nodes[node]["sustained_vcpus"]
            for node in nodes if measurement["rates"].get(node) is not None}}
    curve = data["d120_local_mixed_curve"]
    by_n = {row["processes"]: row["tasks_per_second"] for row in curve}
    peak = max(by_n.values())
    return {"schema": "d125-capacity-report-v1", "basis": data["provenance"],
            "status": "partial_report_full_allocation_not_identified", "cloud_nodes": nodes,
            "sustained_cloud_vcpus_total": sum(x["sustained_vcpus"] for x in nodes.values()),
            "conditional_cpu_kernel_model": {
                "assumption": "each D120 sample was CPU-bound at one full vCPU; process CPU time was not supplied",
                "scope": "capacity only under that assumption, not a proven physical or production upper bound",
                "results": kernel},
            "local_mixed_curve": {
                "measurements": curve, "fraction_of_best_at_24": by_n[24] / peak,
                "gain_24_to_32": by_n[32] / by_n[24] - 1,
                "process_reduction_32_to_24": 1 - 24 / 32,
                "current_local_memory_or_online_duty_cycle": None},
            "batch_model": fit_batch(data["d120_review_batches"]),
            "disk_specifications_are_not_measured_capacities": data["disk_metadata"],
            "missing": data["missing_profile_inputs"],
            "deployment_performed": False, "new_net_eed_estimate": None}


def example_profile(data):
    """A reproducible comparative-advantage example, not current production mix."""
    resources = {node + ".cpu": {"node": node, "kind": "cpu", "capacity": .4,
                                  "unit": "vCPU-seconds/second"}
                 for node in ("aws1", "sy2")}
    classes = {}
    for task, mix in (("small_page", 100), ("html", 1)):
        benchmark = data["d120_single_process"][task]
        classes[task] = {"mix": mix, "unit": benchmark["unit"].split("/")[0], "routes": {
            node: {node + ".cpu": 1 / benchmark["rates"][node]} for node in ("aws1", "sy2")}}
    return {"schema": "d125-allocation-profile-v1", "scope": "cpu_only_relaxation",
            "nodes": ["aws1", "sy2"], "resources": resources, "classes": classes,
            "evidence": {"kind": "assumption", "notes": [
                "Hypothetical mix: 100 small pages plus 1 MiB HTML per reference unit",
                "D120 wall throughput treated as one-full-vCPU CPU demand",
                "Both .4-vCPU budgets dedicated to these tasks; no background work",
                "Provider, disk, RAM, custody, transfer and shared writer constraints omitted"]}}


def solve(profile):
    """Maximize a common fixed-mix rate subject to explicit resource demands.

    A route is the allowed node for a class. Every local resource on that node
    and every shared resource requires a coefficient, including an explicit zero.
    Memory/storage coefficients are byte-seconds per unit in this fluid model;
    peak residency and discrete scheduling still require execution measurements.
    """
    if profile.get("schema") != "d125-allocation-profile-v1":
        raise ValueError("unsupported allocation profile schema")
    scope = profile.get("scope")
    if scope not in {"cpu_only_relaxation", "declared_resource_model"}:
        raise ValueError("scope must identify relaxation or declared resource model")
    nodes = profile["nodes"]
    if not nodes or any(not isinstance(n, str) or not n for n in nodes) or len(set(nodes)) != len(nodes):
        raise ValueError("distinct non-empty node names required")
    resources, classes = profile["resources"], profile["classes"]
    if not resources or not classes or not profile.get("evidence"):
        raise ValueError("resources, classes and evidence required")
    budgets = {}
    for name, row in resources.items():
        if row.get("kind") not in KINDS or row.get("node") not in [None, *nodes] or not row.get("unit"):
            raise ValueError("invalid resource kind, owner or unit: " + name)
        budgets[name] = number(row["capacity"], "capacity " + name)
    if scope == "cpu_only_relaxation" and any(r["kind"] != "cpu" for r in resources.values()):
        raise ValueError("CPU relaxation contains a non-CPU resource")
    if scope == "declared_resource_model":
        for node in nodes:
            kinds = {row["kind"] for row in resources.values() if row.get("node") == node}
            if not LOCAL_KINDS <= kinds:
                raise ValueError("missing local resource dimensions for " + node)
        shared = {row["kind"] for row in resources.values() if row.get("node") is None}
        if not {"writer", "provider"} <= shared:
            raise ValueError("shared writer and provider dimensions are required")
    columns, mix = [], {}
    for task, row in classes.items():
        mix[task] = number(row["mix"], task + " mix", positive=True)
        if not row.get("unit") or not row.get("routes"):
            raise ValueError("task unit and allowed routes required: " + task)
        for node, demands in row["routes"].items():
            if node not in nodes:
                raise ValueError("route to unknown node: " + node)
            required = {r for r, value in resources.items() if value.get("node") in (None, node)}
            if set(demands) != required:
                raise ValueError("missing or unrelated resource demands for " + task + "/" + node)
            columns.append((task, node, {r: number(v, "demand " + r) for r, v in demands.items()}))
    try:
        from scipy.optimize import linprog
    except ImportError as exc:
        raise RuntimeError("LP solve requires optional scipy; report and example use only stdlib") from exc
    names, tasks = list(resources), list(classes)
    a = [[d.get(r, 0) for _, _, d in columns] + [0] for r in names]
    eq = [[1 if task == j else 0 for task, _, _ in columns] + [-mix[j]] for j in tasks]
    result = linprog([0] * len(columns) + [-1], A_ub=a, b_ub=[budgets[r] for r in names],
                     A_eq=eq, b_eq=[0] * len(tasks), bounds=(0, None), method="highs")
    output = {"schema": "d125-allocation-solution-v1", "scope": scope, "evidence": profile["evidence"],
              "model_complete": scope == "declared_resource_model",
              "completeness_meaning": "all declared fluid dimensions populated; not a proof of physical coverage or peak feasibility",
              "bound_meaning": "relaxation bound is relative to supplied demands; assumed CPU conversion is not a physical bound",
              "production_prediction": False, "deployment_performed": False,
              "solver_status": result.message}
    if not result.success:
        output["status"] = {2: "infeasible", 3: "unbounded"}.get(result.status, "solver_failed")
        return output
    output.update(status="optimal_for_supplied_model", reference_mix_per_second=float(result.x[-1]),
                  allocations=[{"task": t, "node": n, "units_per_second": float(result.x[k])}
                               for k, (t, n, _) in enumerate(columns)], resources={})
    for k, name in enumerate(names):
        used = sum(a[k][i] * result.x[i] for i in range(len(columns)))
        cap = budgets[name]
        output["resources"][name] = {"capacity": cap, "used": float(used), "unit": resources[name]["unit"],
                                     "slack": max(0.0, float(cap - used)),
                                     "binding": bool(cap - used <= 1e-8 * max(1, cap)),
                                     "shadow_price": float(-result.ineqlin.marginals[k])}
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    default = Path(__file__).with_name("d124_inputs.json")
    for command in ("report", "example"):
        sub.add_parser(command).add_argument("--inputs", type=Path, default=default)
    sub.add_parser("solve").add_argument("--profile", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "solve":
        value = solve(json.loads(args.profile.read_bytes()))
    else:
        data = json.loads(args.inputs.read_bytes())
        value = report(data) if args.command == "report" else example_profile(data)
    print(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
