import importlib.util
import json
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("d125_allocation_model", ROOT / "scripts/d125/allocation_model.py")
model = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(model)
DATA = json.loads((ROOT / "scripts/d125/d124_inputs.json").read_bytes())


def test_recorded_arithmetic_does_not_invent_io_or_current_credits():
    result = model.report(DATA)
    assert result["sustained_cloud_vcpus_total"] == pytest.approx(2.2)
    assert result["cloud_nodes"]["gcp"]["observed_busy_vcpu_equivalent"] == pytest.approx(.47)
    assert result["cloud_nodes"]["gcp"]["signed_sustained_cpu_margin"] == pytest.approx(.53)
    assert result["cloud_nodes"]["aws1"]["credit_drift_per_hour_at_observed_busy"] == pytest.approx(-7.92)
    assert result["cloud_nodes"]["sy2"]["credit_drift_per_hour_at_observed_busy"] == pytest.approx(21)
    assert result["cloud_nodes"]["aws1"]["prospective_original_gib_upper_bound"] == pytest.approx(1.3475)
    assert result["cloud_nodes"]["sy2"]["prospective_original_gib_upper_bound"] == pytest.approx(8.0475)
    assert result["new_net_eed_estimate"] is None and result["missing"]
    assert "historical" in next(k for k in result["cloud_nodes"]["aws1"] if "scenarios" in k)
    assert result["local_mixed_curve"]["current_local_memory_or_online_duty_cycle"] is None
    disk = result["disk_specifications_are_not_measured_capacities"]
    assert disk["gcp"]["actual_disk_type"] is None
    assert disk["usable_device_capacity"] is None
    assert disk["t3_small_instance_ebs_limits"]["baseline_iops"] == 1000


def test_credit_budget_units_horizon_and_processor_ceiling():
    assert model.credit_cpu_budget(2, .2, 576, 24) == pytest.approx(.8)
    assert model.credit_cpu_budget(2, .2, 404, 24) == pytest.approx(.6805555555555556)
    assert model.credit_cpu_budget(2, .2, 576, 1) == 2
    assert model.credit_cpu_budget(2, .2, 576, 24, reserve=576) == pytest.approx(.4)
    with pytest.raises(ValueError):
        model.credit_cpu_budget(2, .2, 10, 1, reserve=11)


def test_batch_fit_matches_measured_interval_and_local_curve():
    fit = model.fit_batch(DATA["d120_review_batches"])
    assert fit["fixed_seconds_per_batch"] == pytest.approx(.31844239297616656)
    assert fit["seconds_per_key"] == pytest.approx(.0006033564219796126)
    assert max(abs(x-y) for x,y in zip(fit["observed_seconds"], fit["predicted_seconds_at_measured_sizes"])) < .0015
    curve = model.report(DATA)["local_mixed_curve"]
    assert curve["fraction_of_best_at_24"] == pytest.approx(.96136363636)
    assert curve["gain_24_to_32"] == pytest.approx(.0401891253)


def test_cpu_relaxation_has_analytic_comparative_advantage_solution():
    pytest.importorskip("scipy")
    result = model.solve(model.example_profile(DATA))
    expected = (.4 + .4 * 1.24 / 1.22) / (1 / 1.22 + 100 / 286)
    assert result["reference_mix_per_second"] == pytest.approx(expected)
    allocation = {(r["task"], r["node"]): r["units_per_second"] for r in result["allocations"]}
    assert allocation["html", "aws1"] == pytest.approx(.496)
    assert allocation["small_page", "aws1"] == pytest.approx(0)
    assert allocation["small_page", "sy2"] == pytest.approx(100 * expected)
    assert allocation["html", "sy2"] == pytest.approx(expected - .496)
    assert not result["model_complete"] and not result["production_prediction"]
    assert result["resources"]["aws1.cpu"]["shadow_price"] == pytest.approx(.8692156862745098)
    assert result["resources"]["sy2.cpu"]["shadow_price"] == pytest.approx(.8551960784313726)
    assert json.loads(json.dumps(result, allow_nan=False))["resources"]["aws1.cpu"]["binding"] is True


def complete_profile():
    # Synthetic two-node fluid model: shared writer service limits all workers.
    resources = {node + "." + kind: {"node": node, "kind": kind, "capacity": 10,
                                        "unit": "synthetic resource units"}
                 for node in ("a", "b") for kind in model.LOCAL_KINDS}
    resources.update(writer={"node": None, "kind": "writer", "capacity": .8, "unit": "lock-seconds/second"},
                     provider={"node": None, "kind": "provider", "capacity": 9, "unit": "requests/second"})
    routes = {node: {name: (1 if r["kind"] == "cpu" else .5 if name == "writer" else 1 if name == "provider" else 0)
                     for name,r in resources.items() if r.get("node") in (None,node)} for node in ("a", "b")}
    return {"schema": "d125-allocation-profile-v1", "scope": "declared_resource_model", "nodes": ["a", "b"],
            "resources": resources, "classes": {"job": {"mix": 1, "unit": "job", "routes": routes}},
            "evidence": {"kind": "synthetic_fixture"}}


def test_shared_writer_is_not_duplicated_per_worker_and_affinity_is_preserved():
    pytest.importorskip("scipy")
    profile = complete_profile()
    profile["classes"]["job"]["routes"].pop("b")
    result = model.solve(profile)
    assert result["model_complete"]
    assert result["reference_mix_per_second"] == pytest.approx(1.6)
    assert result["resources"]["writer"]["binding"]
    assert result["resources"]["writer"]["shadow_price"] == pytest.approx(2)
    assert all(r["node"] == "a" for r in result["allocations"])
    profile["resources"]["provider"]["capacity"] = 1
    assert model.solve(profile)["reference_mix_per_second"] == pytest.approx(1)


def test_missing_demands_and_dimensions_never_become_implicit_zero():
    profile = complete_profile()
    del profile["classes"]["job"]["routes"]["a"]["writer"]
    with pytest.raises(ValueError, match="missing or unrelated"):
        model.solve(profile)
    profile = model.example_profile(DATA)
    profile["scope"] = "declared_resource_model"
    with pytest.raises(ValueError, match="missing local"):
        model.solve(profile)


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), True])
def test_invalid_resource_numbers_are_rejected(value):
    profile = model.example_profile(DATA)
    profile["resources"]["aws1.cpu"]["capacity"] = value
    with pytest.raises(ValueError):
        model.solve(profile)


def test_missing_optional_solver_does_not_affect_base_report(monkeypatch):
    import builtins
    original = builtins.__import__

    def without_scipy(name, *args, **kwargs):
        if name.startswith("scipy"):
            raise ImportError("optional solver absent")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_scipy)
    assert model.report(DATA)["sustained_cloud_vcpus_total"] == pytest.approx(2.2)
    with pytest.raises(RuntimeError, match="optional scipy"):
        model.solve(model.example_profile(DATA))
