"""Offline dashboard, resource intents and independent, audited marginal effects."""

from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, cdx
from test_d140_elastic import offer, record, site
from test_d140_learning import setup, update

from creeperman.d140 import elasticity, portal, registry
from creeperman.d140.common import MIB, database, decode, fingerprint, save
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


def config(f):
    cfg = {
        "role": "frontier",
        "state": "control",
        "data_kind": KIND,
        "frontier": dict(
            workers={k: sorted(v) for k, v in f.central.workers.items()},
            consumer_id="pc",
            elastic=f.central.elastic,
        ),
        "server": {"token": "sensitive"},
    }
    path = f.root / "private.json"
    save(path, cfg)
    return path


def unit(spot=0):
    return {"compute": 1000000 + spot, "disk": 5000, "network": 7000, "recovery": 0}


def meter():
    v = record()
    target = {k: v[k] for k in ("node_id", "instance_id", "zone", "data_kind")}
    target["disk_id"] = v["storage_identity"]
    return {
        "target": target,
        "currency": "USD",
        "through": 9999,
        "actual_micros": unit(),
        "evidence_sha256": "a" * 64,
        "valid_until": 12000,
    }


def test_registry_readonly_cache_and_identity(tmp_path, monkeypatch):
    f = site(tmp_path)
    registry.change(f.central, "spot1", 0, record=record())
    f.central.claim_batch("spot1", offer(f, ram=400 * MIB))
    src, out = config(f), tmp_path / "snapshot.json"
    view = portal.snapshot(src, out, meters=[meter()], now=f.now)
    assert view["sample"]["totals"]["units"] is None
    assert view["providers"][0]["request_cap"] == 12
    spot = next(n for n in view["nodes"] if n.get("provisioning") == "spot")
    assert spot["usable"] == 272 * MIB and spot["billing"]["total"] == 1012000
    raw = out.read_text("utf8")
    for secret in (
        "sensitive",
        "100.100.1.2",
        "read-spot1",
        "instance-spot1",
        "disk-spot1",
        record()["worker_token_sha256"],
        record()["reader_cert_sha256"],
        "private.json",
    ):
        assert secret not in raw
    with portal.readonly(f.central.path) as db:
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
    with monkeypatch.context() as m:
        m.setattr(portal, "readonly", lambda *_: pytest.fail("must not open sqlite"))
        assert portal.snapshot(src, out, meters=[meter()], now=f.now + 59) == view
    # A different invoice or a change of billing scope must invalidate the cache immediately.
    bad = meter()
    bad["target"]["disk_id"] = "substitute"
    with pytest.raises(ValueError):
        portal.snapshot(src, out, meters=[bad], now=f.now + 59)
    assert decode(out.read_bytes()) == view
    assert all("billing" not in n for n in portal.snapshot(src, out, now=f.now + 59)["nodes"])
    with pytest.raises(ValueError):
        portal.snapshot(src, out, meters=[meter(), meter()], now=f.now + 60)
    assert portal.snapshot(src, out, now=11000)["nodes"][1]["state"] == "expired"


def test_reader_exports_only_final_feedback_and_escapes_html(tmp_path):
    f, settings, pc = setup(tmp_path)
    f.enqueue()
    assert f.worker.tick()["state"] == "complete"
    src = config(f)
    snap = tmp_path / "out.json"
    view = portal.snapshot(src, snap, now=f.now)
    counts = view["sample"]["totals"]
    assert counts["units"] is None and counts["observations"] == 1 and counts["reviewed"] == 0
    from test_d140_learning import finish

    finish(f, settings, pc)
    update(f, pc, tmp_path / "updated")
    assert portal.snapshot(src, snap, now=f.now + 10) == view
    current = portal.snapshot(src, snap, now=f.now + 60)
    totals = current["sample"]["totals"]
    assert totals["units"] == 6321 and totals["reviewed"] == totals["ack"] == totals["net_keys"] == 1
    bad = "</script><script>injected()</script>"
    current["note"] = bad
    html = tmp_path / "viewer.html"
    assert portal.render(current, html)["snapshot_id"] == fingerprint(current)
    text = html.read_text("utf8")
    assert bad not in text and "__EMBEDDED_FLEET__" not in text and "connect-src 'none'" in text
    embedded = text.split('id="data" type="application/json">')[1].split("</script>")[0]
    assert decode(embedded)["view"] == current
    with pytest.raises(ValueError):
        portal.render(current, html, experiments=[dict(data_kind="recorded", diagnostic_only=True)])


def test_stale_and_untrusted_control_requests_have_no_effect():
    view = dict(
        schema=portal.SCHEMA,
        data_kind="recorded",
        at=80,
        nodes=[
            dict(node_id="w", state="static"),
            dict(node_id="x", provisioning="spot", state="active", expires_at=101),
        ],
    )

    def request(v=view, **change):
        req = dict(schema="d140.request.v1", node_id="x", snapshot=fingerprint(v), intent="expand", seats=1)
        return elasticity.verify_request({**req, **change}, v, now=100, max_age=20)

    assert request()["state"] == "pending_independent_review"
    assert request(node_id="w", intent="pilot")["automatic_actions"] == 0
    for kwargs in (
        dict(intent="stop"),
        dict(node_id="w"),
        dict(node_id="other"),
        dict(seats=2),
        dict(snapshot="0" * 64),
        dict(action="start"),
    ):
        with pytest.raises(ValueError):
            request(**kwargs)
    for kwargs in (dict(data_kind=KIND), dict(at=79), dict(at=110), dict(historical=True)):
        with pytest.raises(ValueError):
            request({**view, **kwargs})
    view["nodes"][1]["expires_at"] = 100
    with pytest.raises(ValueError):
        request()


def study(root):
    """Use real grants, Outbox, review and learning import. Only clocks and cost inputs are synthetic."""
    from creeperman.d140 import local

    f, settings, pc = setup(root)
    peer = Outbox(root / "peer", "peer", KIND, soft=MIB, hard=2 * MIB, reserve=0)
    worker = Worker(peer, f.central, inputs=f.inputs, clock=f.clock)
    plan = {
        "operator": "dispatch",
        "reviewer": "independent",
        "data_kind": KIND,
        "node_id": "peer",
        "frozen_at": 9998,
        "minimum_eed_per_currency": "0.50",
        "windows": {},
    }
    statements = {}
    for i, name in enumerate(("control", "trial", "holdout_control", "holdout_trial")):
        extra = name.endswith("trial")
        nodes = ["peer", "w"] if extra else ["w"]
        details = dict(begin=f.now - 1, end=f.now + 19, nodes=nodes)
        plan["windows"][name] = details
        statements[name] = dict(
            **details,
            data_kind=KIND,
            currency="USD",
            bill_sha256=fingerprint(name),
            actual_micros=unit(1000000 if extra else 0),
        )
        for actor, proc in [("w", f.worker)] + ([("peer", worker)] if extra else []):
            stem = actor + str(i)
            f.enqueue(cdx(stem + ".com"), name=stem)
            assert proc.tick()["state"] == "complete"
        while f.pending():
            assert pc.pull(f.central, {"w": f.box, "peer": peer})["acked"]
        local.consume(pc, settings, limit=10, processes=1)
        f.now += 20
    update(f, pc, root / "full-review")
    return f, plan, statements


def test_measured_holdout_and_same_cost_scope(tmp_path):
    f, plan, bills = study(tmp_path)
    with database(f.central.path) as db:

        def run(p=plan, b=bills, expected=None):
            return elasticity.evaluate(db, p, b, expected=expected or fingerprint(p), kind=KIND)

        result = run()
        assert result["automatic_actions"] == 0 and result["state"] == "consider_one_more"
        assert result["comparison"]["eed_per_currency"] == "0.6321"
        assert result["holdout"]["trial"]["net_keys"] == 2
        assert run(p={**plan, "minimum_eed_per_currency": "0.70"})["state"] == "no_change"
        for field, bad in (
            ("nodes", ["peer"]),
            ("currency", "EUR"),
            ("bill_sha256", bills["trial"]["bill_sha256"]),
            ("actual_micros", {"compute": 1}),
            ("data_kind", "recorded"),
            ("end", 20000),
        ):
            new = deepcopy(bills)
            new["holdout_trial"][field] = bad
            with pytest.raises(ValueError):
                run(b=new)
        for bad in (dict(reviewer="dispatch"), dict(frozen_at=10001)):
            with pytest.raises(ValueError):
                run(p={**plan, **bad})
        with pytest.raises(ValueError):
            run(expected="0" * 64)
        altered = deepcopy(plan)
        audits = deepcopy(bills)
        altered["windows"]["holdout_trial"]["begin"] -= 1
        audits["holdout_trial"]["begin"] -= 1
        with pytest.raises(ValueError):
            run(altered, audits)
        db.execute("UPDATE attempts SET unknown=1 WHERE node_id='peer'")
        with pytest.raises(ValueError, match="uncertain"):
            run()
        db.execute("UPDATE attempts SET unknown=0")
        db.execute("UPDATE review_feedback SET status='evidence_gap'")
        with pytest.raises(ValueError, match="missing final review"):
            run()
