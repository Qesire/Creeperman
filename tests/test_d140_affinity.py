"""Placement is an optional tie-breaker, orthogonal to provider authorization."""

import pytest

pytest.importorskip("zstandard")

from d140_support import cdx, responses
from test_d140_elastic import regular, site

from creeperman.d140 import affinity, routing
from creeperman.d140.common import MIB, database, decode


def fleet(path):
    return site(path, profiles={"w": regular("w"), "peer": regular("peer", "east")}, affinity=True)


def offer(f, node="w", **changes):
    return f.claim(
        node,
        memory_available_bytes=512 * MIB,
        available_volume_bytes=8 * MIB,
        telemetry={"network_timing": True},
        **changes,
    )


def replay_paths(f, *, include_peer=True):
    with database(f.central.path, write=True) as db:
        task = decode(db.execute("SELECT description FROM tasks LIMIT 1").fetchone()[0])
        for n, latency, rate in [("w", 10000000, 8), ("peer", 100000, 100)]:
            if n != "w" and not include_peer:
                continue
            profile = f.central.elastic["profiles"][n]
            from creeperman.d140 import gate, native

            gate.observe(
                db,
                n,
                f.now,
                active=["cdxj"],
                versions=native.versions(["cdxj"]).values(),
                memory=512 * MIB,
                capacity=4 * MIB,
                scratch=8 * MIB,
                volume=8 * MIB,
            )
            db.execute(
                "INSERT INTO route_timing VALUES(?,?,?,?,?,1,?)",
                (n, "provider", affinity.site(profile), latency, rate, f.now),
            )
        db.execute(
            "INSERT INTO route_shape VALUES(?,?,?,?,?,?)", ("provider", affinity.shape(task), 2, 1000, 0, 2)
        )


def small_large(f, **large):
    return (
        f.enqueue(name="small", online=True),
        f.enqueue(name="large", raw=cdx() * 4000, online=True, **large),
    )


def test_cold_start_and_byte_latency_tradeoff(tmp_path):
    for i, (node, peer, expected) in enumerate([("w", False, 0), ("w", True, 1), ("peer", True, 0)]):
        f = fleet(tmp_path / str(i))
        tasks = small_large(f)
        replay_paths(f, include_peer=peer)
        (job,) = f.central.claim_batch(node, offer(f, node))["tasks"]
        assert job["task_id"] == tasks[expected]
        assert job["grant"]["network_timing"]
        other = "peer" if node == "w" else "w"
        assert not f.central.claim_batch(other, offer(f, other))["tasks"]
        with database(f.central.path) as db:
            row = db.execute("SELECT * FROM placements").fetchone()
            assert row["fallback"] == int(not peer)
            assert row["displaced"] == expected
            assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (2, MIB)


@pytest.mark.parametrize(
    "params", [dict(priority=-1), dict(memory_bytes=512 * MIB), dict(node_id="peer"), dict(not_before=10001)]
)
def test_never_overrides_admission_or_priority(tmp_path, params):
    f = fleet(tmp_path)
    first, _ = small_large(f, **params)
    replay_paths(f)
    assert f.central.claim_batch("w", offer(f))["tasks"][0]["task_id"] == first


def test_bounded_deferral_and_current_region(tmp_path):
    f = fleet(tmp_path)
    first, _ = small_large(f)
    replay_paths(f)
    with database(f.central.path, write=True) as db:
        db.execute("INSERT INTO deferred_ties VALUES(?,?)", (first, f.central.decision_window - 1))
    assert f.central.claim_batch("w", offer(f))["tasks"][0]["task_id"] == first
    f = fleet(tmp_path / "other")
    first, _ = small_large(f)
    replay_paths(f)
    f.central.elastic["profiles"]["w"] = regular("w", "new")
    assert f.central.claim_batch("w", offer(f))["tasks"][0]["task_id"] == first


@pytest.mark.parametrize("change", ["stale", "short_ram", "short_volume", "paused"])
def test_peer_must_be_able_to_accept_alternative(tmp_path, change):
    f = fleet(tmp_path)
    first, _ = small_large(f)
    replay_paths(f)
    with database(f.central.path, write=True) as db:
        update = {
            "stale": "seen=0",
            "short_ram": "caps=json_set(caps,'$.memory',1)",
            "short_volume": "volume=1",
            "paused": "capacity=0",
        }[change]
        db.execute("UPDATE worker_room SET " + update + " WHERE node='peer'")
    assert f.central.claim_batch("w", offer(f))["tasks"][0]["task_id"] == first


def test_success_only_samples_replayed_once(tmp_path):
    f = fleet(tmp_path)
    f.enqueue(online=True)
    worker = f.restart(opener=responses((404, {}, b""), (200, {}, cdx())))
    got = []
    report = f.central.report_batch

    def log(n, reply):
        got.append(reply)
        return report(n, reply)

    f.central.report_batch = log
    result = worker.tick()
    assert result["state"] == "complete"
    assert result["cost"]["network"]["requests"] == 2
    assert result["cost"]["network"]["body_ns"] > 0
    report("w", got[0])
    f.now += 100
    f.enqueue(name="failing", online=True)
    f.restart(opener=responses((404, {}, b""), (429, {"Retry-After": "15"}, b""))).tick()
    with database(f.central.path) as db:
        assert db.execute("SELECT samples FROM route_timing").fetchone()[0] == 1
        assert db.execute("SELECT count(measured_ns) FROM placements").fetchone()[0] == 1
        assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] >= f.now + 15


def test_no_elapsed_measurement_cannot_block_valid_report(tmp_path):
    f = fleet(tmp_path)
    f.enqueue(online=True)
    report = f.central.report_batch

    def recovered(node, body):
        assert body["cost"]["network"]
        body["cost"].update(elapsed_ms=0)
        body["cost"]["network"]["header_ns"] = 3000000
        return report(node, body)

    f.central.report_batch = recovered
    worker = f.restart(opener=responses((404, {}, b""), (200, {}, cdx())))
    assert worker.tick()["state"] == "complete"
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM route_timing").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM batches").fetchone()[0] == 1


def test_feedback_exploration_and_fifo_preserved():
    a = dict(originals=10, input_bytes=100, units=30, awaiting=0)
    b = dict(a)
    frame = dict(
        pool=[["t1", "a", False], ["t2", "b", False]],
        arms={"a": a, "b": b},
        network=[[120, 110], [100, 200]],
        seq=1,
    )

    def choose():
        return routing.choose(routing.DEFAULT, frame)

    assert choose() == (1, "yield")
    a["units"] += 1
    assert choose() == (0, "yield")
    frame["seq"] = 5
    assert choose() == (0, "explore")
    frame["seq"] = 10
    assert choose() == (0, "fifo")
    frame["pool"][1][-1] = True
    assert choose() == (1, "continue")


def test_observation_never_steers_or_spends_a_deferral_and_costs_use_actual_work(tmp_path):
    from d140_support import KIND

    from creeperman.d140 import path_report

    f = fleet(tmp_path)
    f.central.elastic.update(affinity=False, observe_paths=True)
    small, large = small_large(f)
    replay_paths(f)
    result = f.restart(opener=responses((404, {}, b""), (200, {}, cdx()))).tick()
    assert result["task_id"] == small and result["state"] == "complete"
    with database(f.central.path) as db:
        row = db.execute("SELECT * FROM placement_comparison").fetchone()
        assert row["mode"] == "observe" and row["reference"] == small and row["proposed"] == large
        assert not db.execute("SELECT * FROM deferred_ties").fetchall()
    f.now += 1
    f.central.elastic["affinity"] = True
    result = f.restart(opener=responses((404, {}, b""), (200, {}, cdx() * 4000))).tick()
    assert result["task_id"] == large and result["state"] == "complete"
    with database(f.central.path) as db:
        report = path_report.report(db, 9999, 10002, kind=KIND, limit=8)
        assert report["count"] == 2 and not report["truncated"]
        (group,) = report["groups"]
        assert group["both_measured"] and group["provider"] == "provider"
        control = group["modes"]["observe"]
        assert control["proposed_changes"] == 1 and control["applied_changes"] == 0
        assert control["measured_bytes"] == len(cdx()) and control["measured_requests"] == 2
        active = group["modes"]["active"]
        assert active["fallback"] == 1 and active["measured_bytes"] == 4000 * len(cdx())
        assert path_report.report(db, 9999, 10002, kind=KIND, limit=1)["truncated"]
        assert path_report.report(db, 9999, 10000, kind=KIND, limit=8)["count"] == 0


def test_record_unfinished_without_free_or_invented_measurements(tmp_path):
    from d140_support import KIND

    from creeperman.d140 import path_report

    f = fleet(tmp_path)
    small, large = small_large(f)
    replay_paths(f)
    assert f.central.claim_batch("w", offer(f))["tasks"][0]["task_id"] == large
    with database(f.central.path) as db:
        trial = path_report.report(db, 9999, 10001, kind=KIND, limit=8)["groups"][0]["modes"]["active"]
        assert trial["reported"] == trial["measured"] == 0 and trial["median_service_ms"] is None
        assert trial["applied_changes"] == trial["proposed_changes"] == 1
