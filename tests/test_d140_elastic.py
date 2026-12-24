"""Offline heterogeneous admission, enrollment and persistent worker ownership."""

import ipaddress
import os
import shutil
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet

from creeperman.d140 import deployment, dispatch, native, protocol, readers, registry, resources
from creeperman.d140.common import MIB, database, decode, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.transport import Client, RemoteError, Server
from creeperman.d140.worker import Worker

PIN = "f" * 64


def profile(key="spot1", region="west"):
    return dict(
        node_id=key,
        cloud="gcp",
        region=region,
        zone=region + "-a",
        instance_id="instance-" + key,
        storage_identity="disk-" + key,
        reader_identity="read-" + key,
        sustained_vcpu=1.0,
        memory_total_bytes=1024 * MIB,
        memory_reserve_bytes=128 * MIB,
        capabilities=["cdxj"],
        provisioning="spot",
        termination_action="STOP",
    )


def regular(name, region="west"):
    return dict(profile(name, region), provisioning="regular", termination_action="NONE")


def record(**extra):
    return {
        **profile(),
        "release_sha256": PIN,
        "expires_at": 11000,
        "address": "100.100.1.2",
        "port": 8444,
        "data_kind": KIND,
        "worker_token_sha256": registry.secret_hash("w" * 48),
        "reader_token_sha256": registry.secret_hash("r" * 48),
        "reader_cert_sha256": "e" * 64,
        **extra,
    }


def site(path, **config):
    f = Fleet(path)
    f.central = Frontier(
        f.root / "control",
        workers=f.central.workers,
        consumer_id="pc",
        data_kind=KIND,
        providers=f.central.providers,
        clock=f.clock,
        lease_seconds=60,
        elastic={"releases": [PIN], **config},
    )
    return f


def offer(f, key="spot1", ram=1024 * MIB, **other):
    return f.claim(
        key,
        memory_available_bytes=ram,
        available_volume_bytes=5 * MIB,
        telemetry=dict(release_sha256=PIN, phase="idle"),
        **other,
    )


def test_static_unchanged_and_claims_cannot_register(tmp_path):
    f = site(tmp_path)
    f.enqueue()
    for key in (
        "cloud",
        "instance_id",
        "address",
        "termination_action",
        "reader_identity",
        "pull_base_url",
        "storage_identity",
        "region",
        "memory_total_bytes",
    ):
        with pytest.raises(ValueError):
            f.central.claim_batch("w", f.claim(**{key: "bad"}))
    with pytest.raises(ValueError):
        f.central.claim_batch("spot1", offer(f))
    assert f.central.claim_batch("w", f.claim())["tasks"]


def test_dynamic_claim_uses_advertised_previous_adapter(tmp_path, monkeypatch):
    f = site(tmp_path)
    registry.change(f.central, "spot1", 0, record=record())
    with monkeypatch.context() as ctx:
        ctx.setattr(protocol, "parser_version", lambda: "0" * 64)
        old = f.enqueue()
    assert not f.central.claim_batch("spot1", offer(f, adapters=native.versions(["cdxj"])))["tasks"]
    result = f.central.claim_batch("spot1", offer(f, adapters={"cdxj-lines": "0" * 64}))
    assert [task["task_id"] for task in result["tasks"]] == [old]


def test_memory_and_authorized_geography_before_priority(tmp_path):
    f = site(
        tmp_path,
        profiles={"w": regular("w"), "peer": regular("peer", "east")},
        provider_regions={"provider": ["west"]},
    )
    f.enqueue(name="huge", memory_bytes=897 * MIB, priority=100)
    f.enqueue(name="more", memory_bytes=201 * MIB, priority=90)
    right = f.enqueue(name="fits", memory_bytes=200 * MIB)
    assert not f.central.claim_batch("peer", offer(f, "peer"))["tasks"]
    assert not f.central.claim_batch("w", f.claim())["tasks"]
    assert not f.central.claim_batch("w", offer(f, "w", 328 * MIB - 1))["tasks"]
    result = f.central.claim_batch("w", offer(f, "w", 328 * MIB))
    (task,) = result["tasks"]
    assert task["task_id"] == right and task["grant"]["memory_bytes"] == 200 * MIB
    # A worker cannot claim more than the deployed RAM, even on a second request.
    next_tasks = f.central.claim_batch("w", offer(f, "w", 10**11))["tasks"]
    assert [t["source_id"] for t in next_tasks] == ["fixture:more"]


def test_multiclaim_ram_and_depth(tmp_path):
    f = site(tmp_path, memory_bytes={"cdxj": 160 * MIB})
    for i in range(3):
        f.enqueue(name=str(i), output=100)
    room = dict(capacity=2 * MIB, scratch=4 * MIB, volume=5 * MIB, memory=159 * MIB, versions=[])
    from creeperman.d140.protocol import parser_version

    room["versions"] = [parser_version()]

    def need():
        with database(f.central.path) as db:
            return dispatch.depth(db, f.now, ["w"], 3, rooms={"w": room})[-1]

    assert need() == 3
    room["memory"] += MIB
    assert need() == 0
    room["denied"] = ["provider"]
    assert need() == 3
    assert not f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    first = offer(f, "w", 319 * MIB, limit=3)
    result = f.central.claim_batch("w", first)
    assert len(result["tasks"]) == 1 and f.central.claim_batch("w", first) == result
    assert not f.central.claim_batch("w", offer(f, "w", 319 * MIB, limit=3))["tasks"]
    assert len(f.central.claim_batch("peer", offer(f, "peer", 320 * MIB, limit=3))["tasks"]) == 2


def test_memory_after_claim_drops_recheck_and_refund(tmp_path, monkeypatch):
    f = site(tmp_path)
    f.enqueue(memory_bytes=160 * MIB, online=True)
    m = iter((300 * MIB, 150 * MIB))
    monkeypatch.setattr("creeperman.d140.worker.available_memory", lambda: next(m))
    worker = f.restart(opener=lambda *a: pytest.fail("no network on memory pressure"))
    assert worker.tick()["reason"] == "memory_pressure"
    with database(f.central.path) as db:
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (0, 0)


def test_nested_cgroup(tmp_path):
    g = tmp_path / "cgroup"
    nested = g / "system.slice" / "worker.service"
    nested.mkdir(parents=True)
    (tmp_path / "member").write_text("0::/system.slice/worker.service")
    for path, cap, used in [(g, 1000, 500), (nested.parent, 500, 420), (nested, 900, 12)]:
        (path / "memory.max").write_text(str(cap))
        (path / "memory.current").write_text(str(used))
    assert resources.available(900, cgroup=g, membership=tmp_path / "member") == 80


def test_unmeasured_working_set_and_inflight_reservations(tmp_path):
    f = site(tmp_path)
    c = f.central
    registry.change(c, "spot1", 0, record=record())
    for i in range(3):
        f.enqueue(name=str(i), output=100)
    reserve = 128 * MIB
    fallback = f.limits.uncompressed
    assert not c.claim_batch("spot1", offer(f, ram=reserve + fallback - 1))["tasks"]
    (job,) = c.claim_batch("spot1", offer(f, ram=reserve + 2 * fallback - 1, limit=3))["tasks"]
    assert job["grant"]["memory_bytes"] == fallback
    assert not c.claim_batch("spot1", offer(f, ram=reserve + 2 * fallback - 1))["tasks"]
    assert len(c.claim_batch("spot1", offer(f, ram=reserve + 2 * fallback))["tasks"]) == 1
    # A non-profiled v1 client can still receive work without a memory field.
    assert len(c.claim_batch("w", f.claim())["tasks"]) == 1


def test_status_can_inspect_an_unupgraded_read_only_database(tmp_path):
    from creeperman.d140 import metrics

    f = site(tmp_path)
    f.enqueue()
    with database(f.central.path, write=True) as db:
        db.execute("DROP TABLE working_sets")
    summary = metrics.status("frontier", tmp_path / "control", workers=f.central.workers)
    assert summary["queue_by_worker"]["w"]["ready"] == 1


def test_registration_cas_rotation_expiry_and_replay(tmp_path):
    f = site(tmp_path)
    c = f.central
    secret = "w" * 48
    v = record()
    for bad in [
        dict(address="localhost"),
        dict(address="https://100.89.1.1"),
        dict(port=0),
        dict(address="169.254.169.254"),
        dict(address="fe80::1%en0"),
        dict(termination_action="DELETE"),
        dict(reader_identity="pc"),
        dict(worker_token_sha256=v["reader_token_sha256"]),
        dict(release_sha256="0" * 64),
        dict(capabilities=["discovery"]),
        dict(expires_at=f.now),
    ]:
        with pytest.raises(ValueError):
            registry.change(c, "spot1", 0, record={**v, **bad})
    assert registry.change(c, "spot1", 0, record=v) == 1
    assert registry.change(c, "spot1", 1, record=v) == 1
    assert not registry.authenticate(c, secret, "100.100.1.4")
    assert not registry.authenticate(c, "r" * 48, v["address"])
    session = registry.authenticate(c, secret, v["address"])
    assert session == "spot1" and c.roster()["spot1"] == {"cdxj"}
    with pytest.raises(ValueError):
        c.reader_endpoint("w", "spot1")
    public = c.reader_endpoint("pc", "spot1")
    assert not any("token" in k for k in public)
    for field in ("storage_identity", "instance_id", "reader_identity", "zone"):
        with pytest.raises(ValueError):
            registry.change(c, "spot1", 1, record={**v, field: "changed"})
    f.enqueue(node_id="spot1")
    with pytest.raises(ValueError):
        c.claim_batch(session, f.claim("spot1"))
    req = offer(f)
    v.update(expires_at=f.now + 10, address="100.100.1.3")
    assert registry.change(c, "spot1", 1, record=v) == 2
    with pytest.raises(ValueError):
        c.claim_batch(session, req)
    with pytest.raises(ValueError):
        registry.change(c, "spot1", 1, record=v)
    new = registry.authenticate(c, secret, v["address"])
    (lease,) = c.claim_batch(new, req)["tasks"]
    assert lease["lease_until"] == v["expires_at"]
    f.now += 10
    with pytest.raises(ValueError):
        c.claim_batch(new, req)
    assert not registry.authenticate(c, secret, v["address"])
    assert "spot1" not in c.roster()
    assert registry.change(c, "spot1", 2, state="draining") == 3
    with pytest.raises(ValueError):
        registry.change(c, "spot1", 3, state="revoked")


def test_stopped_instance_recovers_pending_and_retains_custody(tmp_path):
    f = site(tmp_path)
    c = f.central
    v = record()
    registry.change(c, "spot1", 0, record=v)
    f.enqueue(node_id="spot1")

    def machine():
        box = Outbox(tmp_path / "pd", "spot1", KIND, soft=MIB, hard=2 * MIB, reserve=0)
        return Worker(box, c, inputs=f.inputs, clock=f.clock, release=PIN)

    w = machine()
    req = w.box.prepare_claim(f.limits, False, memory=1024 * MIB, release=PIN)
    w.box.accept_claim(req, c.claim_batch("spot1", req))
    assert machine().tick()["reason"] == "interrupted"
    f.now += 31
    (bid,) = machine().tick()["accepted"]
    assert c.list_pending("pc")["batches"][0]["manifest"]["node_id"] == "spot1"
    registry.change(c, "spot1", 1, record=dict(v, address="100.100.1.3"))
    registry.change(c, "spot1", 2, state="draining")
    with pytest.raises(ValueError, match="custody"):
        registry.change(c, "spot1", 3, state="revoked")
    assert machine().tick()["reason"] == "draining"
    with pytest.raises((TypeError, ValueError)):
        c.claim_batch("spot1", offer(f, cleaned_batches=[bid]))
    pc = Inbox(tmp_path / "win", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, clock=f.clock)
    assert pc.pull(c, {"spot1": machine().box})["acked"] == 1
    machine().tick()
    machine().tick()
    assert registry.change(c, "spot1", 3, state="revoked") == 4
    assert not w.box.file(bid).exists()
    with pytest.raises(ValueError):
        registry.change(c, "spot1", 4, record=v)


def certificate(tmp_path):
    exe = shutil.which("openssl") or str(Path(sys.prefix) / "Library/bin/openssl.exe")
    if not Path(exe).is_file():
        pytest.skip("OpenSSL executable unavailable")
    pem = tmp_path / "tls.pem"
    key = tmp_path / "tls.key"
    config = tmp_path / "openssl.cnf"
    config.write_text("[req]\ndistinguished_name=dn\n[dn]\n")
    subprocess.run(
        [
            exe,
            "req",
            "-config",
            str(config),
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            str(key),
            "-out",
            str(pem),
            "-subj",
            "/CN=fixture",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        env={**os.environ, "MSYS2_ARG_CONV_EXCL": "*"},
        check=True,
        timeout=20,
    )
    return pem, key


@contextmanager
def running(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield "https://127.0.0.1:" + str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def test_live_tls_registration_and_dynamic_reader_without_restart(tmp_path, monkeypatch):
    pem, key = certificate(tmp_path)
    f = site(tmp_path)
    f.now = time.time()
    tokens = {n: uid() for n in ("w", "peer", "pc")}
    tls = dict(cert_file=pem, key_file=key)
    c = f.central
    box = Outbox(tmp_path / "pd", "spot1", KIND, soft=MIB, hard=2 * MIB, reserve=0)
    with pytest.raises(ValueError):
        registry.address("127.0.0.1")
    # Loopback is admitted only in this fixture, with real HTTPS and per-role credentials.
    monkeypatch.setattr(registry, "TAILNET", (ipaddress.ip_network("127.0.0.0/8"),))
    with running(Server(("127.0.0.1", 0), tokens, frontier=c, **tls)) as central:
        reader_token = uid()
        with Server(("127.0.0.1", 0), {"read-spot1": reader_token}, outbox=box, **tls) as files:
            folder = tmp_path / "provision"
            cfg = dict(
                profile(),
                address="127.0.0.1",
                port=files.server_port,
                release_sha256=PIN,
                data_kind=KIND,
                expires_at=f.now + 400,
            )
            deployment.issue(cfg, pem.read_text("ascii"), folder)
            packet = decode((folder / "reader.json").read_bytes())
            files.tokens = {"read-spot1": packet["token"]}
            pc = Inbox(tmp_path / "win", "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
            a = Client(central, tokens["pc"], ca_file=pem)
            b = Client(central, (folder / "worker/worker.token").read_text(), ca_file=pem)
            with pytest.raises(RemoteError):
                b.claim_batch("spot1", offer(f))
            reg = decode((folder / "frontier.json").read_bytes())
            registry.change(c, "spot1", 0, record=reg)
            with pytest.raises(RemoteError):
                b.reader_endpoint("pc", "spot1")
            with pytest.raises(RemoteError):
                b.claim_batch("w", f.claim("w"))
            dest = tmp_path / "readers"
            dest.mkdir()
            from creeperman.d140.common import save

            save(readers.name(dest, "spot1"), packet)
            f.enqueue(node_id="spot1")
            w = Worker(box, b, inputs=f.inputs, release=PIN)
            (bid,) = w.tick()["accepted"]
            dynamic = readers.Readers({}, dest, a, pc)
            with running(files):
                assert pc.pull(a, dynamic)["acked"] == 1
                with pytest.raises(ValueError, match="certificate"):
                    bad = Client(
                        dynamic["spot1"].url.geturl(), packet["token"], ca_file=pem, certificate_sha256="0" * 64
                    )
                    with bad.reader(bid):
                        pytest.fail("mismatched pin")
                value = a.reader_endpoint("pc", "spot1")
                for changed in (
                    {"address": "127.0.0.2"},
                    {"address": "example.org"},
                    {"node_id": "peer"},
                    {"reader_identity": "other"},
                    {"expires_at": 0},
                    {"port": 81},
                ):
                    with pytest.raises(ValueError):
                        readers.resolve({**value, **changed}, packet, "spot1", KIND, f.now, f.limits)
                assert not f.pending()
                w.tick()
                w.tick()
                assert not box.file(bid).is_file()


def test_measured_small_job_below_default_decompression_window(tmp_path, monkeypatch):
    f = site(tmp_path)
    registry.change(f.central, "spot1", 0, record=record())
    box = Outbox(tmp_path / "spot", "spot1", KIND, soft=MIB, hard=2 * MIB, reserve=0)
    worker = Worker(box, f.central, clock=f.clock, inputs=f.inputs, release=PIN, memory_reserve=128 * MIB)
    small = f.limits.uncompressed - 1
    f.enqueue(name="unmeasured", priority=80)
    measured = f.enqueue(name="measured", memory_bytes=small)
    monkeypatch.setattr("creeperman.d140.worker.available_memory", lambda: 128 * MIB + small)
    got = worker.tick()
    assert got["task_id"] == measured and got["state"] == "complete"
    assert worker.tick()["state"] == "waiting"
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
