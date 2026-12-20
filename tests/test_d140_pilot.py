"""Only synthetic GCP description documents. Never contacts a real VM."""

import time
import zipfile
from pathlib import Path
from stat import S_IFBLK
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")

from test_d140_elastic import PIN, certificate, record, site
from test_d140_spot import KEYS, configuration, inventory

from creeperman.core import sha
from creeperman.d140 import deployment, pilot, readers, registry, spot
from creeperman.d140.cli import Node
from creeperman.d140.common import MIB, decode, save, wire


def scene():
    vm, disk, _ = inventory()
    machine = disk["selfLink"].split("/disks/")[0] + "/machineTypes/e2-medium"
    vm["disks"][0]["deviceName"] = "collector"
    vm.update(machineType=machine, status="RUNNING")
    disk["sizeGb"] = "20"
    hardware = dict(selfLink=machine, name="e2-medium", guestCpus=2, memoryMb=4096, isSharedCpu=True)
    plan = dict(
        target=KEYS,
        capabilities=["cdxj"],
        outbox={"soft": 2 * MIB, "hard": 4 * MIB, "reserve": MIB},
        reader_identity="read-pilot",
        memory_reserve_bytes=256 * MIB,
        expires_at=time.time() + 3600,
        address="100.100.1.2",
        port=8444,
        controller={"address": "100.100.1.1", "port": 8443},
        release_sha256=PIN,
        partition=1,
    )
    return plan, vm, disk, hardware


def test_derive_registered_hardware_and_trust_boundaries():
    plan, vm, disk, hardware = scene()
    profile, origin, link, _ = pilot.describe(plan, vm, disk, hardware, now=time.time())
    assert origin == "https://100.100.1.1:8443" and link == "/dev/disk/by-id/google-collector-part1"
    assert profile["sustained_vcpu"] == 1 and profile["memory_total_bytes"] == 4096 * MIB
    for bad in [
        dict(capabilities=["warc"]),
        dict(sustained_vcpu=2),
        dict(memory_reserve_bytes=4096 * MIB),
        dict(address="127.0.0.1"),
        dict(zone="east"),
        dict(partition=-1),
        dict(expires_at=0),
        dict(outbox={"hard": 32 * 1024 * MIB, "soft": MIB, "reserve": MIB}),
    ]:
        with pytest.raises(ValueError):
            pilot.describe({**plan, **bad}, vm, disk, hardware, now=time.time())
    for bad in [
        dict(status="TERMINATED"),
        dict(machineType="unknown"),
        dict(id="123"),
        dict(scheduling=dict(provisioningModel="SPOT", instanceTerminationAction="DELETE")),
    ]:
        with pytest.raises(ValueError):
            pilot.describe(plan, {**vm, **bad}, disk, hardware, now=time.time())


def test_pilot_private_packets_and_reader_install(tmp_path):
    plan, vm, disk, hardware = scene()
    public, secret = certificate(tmp_path)
    wheel = tmp_path / "worker.whl"
    with zipfile.ZipFile(wheel, "x") as archive:
        archive.writestr("creeperman/d140/worker.py", b"# fixture")
    plan["release_sha256"] = sha(wheel)
    consumer = tmp_path / "pc.json"
    save(
        consumer,
        dict(
            role="consumer",
            data_kind=KEYS["data_kind"],
            state="pc",
            reader_directory="trusted",
            control=dict(origin="https://100.100.1.1:8443"),
        ),
    )
    folder = tmp_path / "material"
    with pytest.raises(ValueError):
        pilot.build(plan, vm, disk, hardware, secret, public, wheel, folder)
    result = pilot.build(plan, vm, disk, hardware, public, public, wheel, folder, consumer=Node(consumer))
    reader = readers.name(tmp_path / "trusted", KEYS["node_id"])
    assert reader.read_bytes() == (folder / "reader.json").read_bytes()
    assert result["reader_installed"] and not result["cloud_actions"]
    settings = decode((folder / "worker/worker.json").read_bytes())
    assert settings["deployment"]["device"].endswith("-part1")
    assert settings["memory_reserve"] == plan["memory_reserve_bytes"]
    assert not (folder / "worker/reader.key").exists()
    assert not any(k in wire(result) for k in [b"token", plan["address"].encode(), b"PRIVATE"])
    assert (folder / "worker/worker.token").read_bytes() not in (folder / "frontier.json").read_bytes()
    package = tmp_path / "installed"
    (package / "d140").mkdir(parents=True)
    file = package / "d140/worker.py"
    file.write_bytes(b"# fixture")
    assert deployment.check_wheel(wheel, plan["release_sha256"], package=package) == 1
    file.write_bytes(b"# changed")
    with pytest.raises(ValueError):
        deployment.check_wheel(wheel, plan["release_sha256"], package=package)


def test_missing_mount_even_with_a_copied_marker(tmp_path, monkeypatch):
    actual = tmp_path.stat().st_dev
    device = "/dev/disk/by-id/google-disk-part1"
    disk = SimpleNamespace(st_mode=S_IFBLK, st_rdev=actual)
    original = Path.stat
    with monkeypatch.context() as scoped:
        scoped.setattr(
            Path, "stat", lambda self, *a, **kw: disk if self == Path(device) else original(self, *a, **kw)
        )
        deployment.check_volume(tmp_path, device)
        disk.st_rdev += 1
        with pytest.raises(ValueError):
            deployment.check_volume(tmp_path, device)
        with pytest.raises(ValueError):
            deployment.check_volume(tmp_path, "/dev/sda1")


def test_manager_does_not_resurrect_a_drained_or_different_worker(tmp_path):
    f = site(tmp_path)
    cfg = configuration()
    cfg.update(node_id="spot1", valid_until=10900)
    policy = tmp_path / "frontier.json"
    save(
        policy,
        dict(
            role="frontier",
            state="control",
            data_kind=cfg["data_kind"],
            frontier={"consumer_id": "pc", "elastic": f.central.elastic},
        ),
    )
    v = record(storage_identity=cfg["disk_id"], instance_id=cfg["instance_id"])
    registry.change(f.central, "spot1", 0, record=v)
    assert spot.registered(policy, cfg, f.now) == 1
    for bad in (
        dict(zone="elsewhere"),
        dict(disk_id="9999"),
        dict(release_sha256="e" * 64),
        dict(valid_until=21000),
    ):
        with pytest.raises(ValueError):
            spot.registered(policy, {**cfg, **bad}, f.now)
    registry.change(f.central, "spot1", 1, state="draining")
    with pytest.raises(ValueError):
        spot.registered(policy, cfg, f.now)
    save(tmp_path / "approval.json", cfg)
    save(tmp_path / "meter.json", {})
    with pytest.raises(ValueError, match="live worker"):
        spot.main(
            [
                str(tmp_path / "manager"),
                str(tmp_path / "approval.json"),
                str(tmp_path / "meter.json"),
                "--execute-approved",
            ]
        )


def test_offline_handshake_checks_worker_address_before_enrollment(tmp_path):
    import ssl

    cert, key = certificate(tmp_path)
    deployment.verify_reader_certificate(ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), cert, key, "127.0.0.1")
    with pytest.raises(ssl.SSLCertVerificationError):
        deployment.verify_reader_certificate(
            ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), cert, key, "100.101.102.103"
        )


def test_direct_inventory_only_describes_expected_approved_vm(monkeypatch):
    plan, vm, disk, hardware = scene()
    calls = []

    def run(*args):
        calls.append(args)
        return {"instances": vm, "disks": disk, "machine-types": hardware}[args[0]]

    access = SimpleNamespace(cfg=plan["target"], _run=run)
    with pytest.raises(ValueError):
        pilot.inventory(plan, access)
    assert not calls
    plan["target"] = dict(plan["target"], data_kind="recorded")
    access.cfg = plan["target"]
    assert pilot.inventory(plan, access) == (vm, disk, hardware)
    assert calls == [
        (kind, "describe", name, "--zone=" + KEYS["zone"])
        for kind, name in (
            ("instances", KEYS["instance"]),
            ("disks", KEYS["disk"]),
            ("machine-types", "e2-medium"),
        )
    ]
    vm["id"] = "7"
    with pytest.raises(ValueError):
        pilot.inventory(plan, access)
    assert len(calls) == 5
