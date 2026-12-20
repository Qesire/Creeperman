"""Build role-specific packets from a trusted GCP inventory and an operator's approved worker plan.

Neither this tool nor a worker may create an instance, start it, change routing rules, or
provision cloud credentials. The existing registration CAS is the publication step.
"""

from __future__ import annotations

import argparse
import re
import shutil
import time
from pathlib import Path

from ..core import sha
from . import deployment, readers, registry, spot
from .common import MIB, Limits, decode, digest, fingerprint, identifier, integer, require, save, seconds, wire

E2_SHARED = {"e2-micro": 0.25, "e2-small": 0.5, "e2-medium": 1.0}
REQUIRED = {
    "target",
    "capabilities",
    "outbox",
    "reader_identity",
    "memory_reserve_bytes",
    "expires_at",
    "address",
    "port",
    "controller",
    "release_sha256",
    "partition",
}
OPTIONAL = {"agent", "limits", "sustained_vcpu"}


def describe(plan, machine, disk, machine_type, *, now):
    """Resolve one running STOP VM. The deployment plan must name its immutable instance and volume."""
    require(REQUIRED <= plan.keys() <= REQUIRED | OPTIONAL, "unexpected or missing deployment settings")
    target = spot.target(plan["target"])
    require(target == plan["target"], "unexpected cloud target fields")
    observed = spot.observe(target, machine, disk, [])
    require(observed["status"] == "RUNNING", "worker must already be running")
    zone = target["zone"]
    region, sep, part = zone.rpartition("-")
    require(sep and region and part, "missing availability zone")
    name = identifier(machine_type["name"])
    resource = "/projects/{project}/zones/{zone}/machineTypes/".format(**target) + name
    require(
        machine["machineType"].endswith(resource) and machine_type["selfLink"].endswith(resource),
        "machine type is from a different instance or zone",
    )
    cores = integer(machine_type["guestCpus"], 1)
    shared = machine_type.get("isSharedCpu", False)
    require(type(shared) is bool, "invalid machine description")
    expected = E2_SHARED.get(name, None if shared else cores)
    capacity = plan.get("sustained_vcpu", expected)
    require(
        capacity is not None and 0 < seconds(capacity) <= cores and (expected is None or capacity == expected),
        "use documented sustained rather than burst CPU capacity",
    )
    if name in E2_SHARED:
        require(cores == 2 and shared, "wrong E2 shared-core configuration")
    memory = integer(machine_type["memoryMb"], 1) * MIB
    (attached,) = [d for d in machine["disks"] if d.get("source") == disk["selfLink"]]
    device = attached["deviceName"]
    require(re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", device), "invalid persistent device name")
    partition = integer(plan["partition"], 0, 2**31 - 1)
    link = "/dev/disk/by-id/google-" + device + ("-part" + str(partition) if partition else "")
    require(seconds(plan["expires_at"]) > now, "expired plan")
    policy = plan["outbox"]
    require(set(policy) == {"hard", "soft", "reserve"}, "expected outbox byte budgets")
    capacity_bytes = integer(policy["hard"], 1)
    integer(policy["soft"], 1, capacity_bytes)
    require(
        capacity_bytes + integer(policy["reserve"]) <= int(disk["sizeGb"]) * 1024 * MIB,
        "outbox exceeds the persistent volume",
    )
    require(
        set(plan["controller"]) == {"address", "port"} and plan["controller"]["address"] != plan["address"],
        "distinct control and worker addresses required",
    )
    origin = readers.origin(**plan["controller"])
    readers.origin(plan["address"], plan["port"])
    caps = plan["capabilities"]
    require(not {"warc", "arc"}.intersection(caps), "archive captures were retired from this fleet")
    fields = dict(
        node_id=target["node_id"],
        cloud="gcp",
        region=region,
        zone=zone,
        instance_id=target["instance_id"],
        storage_identity=target["disk_id"],
        reader_identity=plan["reader_identity"],
        sustained_vcpu=capacity,
        memory_total_bytes=memory,
        memory_reserve_bytes=plan["memory_reserve_bytes"],
        capabilities=caps,
        provisioning="spot",
        termination_action="STOP",
        address=plan["address"],
        port=plan["port"],
        data_kind=target["data_kind"],
        expires_at=plan["expires_at"],
        release_sha256=digest(plan["release_sha256"]),
    )
    registry.profile(fields)
    Limits(**plan.get("limits", {}))
    if "agent" in plan:
        require(
            isinstance(plan["agent"], str) and plan["agent"].strip() and plan["agent"].isprintable(),
            "invalid user agent",
        )
    return fields, origin, link, observed


def build(plan, machine, disk, machine_type, certificate, ca, wheel, folder, *, now=None, consumer=None):
    """Keep all private files local. Only the receipt (no IPs, tokens, machine names) is printable."""
    fields, origin, device, facts = describe(
        plan, machine, disk, machine_type, now=time.time() if now is None else now
    )
    pem = Path(certificate).read_text("ascii")
    anchor = Path(ca).read_text("ascii")
    require(
        "PRIVATE KEY" not in anchor + pem and "-----BEGIN CERTIFICATE-----" in anchor,
        "separate public certificates from the worker's private key",
    )
    wheel = Path(wheel)
    require(
        not wheel.is_symlink()
        and wheel.is_file()
        and wheel.suffix == ".whl"
        and sha(wheel) == fields["release_sha256"],
        "unapproved wheel",
    )
    if consumer:
        require(
            consumer.role == "consumer"
            and consumer.kind == fields["data_kind"]
            and consumer.values["control"]["origin"].rstrip("/") == origin
            and consumer.limits == Limits(**plan.get("limits", {})),
            "incompatible Windows peer",
        )
    folder = Path(folder)
    receipt = deployment.issue(fields, pem, folder, now=now)
    worker = folder / "worker"
    for source, name in [(wheel, wheel.name), (certificate, "reader.pem"), (ca, "control-ca.pem")]:
        shutil.copyfile(source, worker / name)
    require(
        sha(worker / wheel.name) == fields["release_sha256"]
        and (worker / "reader.pem").read_text("ascii") == pem
        and (worker / "control-ca.pem").read_text("ascii") == anchor,
        "deployment files changed during preparation",
    )
    settings = dict(
        role="worker",
        node_id=fields["node_id"],
        data_kind=fields["data_kind"],
        state="outbox",
        outbox=plan["outbox"],
        capabilities=fields["capabilities"],
        memory_reserve=fields["memory_reserve_bytes"],
        deployment={
            "record": "deployment.json",
            "wheel": wheel.name,
            "storage_marker": "storage.json",
            "device": device,
        },
        listen={
            "host": fields["address"],
            "port": fields["port"],
            "cert_file": "reader.pem",
            "key_file": "reader.key",
            "token_files": {fields["reader_identity"]: "reader.token"},
        },
        control={"origin": origin, "ca_file": "control-ca.pem", "token_file": "worker.token"},
    )
    for name in ("limits", "agent"):
        if name in plan:
            settings[name] = plan[name]
    save(worker / "worker.json", settings)
    if consumer:
        deployment.install_reader(consumer, decode((folder / "reader.json").read_bytes()))
    receipt.update(
        plan=fingerprint(plan),
        profile=fingerprint(fields),
        data_kind=fields["data_kind"],
        memory_total_bytes=fields["memory_total_bytes"],
        sustained_vcpu=fields["sustained_vcpu"],
        reader_installed=bool(consumer),
        auto_delete_on_vm_deletion=facts["disk_delete_on_instance_delete"],
        cloud_actions=0,
    )
    save(folder / "receipt.json", receipt)
    return receipt


def inventory(plan, cloud=None):
    """Read the preapproved running machine directly. Do not save unrelated instance metadata."""
    target = spot.target(plan["target"])
    require(target["data_kind"] == "recorded", "no cloud access for fixture plans")
    access = cloud if cloud is not None else spot.GCloud(target)
    require(access.cfg == target, "unexpected management target")
    zone = "--zone=" + target["zone"]
    machine = access._run("instances", "describe", target["instance"], zone)
    disk = access._run("disks", "describe", target["disk"], zone)
    facts = spot.observe(target, machine, disk, [])
    require(facts["status"] == "RUNNING", "worker must already be running")
    name = machine["machineType"].rsplit("/", 1)[-1]
    require(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", name), "invalid GCE machine type")
    details = access._run("machine-types", "describe", name, zone)
    return machine, disk, details


def main(argv=None):
    from .cli import Node

    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "certificate", "ca", "wheel", "output"):
        ap.add_argument("--" + name, type=Path, required=True)
    ap.add_argument(
        "--read-gcp", action="store_true", help="Read only the approved VM, PD and machine type via gcloud"
    )
    for name in ("instance", "disk", "machine-type"):
        ap.add_argument("--" + name, type=Path)
    ap.add_argument("--install-reader", metavar="CONSUMER_JSON", type=Path)
    args = ap.parse_args(argv)
    sources = (args.instance, args.disk, args.machine_type)
    if (args.read_gcp and any(sources)) or (not args.read_gcp and not all(sources)):
        ap.error("specify --read-gcp or all of --instance, --disk and --machine-type")
    plan = decode(args.plan.read_bytes())
    descriptions = inventory(plan) if args.read_gcp else [decode(p.read_bytes()) for p in sources]
    result = build(
        plan,
        *descriptions,
        args.certificate,
        args.ca,
        args.wheel,
        args.output,
        consumer=Node(args.install_reader) if args.install_reader else None,
    )
    print(wire(result).decode())


if __name__ == "__main__":
    main()
