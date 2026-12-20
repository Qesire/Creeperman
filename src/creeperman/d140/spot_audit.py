"""Read-only, cross-role evidence for one STOP recovery. No power operation or settlement."""

from __future__ import annotations

import argparse
import json
import time
import uuid
from pathlib import Path

from . import evidence, registry, spot
from .common import checked, decode, digest, fingerprint, integer, require, save, seconds, wire
from .portal import decode_identity, readonly

SCHEMA = "d140.stop-witness.v1"


def identity(db, name, expected):
    row = db.execute("SELECT value FROM identity WHERE name=?", (name,)).fetchone()
    require(row and row[0] == wire(expected), "wrong state directory")


def summary(manifest):
    return dict(
        payload=digest(manifest["payload_sha256"]),
        bytes=integer(manifest["compressed_bytes"], 1),
        attempt=manifest["attempt_id"],
        rows=integer(manifest["record_count"]),
        manifest=fingerprint(manifest),
    )


def cohort(before, after):
    require(
        before["schema"] == after["schema"] == SCHEMA
        and before["packets"]
        and before["prior"] is None
        and after["prior"] == fingerprint(before)
        and before["owner"] == after["owner"]
        and before["release"] == after["release"]
        and before["packets"] == after["packets"]
        and before["at"] < after["at"]
        and digest(before["boot"]) != digest(after["boot"]),
        "different cohort or same boot",
    )
    return before["owner"]


def sample(node, *, before=None, limit=1, clock=time.time):
    """Read only already reported, unacknowledged files from a validated persistent Outbox."""
    require(node.role == "worker" and node.release, "validated deployment required")
    record = decode(node.path(node.values["deployment"]["record"]).read_bytes())
    require(
        record["provisioning"] == "spot"
        and record["cloud"] == "gcp"
        and record["termination_action"] == "STOP"
        and node.release == record["release_sha256"]
        and node.kind == record["data_kind"],
        "unexpected worker",
    )
    owner = {k: record[k] for k in registry.BINDING}
    boot = fingerprint(str(uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip())))
    packets = {}
    with readonly(node.root / "outbox.sqlite") as db:
        identity(db, "outbox-v1", [owner["node_id"], node.kind])
        ids = (
            list(before["packets"])
            if before
            else [
                r[0]
                for r in db.execute(
                    "SELECT batch_id FROM files WHERE state='REPORTED' ORDER BY batch_id LIMIT ?",
                    (integer(limit, 1),),
                )
            ]
        )
        require(ids, "no pending packets to witness")
        for bid in ids:
            row = db.execute(
                "SELECT * FROM files WHERE batch_id=? AND state='REPORTED'", (digest(bid),)
            ).fetchone()
            require(row and row["receipt_id"] is None, "packet no longer awaiting receipt")
            manifest = decode(row["manifest"])
            packet = summary(manifest)
            require(
                manifest["node_id"] == row["node_id"] == owner["node_id"]
                and manifest["batch_id"] == bid
                and row["sha256"] == packet["payload"]
                and row["attempt_id"] == packet["attempt"]
                and row["bytes"] == packet["bytes"],
                "outbox manifest conflict",
            )
            checked(node.root / "published" / (bid + ".ndjson.zst"), packet["bytes"], packet["payload"])
            packets[bid] = packet
    result = dict(
        schema=SCHEMA,
        owner=owner,
        release=node.release,
        boot=boot,
        at=clock(),
        packets=packets,
        prior=fingerprint(before) if before else None,
    )
    if before:
        cohort(before, result)
    return result


def received(node, before, after):
    """Run on Windows before archival, separately verifying the full evidence behind each durable ACK."""
    owner = cohort(before, after)
    require(node.role == "consumer" and node.kind == owner["data_kind"], "wrong receiver")
    consumer = node.values["consumer_id"]
    receipts = {}
    with readonly(node.root / "inbox.sqlite") as db:
        identity(db, "inbox-v1", [consumer, node.kind])
        for bid, packet in before["packets"].items():
            row = db.execute(
                "SELECT * FROM incoming WHERE batch_id=? AND acked IS NOT NULL", (digest(bid),)
            ).fetchone()
            require(row and row["node_id"] == owner["node_id"], "not durably acknowledged")
            entry = decode(row["entry"])
            manifest = entry["manifest"]
            ack = decode(row["receipt"])
            local = decode((node.root / "receipts" / "received" / (bid + ".json")).read_bytes())
            path = node.root / "incoming" / (bid + ".ndjson.zst")
            require(
                local["receipt"] == ack
                and local["consumer_id"] == consumer
                and local["entry"] == entry
                and local["file"] == path.relative_to(node.root).as_posix()
                and manifest["batch_id"] == ack["batch_id"] == bid
                and ack["sha256"] == packet["payload"]
                and ack["node_id"] == manifest["node_id"] == owner["node_id"]
                and entry["task"]["data_kind"] == node.kind
                and summary(manifest) == packet
                and after["at"] <= ack["persisted_at"],
                "wrong or premature receipt",
            )
            evidence.verify(path, entry["task"], manifest, node.limits)
            receipts[bid] = fingerprint(ack)
    return dict(schema=SCHEMA, after=fingerprint(after), consumer=consumer, receipts=receipts)


def interval(target, start, end, earliest, latest):
    """Trusted cumulative component receipts, in micros. The interval can exceed the incident."""
    for meter in (start, end):
        require(meter["target"] == target and meter["currency"] == start["currency"], "wrong billing scope")
        spot.costs(meter["actual_micros"])
        digest(meter["evidence_sha256"])
    require(
        seconds(start["through"]) <= earliest <= latest <= seconds(end["through"])
        and start["evidence_sha256"] != end["evidence_sha256"],
        "incomplete cost interval",
    )
    change = {k: end["actual_micros"][k] - start["actual_micros"][k] for k in spot.COSTS}
    return dict(
        currency=start["currency"],
        start=start["through"],
        end=end["through"],
        components_micros=change,
        total_micros=spot.costs(change),
        receipts=[fingerprint(start), fingerprint(end)],
    )


def verify(node, before, after, delivery, target, stopped, running, disk, operations, *, meters=None):
    """Accept only the current STOP event and a later boot of that exact disk and instance."""
    owner = cohort(before, after)
    target = spot.target(target)
    consumer = node.values["frontier"]["consumer_id"]
    require(
        node.role == "frontier"
        and target["data_kind"] == node.kind == owner["data_kind"]
        and owner["cloud"] == "gcp"
        and owner["provisioning"] == "spot"
        and owner["termination_action"] == "STOP"
        and all(target[k] == owner[k] for k in ("node_id", "instance_id", "zone"))
        and target["disk_id"] == owner["storage_identity"],
        "wrong trial participant",
    )
    facts = spot.observe(target, stopped, disk, operations)
    require(
        facts["cause"] == "preempted"
        and facts["event"]
        and spot.observe(target, running, disk, [])["status"] == "RUNNING",
        "no confirmed STOP recovery",
    )
    incident = spot._instant(stopped["lastStopTimestamp"])
    reboot = spot._instant(running["lastStartTimestamp"])
    require(
        spot._instant(stopped["lastStartTimestamp"])
        <= seconds(before["at"])
        < incident
        < reboot
        <= seconds(after["at"])
        and (not running.get("lastStopTimestamp") or spot._instant(running["lastStopTimestamp"]) == incident),
        "cloud event does not bracket these boots",
    )
    require(
        delivery["schema"] == SCHEMA
        and delivery["after"] == fingerprint(after)
        and delivery["consumer"] == consumer
        and set(delivery["receipts"]) == set(before["packets"]),
        "unrelated receiver evidence",
    )
    latest = after["at"]
    earliest = before["at"]
    attempts = {}
    with readonly(node.root / "frontier.sqlite") as db:
        require(decode_identity(db) == [node.kind, consumer], "wrong authority")
        for at in (before["at"], after["at"]):
            reg = db.execute(
                """SELECT * FROM deployment_log WHERE node=? AND at<=?
                ORDER BY generation DESC LIMIT 1""",
                (owner["node_id"], at),
            ).fetchone()
            require(reg and reg["state"] in ("active", "draining"), "no live registration at observation")
            profile = decode(reg["record"])
            registry.validate(profile, node.kind, [before["release"]], at)
            require({k: profile[k] for k in registry.BINDING} == owner, "worker binding changed")
        for bid, packet in before["packets"].items():
            row = db.execute("SELECT * FROM batches WHERE batch_id=?", (digest(bid),)).fetchone()
            require(
                row
                and row["node_id"] == owner["node_id"]
                and row["state"] == "CLEANED"
                and row["lost"] is None
                and row["attempt_id"] == packet["attempt"]
                and row["sha256"] == packet["payload"]
                and summary(decode(row["manifest"])) == packet
                and row["reported"] <= before["at"] < after["at"] <= row["received"] <= row["cleaned"],
                "incomplete or changed delivery",
            )
            ack = decode(row["receipt"])
            require(
                ack["receipt_id"] == row["receipt_id"]
                and ack["batch_id"] == bid
                and ack["sha256"] == packet["payload"]
                and ack["node_id"] == owner["node_id"]
                and fingerprint(ack) == delivery["receipts"][bid],
                "receipt mismatch",
            )
            attempt = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (packet["attempt"],)).fetchone()
            require(
                attempt
                and attempt["reported"]
                and attempt["node_id"] == owner["node_id"]
                and attempt["task_id"] == row["task_id"],
                "unbound attempt",
            )
            attempts[packet["attempt"]] = attempt
            earliest = min(earliest, attempt["issued"])
            latest = max(latest, row["cleaned"])
    costs = interval(target, *meters, earliest, latest) if meters else None
    return dict(
        schema=SCHEMA,
        data_kind=node.kind,
        scope="sampled unacknowledged packets",
        state="witnessed" if costs else "billing_pending",
        owner_sha256=fingerprint(owner),
        release=before["release"],
        event_sha256=fingerprint(facts["event"]),
        incident=incident,
        reboot=reboot,
        packets=len(before["packets"]),
        bytes=sum(v["bytes"] for v in before["packets"].values()),
        observations=sum(v["rows"] for v in before["packets"].values()),
        attempts=len(attempts),
        unknown_attempts=sum(bool(a["unknown"]) for a in attempts.values()),
        delivery=fingerprint(delivery),
        cost_interval=costs,
        net_eed=None,
        cloud_actions=0,
    )


def main(argv=None):
    from .cli import Node

    ap = argparse.ArgumentParser(description=__doc__)
    subs = ap.add_subparsers(dest="action", required=True)
    for name in ("sample", "received", "verify"):
        sub = subs.add_parser(name)
        sub.add_argument("config", type=Path)
        sub.add_argument("output", type=Path)
        sub.add_argument("--before", type=Path, required=name != "sample")
        if name == "sample":
            sub.add_argument("--limit", type=int, default=1)
        else:
            sub.add_argument("--after", type=Path, required=True)
        if name == "verify":
            for key in ("delivery", "target", "stopped", "running", "disk", "operations"):
                sub.add_argument("--" + key, type=Path, required=True)
            sub.add_argument("--meters", type=Path, nargs=2, metavar=("START", "END"))
    args = ap.parse_args(argv)
    node = Node(args.config)
    before = decode(args.before.read_bytes()) if args.before else None
    if args.action == "sample":
        result = sample(node, before=before, limit=args.limit)
    else:
        after = decode(args.after.read_bytes())
        if args.action == "received":
            result = received(node, before, after)
        else:
            inputs = [
                decode(p.read_bytes())
                for p in (args.delivery, args.target, args.stopped, args.running, args.disk)
            ]
            ops = json.loads(args.operations.read_bytes())
            require(isinstance(ops, list), "expected zone operations")
            meters = [decode(p.read_bytes()) for p in args.meters] if args.meters else None
            result = verify(node, before, after, *inputs, ops, meters=meters)
    save(args.output, result)
    print(
        wire(
            dict(
                action=args.action,
                data_kind=node.kind,
                sha256=fingerprint(result),
                state=result.get("state", "saved"),
            )
        ).decode()
    )


if __name__ == "__main__":
    main()
