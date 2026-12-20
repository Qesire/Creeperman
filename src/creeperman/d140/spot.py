"""Independent, fail-closed STOP recovery. No create/delete, cloud credential or portal API."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path

from ..locking import collector_lock
from .common import (
    KINDS,
    bind,
    database,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    require,
    seconds,
    wire,
)

COSTS = ("compute", "disk", "network", "recovery")
TARGET = ("project", "zone", "instance", "instance_id", "disk", "disk_id", "node_id", "data_kind")
PREEMPT = "compute.instances.preempted"
SHORTAGE = {"ZONE_RESOURCE_POOL_EXHAUSTED", "ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS"}
DDL = """
CREATE TABLE IF NOT EXISTS spot_meter(
 receipt TEXT PRIMARY KEY, through REAL UNIQUE, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS spot_start(
 seq INTEGER PRIMARY KEY, event TEXT NOT NULL, requested REAL NOT NULL, meter TEXT REFERENCES spot_meter,
 quote BLOB NOT NULL, reserve INTEGER NOT NULL, state TEXT NOT NULL, operation TEXT UNIQUE, retry_at REAL);
CREATE INDEX IF NOT EXISTS spot_event ON spot_start(event,seq);
"""


def _instant(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(dt.tzinfo is not None, "missing event timezone")
    return dt.timestamp()


def costs(values):
    require(isinstance(values, dict) and set(values) == set(COSTS), "incomplete cost components")
    return integer(sum(integer(n) for n in values.values()))


def target(cfg):
    for name in ("project", "zone", "instance", "disk"):
        require(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", cfg[name]), "invalid cloud resource name")
    for name in ("instance_id", "disk_id"):
        require(re.fullmatch("[0-9]+", cfg[name]), "numeric cloud identity required")
    identifier(cfg["node_id"])
    require(cfg["data_kind"] in KINDS, "missing accounting kind")
    return {k: cfg[k] for k in TARGET}


def policy(cfg):
    target(cfg)
    require(
        cfg["desired"] in ("running", "stopped") and type(cfg["allow_restart"]) is bool,
        "explicit desired state and approval required",
    )
    require(re.fullmatch("[A-Z]{3}", cfg["currency"]), "currency required")
    digest(cfg["release_sha256"])
    integer(cfg["limit_micros"])
    integer(cfg["retry_seconds"], 1)
    identifier(cfg["approved_by"])
    seconds(cfg["valid_until"])
    require(costs(cfg["reservation_micros"]) > 0, "no recovery reservation")
    return cfg


def receipt(db, cfg, meter, now):
    """Cumulative trusted billing receipt. A forecast can never be imported as realized EED or spend."""
    require(
        set(meter) == {"target", "currency", "through", "actual_micros", "evidence_sha256", "valid_until"}
        and target(cfg) == meter["target"]
        and meter["currency"] == cfg["currency"],
        "wrong billing scope",
    )
    digest(meter["evidence_sha256"])
    require(seconds(meter["through"]) <= now < seconds(meter["valid_until"]), "stale or future billing receipt")
    total = costs(meter["actual_micros"])
    latest = db.execute("SELECT * FROM spot_meter ORDER BY through DESC LIMIT 1").fetchone()
    key = fingerprint(meter)
    if latest:
        previous = decode(latest["value"])
        require(
            key == latest["receipt"]
            or (
                latest["through"] < meter["through"]
                and all(meter["actual_micros"][k] >= previous["actual_micros"][k] for k in COSTS)
            ),
            "superseded or conflicting costs",
        )
    db.execute("INSERT OR IGNORE INTO spot_meter VALUES(?,?,?)", (key, meter["through"], wire(meter)))
    # The quoted reserve covers the entire proposed run through the approval deadline.
    # Unsettled recovery requests remain charged even when the start result was lost.
    prior = db.execute(
        "SELECT coalesce(sum(reserve),0) FROM spot_start WHERE requested>=? OR state='unknown'",
        (meter["through"],),
    ).fetchone()[0]
    return {
        "actual_micros": total,
        "unsettled_micros": prior,
        "receipt": key,
        "headroom_micros": cfg["limit_micros"] - total - prior,
    }


def observe(cfg, instance, disk, operations):
    """Validate both immutable cloud IDs and distinguish the current stop from a historical preemption."""
    target(cfg)
    zone = "/projects/{project}/zones/{zone}".format(**cfg)
    instance_path = zone + "/instances/" + cfg["instance"]
    disk_path = zone + "/disks/" + cfg["disk"]
    scheduling = instance["scheduling"]
    require(
        instance["selfLink"].endswith(instance_path)
        and instance["id"] == cfg["instance_id"]
        and scheduling.get("provisioningModel") == "SPOT"
        and scheduling.get("instanceTerminationAction", "STOP") == "STOP",
        "not the approved STOP instance",
    )
    require(
        disk["selfLink"].endswith(disk_path) and disk["id"] == cfg["disk_id"] and disk["status"] == "READY",
        "persistent disk missing or replaced",
    )
    attached = [d for d in instance["disks"] if d.get("source") == disk["selfLink"]]
    require(
        len(attached) == 1 and attached[0]["type"] == "PERSISTENT" and attached[0]["mode"] == "READ_WRITE",
        "unconfirmed writable persistent disk",
    )
    result = {
        "status": instance["status"],
        "disk_delete_on_instance_delete": attached[0]["autoDelete"],
        "cause": "unknown",
        "event": None,
        "failed": [],
    }
    if instance["status"] != "TERMINATED":
        return result
    start = _instant(instance["lastStartTimestamp"])
    stop = _instant(instance["lastStopTimestamp"])
    require(stop >= start, "inconsistent instance lifecycle")
    rows = []
    for op in operations:
        if op.get("targetId") != cfg["instance_id"] or op.get("targetLink") != instance["selfLink"]:
            continue
        at = _instant(op["insertTime"])
        if at >= start:
            rows.append((at, op))
    for at, op in sorted(rows, key=lambda r: r[0], reverse=True):
        name = op["operationType"]
        if op["status"] != "DONE":
            return result
        if name in ("start", "compute.instances.start"):
            failures = op.get("error", {}).get("errors", [])
            if failures and all(e["code"] in SHORTAGE for e in failures):
                result["failed"].append(identifier(op["name"]))
                continue
            return result
        if name == PREEMPT and not op.get("error") and int(at) <= int(stop) <= int(_instant(op["endTime"])):
            result.update(cause="preempted", event=identifier(op["name"]))
        elif name in ("stop", "compute.instances.stop"):
            result.update(cause="intentional")
        return result
    return result


class GCloud:
    """Uses an already authenticated management host. No key material in deployment records."""

    def __init__(self, cfg):
        self.cfg = target(cfg)

    def _run(self, *args):
        proc = subprocess.run(
            ["gcloud", "compute", *args, "--project=" + self.cfg["project"], "--quiet", "--format=json"],
            capture_output=True,
            timeout=60,
            check=False,
        )
        require(proc.returncode == 0, "cloud command failed or unconfirmed")
        return json.loads(proc.stdout)

    def inspect(self):
        z = "--zone=" + self.cfg["zone"]
        machine = self._run("instances", "describe", self.cfg["instance"], z)
        disk = self._run("disks", "describe", self.cfg["disk"], z)
        ops = []
        if machine["status"] == "TERMINATED":
            ops = self._run(
                "operations",
                "list",
                "--zones=" + self.cfg["zone"],
                "--filter=targetId=" + self.cfg["instance_id"],
                "--sort-by=~insertTime",
            )
        return observe(self.cfg, machine, disk, ops)

    def start(self):
        data = self._run("instances", "start", self.cfg["instance"], "--zone=" + self.cfg["zone"], "--async")
        if isinstance(data, list):
            (data,) = data
        require(
            data["targetId"] == self.cfg["instance_id"]
            and data["operationType"] in ("start", "compute.instances.start"),
            "ambiguous start operation",
        )
        return identifier(data["name"])


def decide(db, cfg, facts, budget, now):
    """No paid operation from a stopped status alone, worker heartbeat or a portal request."""
    if cfg["desired"] != "running" or not cfg["allow_restart"]:
        return "operator_hold"
    if cfg["valid_until"] <= now:
        return "expired_approval"
    if facts["status"] != "TERMINATED":
        return "no_start"
    if facts["cause"] != "preempted" or not facts["event"]:
        return "unconfirmed_preemption"
    if budget["headroom_micros"] < costs(cfg["reservation_micros"]):
        return "budget_hold"
    prior = db.execute("SELECT * FROM spot_start WHERE event=? ORDER BY seq DESC", (facts["event"],)).fetchall()
    if any(row["state"] == "unknown" for row in prior):
        return "unknown_start"
    if set(facts["failed"]) != {r["operation"] for r in prior}:
        return "awaiting_cloud_confirmation"
    if prior and now < prior[0]["retry_at"]:
        return "capacity_backoff"
    return "eligible"


def reconcile(root, cfg, meter, cloud, *, execute=False, clock=time.time, verify=None):
    """One bounded management iteration. No cloud mutations unless explicitly approved twice."""
    policy(cfg)
    if isinstance(cloud, GCloud):
        require(cfg["data_kind"] == "recorded" and cloud.cfg == target(cfg), "no fixture cloud operations")
    if execute:
        require(verify is not None, "revalidate independent approval immediately before start")
    root = mkdir(root)
    with collector_lock(root / "manager"):
        facts = cloud.inspect()
        path = root / "spot.sqlite"
        with database(path, schema=DDL, write=True) as db:
            bind(db, "spot", [target(cfg), cfg["currency"]])
            now = clock()
            budget = receipt(db, cfg, meter, now)
            action = decide(db, cfg, facts, budget, now)
            result = dict(
                state=action,
                facts=facts,
                budget=budget,
                node_id=cfg["node_id"],
                at=now,
                currency=cfg["currency"],
                desired=cfg["desired"],
                approved_until=cfg["valid_until"],
            )
            if action != "eligible" or not execute:
                return result
            require(verify() and cloud.inspect() == facts, "approval or machine changed")
            now = clock()
            require(
                now < min(meter["valid_until"], cfg["valid_until"]) and verify(), "approval no longer current"
            )
            seq = db.execute(
                """INSERT INTO spot_start(event,requested,meter,quote,reserve,state,retry_at)
                     VALUES(?,?,?,?,?,'unknown',?)""",
                (
                    facts["event"],
                    now,
                    budget["receipt"],
                    wire(cfg),
                    costs(cfg["reservation_micros"]),
                    now + cfg["retry_seconds"],
                ),
            ).lastrowid
        # Commit before contacting the service. A crash here leaves an unknown, fully reserved attempt.
        operation = identifier(cloud.start())
        with database(path, write=True) as db:
            db.execute("UPDATE spot_start SET state='submitted', operation=? WHERE seq=?", (operation, seq))
        return {**result, "state": "submitted", "operation": operation}


def registered(frontier_config, cfg, now):
    """Check the live controller's generation and owner without exposing its worker tokens."""
    from . import registry
    from .portal import decode_identity, readonly

    path = Path(frontier_config).resolve()
    node = decode(path.read_bytes())
    require(node["role"] == "frontier" and node["data_kind"] == cfg["data_kind"], "different controller scope")
    with readonly(path.parent / node["state"] / "frontier.sqlite") as db:
        require(
            decode_identity(db) == [cfg["data_kind"], node["frontier"]["consumer_id"]], "controller mismatch"
        )
        row = db.execute("SELECT * FROM deployments WHERE node=?", (cfg["node_id"],)).fetchone()
        require(row and row["state"] == "active", "worker not enabled for recovery")
        record = decode(row["record"])
        registry.validate(record, cfg["data_kind"], node["frontier"]["elastic"]["releases"], now)
        require(
            record["provisioning"] == "spot"
            and record["cloud"] == "gcp"
            and record["expires_at"] >= cfg["valid_until"]
            and record["storage_identity"] == cfg["disk_id"]
            and all(record[k] == cfg[k] for k in ("node_id", "zone", "instance_id", "release_sha256")),
            "worker registration does not cover this recovery",
        )
        return row["generation"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path)
    parser.add_argument("approval", type=Path)
    parser.add_argument("billing", type=Path)
    parser.add_argument("--execute-approved", action="store_true")
    parser.add_argument("--frontier-config", type=Path, help="local live registry, required for a paid start")
    args = parser.parse_args(argv)

    def inputs():
        return decode(args.approval.read_bytes()), decode(args.billing.read_bytes())

    cfg, meter = inputs()
    require(not args.execute_approved or args.frontier_config, "paid recovery needs the live worker registry")
    generation = registered(args.frontier_config, cfg, time.time()) if args.frontier_config else None

    def verify():
        return inputs() == (cfg, meter) and registered(args.frontier_config, cfg, time.time()) == generation

    result = reconcile(args.state, cfg, meter, GCloud(cfg), execute=args.execute_approved, verify=verify)
    result["generation"] = generation
    print(wire(result).decode())


if __name__ == "__main__":
    main()
