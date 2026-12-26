"""Working-set reservations and last worker observations. Not part of an evidence identity."""

from __future__ import annotations

import os
from pathlib import Path

from .common import decode, fingerprint, integer, require, wire

DDL = """
CREATE TABLE IF NOT EXISTS working_sets(
 task_id TEXT PRIMARY KEY REFERENCES tasks, bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS worker_status(
 node TEXT PRIMARY KEY, seen REAL NOT NULL, phase TEXT NOT NULL, ram INTEGER, reserve INTEGER NOT NULL,
 usable INTEGER NOT NULL, used INTEGER, reserved INTEGER, outbox INTEGER, scratch INTEGER, volume INTEGER,
 soft INTEGER, release TEXT);
CREATE TABLE IF NOT EXISTS pool_inflight(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts ON DELETE CASCADE, bytes INTEGER NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS outstanding_worker ON attempts(node_id,expires) WHERE reported IS NULL;
"""


def available(initial, *, cgroup=Path("/sys/fs/cgroup"), membership=Path("/proc/self/cgroup")):
    """A service can be in a nested systemd slice with a tighter limit than the host."""
    limits = [] if initial is None else [integer(initial)]
    if os.name != "nt" or cgroup != Path("/sys/fs/cgroup"):
        try:
            groups = membership.read_text().splitlines()
        except OSError:
            groups = []
        for group in groups:
            if not group.startswith("0::/"):
                continue
            rel = Path(group[4:])
            if rel.is_absolute() or ".." in rel.parts:
                continue
            path = cgroup / rel
            while True:
                try:
                    total = (path / "memory.max").read_text().strip()
                    if total != "max":
                        limits.append(max(0, int(total) - int((path / "memory.current").read_text())))
                except (OSError, ValueError):
                    pass
                if path == cgroup:
                    break
                path = path.parent
    return min(limits) if limits else None


def demand(config, task, explicit=0):
    floors = config.get("memory_bytes", {})
    return max(integer(explicit), floors.get(task["format"], 0), floors.get(task.get("contract"), 0))


def reserve(db, task_id, amount):
    if amount:
        db.execute(
            """INSERT INTO working_sets VALUES(?,?) ON CONFLICT(task_id)
                    DO UPDATE SET bytes=max(bytes,excluded.bytes)""",
            (task_id, amount),
        )


def initialize(db, config):
    # Only raise known budgets on deployment. No task or original identity changes.
    if not config.get("memory_bytes"):
        return
    key = "working-set-rules"
    code = wire(fingerprint(config["memory_bytes"]))
    if db.execute("SELECT 1 FROM identity WHERE name=? AND value=?", (key, code)).fetchone():
        return
    for row in db.execute(
        "SELECT task_id,description FROM tasks WHERE state IN ('READY','DEFERRED','BLOCKED','LEASED')"
    ):
        reserve(db, row["task_id"], demand(config, decode(row["description"])))
    db.execute("INSERT OR REPLACE INTO identity VALUES(?,?)", (key, code))


def denied(frontier, profile):
    region = (profile or {}).get("region")
    return sorted(
        k for k, regions in frontier.elastic.get("provider_regions", {}).items() if region not in regions
    )


def margin(body, profile):
    return max(integer(body.get("memory_reserve_bytes", 0)), (profile or {}).get("memory_reserve_bytes", 0))


def observe(db, node, body, now, profile, fallback, *, shared=0, reserved=None):
    forbidden = {
        "region",
        "cloud",
        "zone",
        "provisioning",
        "storage_identity",
        "instance_id",
        "reader_identity",
        "pull_base_url",
        "address",
        "memory_total_bytes",
        "reader_url",
        "termination_action",
        "sustained_vcpu",
    }
    require(forbidden.isdisjoint(body), "deployment attributes cannot be set by a claim")
    telemetry = body.get("telemetry", {})
    require(
        isinstance(telemetry, dict)
        and telemetry.keys()
        <= {"phase", "outbox_used_bytes", "outbox_reserved_bytes", "release_sha256", "network_timing"},
        "invalid worker telemetry",
    )
    phase = telemetry.get("phase", "idle" if body["limit"] else "paused")
    require(phase in ("idle", "busy", "paused", "memory_pressure", "outbox_pressure"), "invalid worker phase")
    require(type(telemetry.get("network_timing", False)) is bool, "invalid timing capability")
    info = profile or {}
    pin = telemetry.get("release_sha256")
    if pin is not None:
        from .common import digest

        digest(pin)
    if info.get("release_sha256") and body["limit"]:
        require(pin == info["release_sha256"], "worker release mismatch")
    ram = body.get("memory_available_bytes")
    reserve = margin(body, profile)
    if ram is not None:
        ram = min(integer(ram), info.get("memory_total_bytes", ram))
    outstanding = reserved[0] if reserved is not None else db.execute(
        """SELECT coalesce(sum(coalesce(p.bytes,m.bytes,?)),0) FROM attempts a JOIN tasks t ON
        t.task_id=a.task_id AND t.attempt_id=a.attempt_id LEFT JOIN working_sets m ON m.task_id=t.task_id
        LEFT JOIN pool_inflight p ON p.attempt_id=a.attempt_id
        WHERE a.node_id=? AND a.reported IS NULL AND t.state='LEASED' AND t.lease_until>?""",
        (fallback, node, now),
    ).fetchone()[0]
    if reserved is not None and (outstanding or reserved[1]) and phase == "idle":
        phase = "busy"
    usable = max(0, (ram or 0) - reserve - outstanding - shared)
    sizes = [
        integer(body.get(k, 0))
        for k in (
            "available_outbox_bytes",
            "available_scratch_bytes",
            "available_volume_bytes",
            "soft_remaining_bytes",
        )
    ]
    usage = [
        integer(telemetry[k]) if k in telemetry else None
        for k in ("outbox_used_bytes", "outbox_reserved_bytes")
    ]
    if reserved is not None and reserved[1]:
        # A paused, draining or memory-limited slot can exit before dispatch.
        # Publish the net room even then, without granting any more work.
        from .streaming import balance
        sizes = [max(0, n) for n in balance(*sizes, *reserved[1:]).values()]
        usage[1] = (usage[1] or 0) + reserved[1]
    db.execute(
        "INSERT OR REPLACE INTO worker_status VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (node, now, phase, ram, reserve + shared, usable, *usage, *sizes, pin),
    )
    return usable, reserve
