"""Precompute D112 metadata without creating a reservation or a dispatch right.

Only a process-local handle reaches the writer. A sealed input or RPC cannot
provide its own feature values. Live query grants, reservations, policy,
published features, counters and witnesses remain in the writer transaction.
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
from threading import Lock
from weakref import WeakKeyDictionary

from . import coverage, native, potential, source_tree
from .common import decode, require, wire


class _Handle:
    __slots__ = ("__weakref__",)


@dataclass(frozen=True, slots=True)
class _Facts:
    prepared: tuple
    body: bytes
    span: tuple
    witness: tuple
    arm: tuple
    identity: str
    grant: tuple | None


# The page owns the only strong references to its handles. Retiring, aborting
# or discarding a page also retires its metadata, including rejected lines.
_local = WeakKeyDictionary()
_guard = Lock()


@lru_cache(maxsize=512)
def _initial_arm(leaf, signature):
    """Both keys are immutable. Only the initial, unobserved arm is shared."""
    return potential._arm_values(leaf, signature)


def project(prepared):
    """Compute only the single native, unsplit D112 admission case."""
    if type(prepared) is not tuple or len(prepared) != 10 or prepared[1] is not None:
        return None
    task = prepared[0]
    if (not native.is_native(task) or task["format"] != "periodical"
            or task["transport"] != "https" or task.get("recovery_of")
            or "lineage" in task or not prepared[5]):
        return None
    # The wire snapshot is private to this computation. Concurrent changes
    # cannot produce mixed metadata even if the original dict is later restored.
    body = wire(task)
    snapshot = decode(body)
    if snapshot["edition"].get("producer") != "d112":
        return None
    key = coverage.binding(snapshot)
    require(key == snapshot["task_id"], "changed D112 task identity")
    scope = snapshot["scope"]
    witness = wire(snapshot["edition"])
    signature = (snapshot["provider"], "@periodical", snapshot["parser_version"], 1)
    arm = _initial_arm(source_tree.classify(snapshot), signature)
    edition = snapshot["edition"]
    grant = (edition.get("query_attempt"), edition.get("query_url"), edition.get("query_sha256"))
    facts = _Facts(prepared, body, (key, key, scope["start"], scope["end"]),
                   (key, sha256(witness).hexdigest(), witness), arm, snapshot["object_identity"],
                   grant if grant[0] else None)
    handle = _Handle()
    with _guard:
        _local[handle] = facts
    return handle


def _lookup(handle, prepared):
    """For planning only. The writer must still revalidate the original body."""
    require(type(handle) is _Handle, "invalid publication projection")
    with _guard:
        facts = _local.get(handle)
    require(facts is not None and facts.prepared is prepared, "stale publication projection")
    return facts


def _resolve(handle, prepared):
    """Validate before any write, including for duplicate and superseded tasks."""
    facts = _lookup(handle, prepared)
    require(wire(prepared[0]) == facts.body, "stale publication projection")
    return facts


def _install(db, facts, publisher):
    """Mirror the native span and D112 edition witness for a newly inserted task."""
    db.execute("INSERT INTO source_spans VALUES(?,?,?,?)", facts.span)
    db.execute("INSERT OR IGNORE INTO source_witnesses VALUES(?,?,?)", facts.witness)
    if publisher and potential.enabled(db) != "off":
        key = facts.span[0]
        row = db.execute("SELECT provider,shape,version,network FROM published WHERE task=?", (key,)).fetchone()
        require(row and tuple(row) == facts.arm[3:7], "different publication signature")
        potential._place(db, key, facts.arm)
