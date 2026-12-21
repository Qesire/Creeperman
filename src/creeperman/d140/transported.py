"""Windows review of authenticated D140 packets without claiming local custody of an original."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

from ..core import canonical
from ..source_execution import _fingerprint
from ..source_queue import SourceQueue
from . import native
from .common import Limits, decode, identifier, require, sync, wire
from .evidence import records
from .protocol import validate_manifest, validate_task

# A restored sidecar is independent of the current worker's transport settings.
_READ_LIMITS = Limits(compressed=2**31-1, uncompressed=2**31-1, line=2**31-1, records=2**31-1)


def location(node, ref):
    return {"worker": node, "path": "d140://" + node + "/sha256/" + ref["sha256"], **ref}


def review_task(source, m):
    binding = m["binding"]
    return {**native.execution_task(source, binding["input"], binding["url"]),
            "evidence_schema": native.SCHEMA, "d140": {"task": source, "manifest": m}}


def availability(m, receipt_id):
    return {"schema": "source-original-availability-v1", "state": "verified_remote",
            "basis": native.SCHEMA, "job": m["batch_id"], "packet_sha256": m["payload_sha256"],
            "receipt_id": identifier(receipt_id), "parser_result": m["segment"]}


def validate(task, parser, receipt, origin):
    """Check the original, transport and parser identities independently."""
    source, m = (task["d140"][k] for k in ("task", "manifest"))
    validate_task(source)
    validate_manifest(m, source, _READ_LIMITS)
    require(native.is_native(source) and wire(task) == wire(review_task(source, m))
            and wire(receipt) == wire(availability(m, receipt["receipt_id"]))
            and wire(origin) == wire(location(m["node_id"], m["binding"]["input"])),
            "invalid D140 custody proof")
    original, result = SourceQueue._validate_result_manifest(task, parser)
    require(original == m["binding"]["input"] and result == m["segment"]
            and parser["stats"]["records"] == m["record_count"], "wrong D140 parser segment")
    return m["record_start"]


@dataclass(frozen=True)
class Packet:
    """Process-local certificate issued only after exhausting the verified frame."""
    path: str
    identity: tuple
    consumer: str
    availability: dict
    location: dict

    def unchanged(self, path):
        return self.path == str(path.resolve()) and self.identity == _fingerprint(path.stat())

    def confirm(self, task, parser, path, consumer):
        require(self.consumer == consumer and self.unchanged(path), "D140 evidence changed")
        validate(task, parser, self.availability, self.location)


def stage(entry, file, destination, limits, receipt_path, consumer, *, rows=None, accounted=False):
    """Keep parser JSONL and native record ordinals byte-for-byte, including split documents."""
    source, m = entry["task"], entry["manifest"]
    delivery = decode(receipt_path.read_bytes())
    receipt = delivery["receipt"]
    require(delivery["consumer_id"] == consumer and delivery["entry"] == entry
            and receipt["batch_id"] == m["batch_id"] and receipt["node_id"] == m["node_id"]
            and receipt["sha256"] == m["payload_sha256"] and receipt["durability"] == source["durability"],
            "foreign D140 delivery")
    before = _fingerprint(file.stat())
    task = review_task(source, m)
    proof, hosts = {}, set()
    stats = {"records": 0, "observations": 0, "source_links": 0, "rejected": 0}
    names = {"observation": "observations", "rejection": "rejected", "source_link": "source_links"}
    with destination.open("wb") as output:
        for row in records(file, source, m, limits, proof=proof, accounted=accounted):
            if rows is not None:
                rows.append(row)
            stats["records"] += 1
            stats[names[row["record_type"]]] += 1
            if row["record_type"] == "observation":
                hosts.add(row["record"]["hostname"])
            output.write(canonical(row))
        sync(output)
    require(before == _fingerprint(file.stat()), "D140 packet changed during materialization")
    manifest = {**proof["parser"], "task_sha256": hashlib.sha256(canonical(task)).hexdigest(),
                "evidence_schema": native.SCHEMA, "result": m["segment"], "stats": stats,
                "unique_hosts": len(hosts)}
    if m["segment"] != m["binding"]["result"]:
        # Whole-document summaries remain in the immutable packet's proof.
        manifest.pop("reference_content", None)
        manifest.pop("observation_profile", None)
    packet = Packet(str(file.resolve()), before, consumer, availability(m, receipt["receipt_id"]),
                    location(m["node_id"], task["input"]))
    return task, manifest, packet
