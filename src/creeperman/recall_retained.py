"""Read an existing parser result without a second download or an eligibility decision.

Rows are provisional until the iterator has been exhausted. The caller should
stage each result in a transaction and roll it back on an exception, including
a late checksum/counter failure. Do not publish a partially consumed iterator.
The original content hash identifies the carrier. Only the retained parser
output is rehashed here.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re

_SCHEMA = "source-execution-result-v1"
_TYPES = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
_PROVENANCE = ("source_document_id", "source_locator", "record_locator")


def _manifest(value):
    # Worker checkpoints wrap the manifest alongside machine-local verification
    # data. The Hub keeps only the inner manifest in source_jobs.manifest.
    if isinstance(value, dict):
        value = value.get("manifest", value)
    if not isinstance(value, dict) or value.get("schema") != _SCHEMA:
        raise ValueError("invalid retained parser manifest")
    for key in ("input", "result"):
        ref = value.get(key)
        if (not isinstance(ref, dict) or type(ref.get("bytes")) is not int or ref["bytes"] < 0
                or not isinstance(ref.get("sha256"), str)
                or not re.fullmatch("[0-9a-f]{64}", ref["sha256"])):
            raise ValueError(f"invalid retained {key} reference")
    for name in ("source_url", "source_id", "origin_family"):
        if not isinstance(value.get(name), str) or not value[name]:
            raise ValueError(f"missing retained {name}")
    stats = value.get("stats")
    if (not isinstance(stats, dict) or set(stats) != {"records", *_TYPES.values()}
            or any(type(v) is not int or v < 0 for v in stats.values())
            or stats["records"] != sum(stats[k] for k in _TYPES.values())):
        raise ValueError("invalid retained result counters")
    return {**value, "result_sha256": value["result"]["sha256"],
            "result_bytes": value["result"]["bytes"]}


def read_manifest(job_dir):
    """Read a worker checkpoint. Payload validation occurs in iter_payload."""
    return _manifest(json.loads((Path(job_dir) / "result.manifest.json").read_bytes()))


def _identity(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


def iter_payload(path, manifest):
    """Yield unreviewed observations from one Hub or Worker file, in original order.

    Supply a decoded manifest dict. No supplied path from a receipt is followed.
    The logical location is (result_sha256, record_line). Every physical line
    participates in the digest, including link and rejection envelopes.
    """
    m = _manifest(manifest)
    path = Path(path)
    digest = hashlib.sha256()
    stats = dict.fromkeys(("records", *_TYPES.values()), 0)
    size = 0
    binding = {key: m.get(key) for key in _PROVENANCE}
    common = {"source_id": m["source_id"], "origin_family": m["origin_family"],
              "source_url": m["source_url"], "sha256": m["input"]["sha256"],
              "result_sha256": m["result_sha256"], "status": "unreviewed"}
    with path.open("rb", buffering=1024 * 1024) as stream:
        before = _identity(os.fstat(stream.fileno()))
        if before[2] != m["result_bytes"]:
            raise ValueError("retained result byte size mismatch")
        for line, raw in enumerate(stream, 1):
            digest.update(raw)
            size += len(raw)
            stats["records"] += 1
            row = json.loads(raw)
            if (not isinstance(row, dict) or type(row.get("record_line")) is not int
                    or row["record_line"] != line or row.get("input") != m["input"]
                    or row.get("source_url") != m["source_url"]
                    or not isinstance(row.get("record_type"), str) or row["record_type"] not in _TYPES
                    or not isinstance(row.get("record"), dict)
                    or any(row.get(key) != val for key, val in binding.items())):
                raise ValueError(f"invalid retained envelope at line {line}")
            kind = row["record_type"]
            stats[_TYPES[kind]] += 1
            if kind != "observation":
                continue
            r = row["record"]
            if (r.get("source_id") != m["source_id"] or r.get("origin_family") != m["origin_family"]
                    or not isinstance(r.get("hostname"), str) or not r["hostname"]):
                raise ValueError(f"invalid retained observation binding at line {line}")
            # Keep the raw year and source-page date separate. Neither a file
            # timestamp nor the publisher's year is a target observation.
            observed = r.get("observed_year")
            evidence = r.get("year_evidence_for_target")
            year = observed if (type(observed) is int and 1 <= observed <= 9999
                                and ("year_evidence_for_target" not in r or evidence is True)) else None
            yield {**common, "hostname": r["hostname"], "year": year,
                   "observed_year": observed, "source_observed_year": r.get("source_observed_year"),
                   "year_evidence_for_target": evidence, "url": r.get("original_url"),
                   "locator": r.get("locator") or row.get("record_locator") or f"record:{line}",
                   "record_line": line, "kind": r.get("kind"),
                   "role": r.get("reference_role") or r.get("graph_role") or r.get("kind"),
                   "date_semantics": r.get("date_semantics") or r.get("source_date_semantics")}
        if size != m["result_bytes"] or digest.hexdigest() != m["result_sha256"]:
            raise ValueError("retained result SHA-256 or byte size mismatch")
        if stats != m["stats"]:
            raise ValueError("retained result counters mismatch")
        if _identity(os.fstat(stream.fileno())) != before or _identity(path.stat()) != before:
            raise ValueError("retained result changed during reading")


def iter_retained(job_dir):
    """Read one worker jobs/<id> directory. Exhaust before committing output."""
    return iter_payload(Path(job_dir) / "result.jsonl", read_manifest(job_dir))
