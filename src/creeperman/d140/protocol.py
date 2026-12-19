"""Only explicitly admitted, versioned CDXJ originals enter the D140 pilot."""
from __future__ import annotations

import hashlib
from functools import lru_cache
from importlib import resources
from urllib.parse import unquote, urlsplit

from ..source_candidates import COMMON_CRAWL, common_source_url
from ..source_execution import SCHEMA as EXECUTION_SCHEMA
from ..source_execution import _validate
from ..source_network import public_url
from ..source_queue_relevance import evaluate
from .common import (
    DURABILITY,
    KINDS,
    SCHEMA,
    digest,
    fingerprint,
    identifier,
    integer,
    require,
    wire,
)


@lru_cache(maxsize=1)
def parser_version():
    # A PDF adapter or a different optional package set must not reopen CDXJ.
    root = resources.files("creeperman")
    return fingerprint({name: hashlib.sha256(root.joinpath(name).read_bytes().replace(
        b"\r\n", b"\n")).hexdigest() for name in ("core.py", "sources.py", "d140/cdxj.py")})


def task_id(task):
    # Schedules, budgets and storage location are not new historical scopes.
    identity = {key: task[key] for key in (
        "source_id", "origin_family", "source_url", "object_identity", "scope",
        "parser_version", "contract", "data_kind")}
    if "provenance" in task:
        identity["provenance"] = task["provenance"]
    if "recovery_of" in task:
        identity["recovery_of"] = digest(task["recovery_of"])
    return fingerprint(identity)


def end_line(task):
    return task["scope"]["end"]


def validate_task(task):
    require(set(task) - {"recovery_of", "provenance"} == {
        "source_id", "origin_family", "source_url", "format", "object_identity", "input", "parser_version",
        "scope", "capabilities", "provider", "contract", "data_kind", "transport", "durability", "task_id"},
        "invalid task fields")
    if "provenance" in task:
        require(isinstance(task["provenance"], dict) and set(task["provenance"]) <= {
            "candidate_id", "source_document_id", "source_locator", "record_locator", "query_scope"},
            "unsupported provenance")
    require(task["data_kind"] in KINDS and task["durability"] in DURABILITY, "invalid task policy")
    require(task["transport"] in ("https", "retained") and task["capabilities"] == ["cdxj"],
            "unsupported acquisition")
    require(task["format"] == "cdxj" and task["parser_version"] == parser_version(),
            "unsupported CDXJ parser")
    _validate({**task, "schema": EXECUTION_SCHEMA})
    require(task["input"]["sha256"] == task["object_identity"], "object digest mismatch")
    require(set(task["input"]) == {"sha256", "bytes"}, "unexpected input fields")
    integer(task["input"]["bytes"])
    url = task["source_url"]
    require(public_url(url) == url and (task["transport"] != "https" or url.startswith("https://")),
            "expected canonical public source URL")
    parsed = urlsplit(url)
    require(not COMMON_CRAWL.search(task["source_id"]) and not common_source_url(parsed),
            "Common Crawl source excluded")
    path = unquote(parsed.path)
    require(not set(path.split("/")).intersection((".", "..")) and "\\" not in path and "%" not in path,
            "ambiguous source path")
    for key in ("source_id", "origin_family", "contract"):
        value = task[key]
        require(isinstance(value, str) and value.strip() and len(value) <= 512, "missing source identity")
    identifier(task["provider"])
    scope = task["scope"]
    require(set(scope) == {"kind", "start", "end"} and scope["kind"] == "lines", "invalid scope")
    start = integer(scope["start"], 1)
    if scope["end"] is not None:
        integer(scope["end"], start + 1)
    require(task_id(task) == task["task_id"], "task identity mismatch")
    require(len(wire(task)) <= 16384, "task too large")


def provenance(source):
    return {key: source[key] for key in ("candidate_id", "source_document_id", "source_locator",
            "record_locator", "query_scope") if source.get(key) is not None}


def admitted(source, *, provider, contract, data_kind, transport, start=1, end=None,
             durability="local-durable", source_db=None):
    """Use existing admission at the operator/queue boundary, never worker-supplied URLs.

    Lines are one-based and end-exclusive. A null end means the verified object's EOF.
    source_db may be a read-only consistent snapshot for discovered candidates.
    """
    require(source.get("data_kind", data_kind) == data_kind
            and (data_kind != "recorded" or source.get("origin_family") != "synthetic_fixture"),
            "source data kind mismatch")
    decision = evaluate(source, source_db)
    require(decision["allowed"] and decision["action"] == "consume",
            "original not admitted for full consumption: " + decision["reason"])
    ref = source.get("input") or {}
    if source.get("expected_bytes") is not None:
        require(source["expected_bytes"] == ref.get("bytes"), "conflicting original length")
    checks = source.get("checksums") or {}
    require(checks.get("sha256", ref.get("sha256")) == ref.get("sha256"), "conflicting source digest")
    task = {key: source[key] for key in ("source_id", "origin_family", "source_url", "format")}
    task.update(object_identity=digest(ref.get("sha256")), input=ref, parser_version=parser_version(),
                scope={"kind": "lines", "start": start, "end": end}, capabilities=["cdxj"],
                provider=provider, contract=contract, data_kind=data_kind, transport=transport,
                durability=durability)
    if origin := provenance(source):
        task["provenance"] = origin
    task["task_id"] = task_id(task)
    validate_task(task)
    return task


def batch_id(manifest):
    return fingerprint({key: manifest[key] for key in (
        "task_id", "attempt_id", "subbatch_index", "payload_sha256")})


def header(task, node, attempt, index, start):
    return {"type": "header", "schema": SCHEMA, "task": task, "node_id": node,
            "attempt_id": attempt, "subbatch_index": index, "start": start}


def validate_manifest(manifest, task, limits):
    require(set(manifest) == {"batch_id", "task_id", "attempt_id", "node_id", "subbatch_index",
                              "payload_sha256", "compressed_bytes", "uncompressed_bytes",
                              "record_count", "schema_version", "coverage", "next_cursor"},
            "invalid manifest fields")
    require(manifest["task_id"] == task["task_id"] and manifest["schema_version"] == SCHEMA,
            "manifest task or schema mismatch")
    identifier(manifest["node_id"])
    identifier(manifest["attempt_id"])
    integer(manifest["subbatch_index"])
    digest(manifest["payload_sha256"])
    require(batch_id(manifest) == manifest["batch_id"], "batch identity mismatch")
    integer(manifest["compressed_bytes"], 1, limits.compressed)
    integer(manifest["uncompressed_bytes"], 1, limits.uncompressed)
    count = integer(manifest["record_count"], 1, limits.records)
    start = integer(manifest["coverage"]["start"], task["scope"]["start"])
    end = integer(manifest["next_cursor"], start + 1)
    require(wire(manifest["coverage"]) == wire({"start": start, "end": end}) and end - start == count
            and (end_line(task) is None or end <= end_line(task)), "invalid batch coverage")


def confirmation(row):
    return {"node_id": row["node_id"], "batch_id": row["batch_id"],
            "sha256": row["sha256"], "receipt_id": row["receipt_id"]}
