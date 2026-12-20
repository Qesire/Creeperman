"""Stable v1 CDXJ and v2 native acquisition, task and evidence identities."""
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
from . import native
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
    if native.is_native(task):
        identity.update(format=task["format"], schema=native.SCHEMA, action=task["action"],
                        options=task["options"])
        if "labels_sha256" in task:
            identity["labels_sha256"] = task["labels_sha256"]
    if "provenance" in task:
        identity["provenance"] = task["provenance"]
    if "recovery_of" in task:
        identity["recovery_of"] = digest(task["recovery_of"])
        if native.is_native(task):
            identity["recovery_input"] = task["recovery_input"]
    return fingerprint(identity)


def end_line(task):
    return task["scope"]["end"]


def validate_task(task, *, executing=False):
    if native.is_native(task):
        native.validate(task)
        require(not executing or native.compatible(task), "document parser version unavailable")
        if executing and native.adapter(task) == "text-re2":
            from ..parser_factory import text_qa
            parser = native.rule_context(task)
            text_qa.verify_binding(parser["text_rule"], parser["text_rule_release"], parser)
    else:
        require(set(task) - {"recovery_of", "provenance"} == {
            "source_id", "origin_family", "source_url", "format", "object_identity", "input", "parser_version",
            "scope", "capabilities", "provider", "contract", "data_kind", "transport", "durability", "task_id"},
            "invalid task fields")
        require(task["format"] == "cdxj" and task["capabilities"] == ["cdxj"]
                and task["parser_version"] == parser_version(), "unsupported CDXJ parser")
        _validate({**task, "schema": EXECUTION_SCHEMA})
        require(task["input"]["sha256"] == task["object_identity"], "object digest mismatch")
        require(set(task["input"]) == {"sha256", "bytes"}, "unexpected input fields")
        integer(task["input"]["bytes"])
        scope = task["scope"]
        require(set(scope) == {"kind", "start", "end"} and scope["kind"] == "lines", "invalid scope")
        start = integer(scope["start"], 1)
        if scope["end"] is not None:
            integer(scope["end"], start + 1)
    if "provenance" in task:
        require(isinstance(task["provenance"], dict) and set(task["provenance"]) <= {
            "candidate_id", "source_document_id", "source_locator", "record_locator", "query_scope"},
            "unsupported provenance")
    require(task["data_kind"] in KINDS and task["durability"] in DURABILITY, "invalid task policy")
    require(task["transport"] in ("https", "retained"), "unsupported acquisition")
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
    require(task_id(task) == task["task_id"], "task identity mismatch")
    require(len(wire(task)) <= 16384, "task too large")


def provenance(source):
    return {key: source[key] for key in ("candidate_id", "source_document_id", "source_locator",
            "record_locator", "query_scope") if source.get(key) is not None}


def admitted(source, *, provider, contract, data_kind, transport, start=1, end=None,
             durability="local-durable", source_db=None, periodical_pages=None, input_max_bytes=None,
             labels_sha256=None, approval_record=None):
    """Use existing admission at the operator/queue boundary, never worker-supplied URLs.

    Lines are one-based and end-exclusive. A null end means the verified object's EOF.
    source_db may be a read-only consistent snapshot for discovered candidates.
    """
    require(source.get("data_kind", data_kind) == data_kind
            and (data_kind != "recorded" or source.get("origin_family") != "synthetic_fixture"),
            "source data kind mismatch")
    if source.get("format") == "periodical":
        from .periodical import validate_source
        require(periodical_pages is not None, "supply a verified D112 page directory")
        require(source.keys() <= {"source_id", "source_url", "origin_family", "data_kind", "format",
                                  "edition", "input", "metadata"}, "unrecognized edition facts")
        validate_source({k: v for k, v in source.items() if k not in ("input", "metadata")},
                        data_kind, pages=periodical_pages)
        decision = {"action": "consume"}
    elif "parent_pdf" in source:
        from .pdf_ocr import derive
        require(contract == "light-ocr-v1" and transport == "https" and source_db is not None
                and approval_record is None, "missing PDF witness")
        expected, decision = derive(source_db, source["parent_pdf"], data_kind)
        require(wire(expected) == wire(source), "OCR derivative changed")
    elif "parent_carrier" in source:
        from .member_ranges import verify_parent
        require(contract == "member-range-v1" and transport == "https"
                and source_db is not None and approval_record is None, "missing carrier witness")
        decision = verify_parent(source, source_db, data_kind)
    elif approval_record is not None:
        from ..source_research_assets import historical_operation_disposition
        from .catalog import Approved
        require(isinstance(approval_record, Approved) and source.get("lineage")
                and approval_record.source == fingerprint(source), "catalog approval mismatch")
        require(historical_operation_disposition(source, source_db) is None, "historical source scope")
        decision = approval_record.decision
    else:
        if source.get("lineage"):
            from .catalog import verify
            require(source_db is not None, "missing Catalog witness")
            verify({k: v for k, v in source.items() if k != "input" or transport != "retained"}, source_db)
        decision = evaluate(source, source_db)
        require(decision["allowed"] and decision["action"] in ("consume", "inspect"),
                "original not admitted for full consumption: " + decision["reason"])
    # Fully pinned CDXJ submissions retain their original wire and scope identities.
    if (source["format"] != "cdxj" or not source.get("input") or decision["action"] == "inspect"
            or set(source.get("checksums") or {}) - {"sha256"}
            or any(source.get(key) for key in ("source_scope_probe", "etag", "acquisition_qualifiers", "lineage"))):
        require(start == 1 and end is None, "native operations require the complete object")
        task = native.admission(source, decision, provider=provider, contract=contract, data_kind=data_kind,
                                transport=transport, durability=durability, max_bytes=input_max_bytes,
                                labels_sha256=labels_sha256, provenance=provenance(source))
        task["task_id"] = task_id(task)
        validate_task(task, executing=True)
        return task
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
    if manifest["schema_version"] == native.SCHEMA:
        return fingerprint({k: v for k, v in manifest.items() if k != "batch_id"})
    return fingerprint({key: manifest[key] for key in (
        "task_id", "attempt_id", "subbatch_index", "payload_sha256")})


def header(task, node, attempt, index, start):
    return {"type": "header", "schema": SCHEMA, "task": task, "node_id": node,
            "attempt_id": attempt, "subbatch_index": index, "start": start}


def validate_manifest(manifest, task, limits):
    document = native.is_native(task)
    extra = {"binding", "record_start", "segment"} if document else set()
    require(set(manifest) == extra | {"batch_id", "task_id", "attempt_id", "node_id", "subbatch_index",
                              "payload_sha256", "compressed_bytes", "uncompressed_bytes",
                              "record_count", "schema_version", "coverage", "next_cursor"},
            "invalid manifest fields")
    require(manifest["task_id"] == task["task_id"] and
            manifest["schema_version"] == (native.SCHEMA if document else SCHEMA),
            "manifest task or schema mismatch")
    identifier(manifest["node_id"])
    identifier(manifest["attempt_id"])
    integer(manifest["subbatch_index"])
    digest(manifest["payload_sha256"])
    require(batch_id(manifest) == manifest["batch_id"], "batch identity mismatch")
    integer(manifest["compressed_bytes"], 1, limits.compressed)
    integer(manifest["uncompressed_bytes"], 1, limits.uncompressed)
    if document:
        return native.validate_segment(manifest, task, limits)
    count = integer(manifest["record_count"], 1, limits.records)
    start = integer(manifest["coverage"]["start"], task["scope"]["start"])
    end = integer(manifest["next_cursor"], start + 1)
    require(wire(manifest["coverage"]) == wire({"start": start, "end": end}) and end - start == count
            and (end_line(task) is None or end <= end_line(task)), "invalid batch coverage")


def confirmation(row):
    return {"node_id": row["node_id"], "batch_id": row["batch_id"],
            "sha256": row["sha256"], "receipt_id": row["receipt_id"]}
