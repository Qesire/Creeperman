"""Bounded, whole-object work. Acquisition claims are not receipts for bytes."""
from __future__ import annotations

import hashlib
from functools import cache
from importlib import resources
from urllib.parse import urlsplit

from ..source_execution import SCHEMA as EXECUTION_SCHEMA
from ..source_execution import _validate
from ..source_identity import acquisition_identity
from ..source_network import public_url
from .common import MIB, decode, digest, fingerprint, integer, require, wire

SCHEMA = "d140.evidence.v2"
OBJECT = {"kind": "object", "start": 1, "end": 2}
FORMATS = ("text", "html", "json-metadata", "tei", "cdx", "cdxj", "urls", "hosts", "periodical")
# Unbounded or seek-based sources need their own resumable native units.
MAX_OBJECT = 16 * MIB
MAX_INSPECT = 8 * MIB
MAX_OCR = 6 * MIB
OPTIONS = ("charset", "source_file_name", "declared_format", "catalog_file_role", "catalog_original_file",
           "source_record", "record_id", "doi", "version", "text_rule", "text_rule_release")
LABELS = "82b871f4045164f009b584ab365a8cd3cd753113eb07e4be935d2fd7609caa63"


def is_native(task):
    return task.get("evidence_schema") == SCHEMA


@cache
def version(fmt):
    """An unrelated optional parser installation does not reopen a scope."""
    require(fmt in FORMATS, "unsupported native parser")
    root = resources.files("creeperman")
    names = ["core.py", "source_execution.py", "source_formats.py", "d140/document.py"]
    if fmt == "periodical":
        names += ["d140/ocr.py"]
    elif fmt in ("text", "html", "json-metadata", "tei"):
        names += ["source_text.py", "source_csv.py", "source_document_metadata.py",
                  "parser_factory/text_rules.py"]
    else:
        names += ["sources.py", "d140/cdxj.py"]
    return fingerprint([SCHEMA, fmt, {k: hashlib.sha256(
        root.joinpath(k).read_bytes().replace(b"\r\n", b"\n")).hexdigest() for k in names}])


def versions(caps):
    from .protocol import parser_version
    values = {fmt: version(fmt) for fmt in sorted(set(caps) & set(FORMATS))}
    if "cdxj" in caps:
        values["cdxj-lines"] = parser_version()
    return values


def compatible(task):
    from .protocol import parser_version
    return task["parser_version"] == (version(task["format"]) if is_native(task) else parser_version())


def identity(task):
    """Different pages pointing at the same IA item are additional witnesses."""
    claim = task["acquisition"]
    if task["format"] == "periodical":
        return acquisition_identity(task["source_url"], None, {}, {"item": task["edition"]["id"]})
    return acquisition_identity(task["source_url"], task["input"]["bytes"], claim["checksums"],
                                claim["qualifiers"])


def validator(task):
    values = task["acquisition"]["qualifiers"]
    return values.get("etag") or values.get("scope_probe_etag")


def bound(task):
    if (size := task["input"]["bytes"]) is not None:
        return size
    return task["acquisition"]["limit"]


def scratch(task, limits):
    # A private, verified parser result is staged before any evidence is offered.
    writes_input = task["transport"] == "https" or task["format"] == "periodical"
    return limits.uncompressed + (bound(task) if writes_input else 0)


def admission(source, decision, *, contract, provider, data_kind, transport, durability, max_bytes,
              labels_sha256, provenance):
    fmt = source["format"]
    require(fmt in FORMATS, "unsupported D140 document format")
    action = decision["action"]
    prior = decision.get("historical_prior") if action == "inspect" else None
    supplied = source.get("input")
    if supplied is not None:
        require(isinstance(supplied, dict) and set(supplied) == {"sha256", "bytes"}, "invalid original reference")
        digest(supplied["sha256"])
        integer(supplied["bytes"])
    checks = dict(source.get("checksums") or {})
    if supplied:
        require(checks.setdefault("sha256", supplied["sha256"]) == supplied["sha256"],
                "conflicting SHA-256 declaration")
    size = source.get("expected_bytes")
    if supplied:
        require(size is None or size == supplied["bytes"], "conflicting byte declarations")
        size = supplied["bytes"]
    if size is not None:
        integer(size)
    qualifiers = dict(source.get("acquisition_qualifiers") or {})
    if source.get("version") is not None and not source.get("acquisition_key"):
        require(qualifiers.setdefault("version", source["version"]) == source["version"],
                "conflicting source versions")
    probe = source.get("source_scope_probe") or {}
    if etag := probe.get("etag") or source.get("etag"):
        require(probe.get("validator_url", source["source_url"]) == source["source_url"],
                "foreign source validator")
        field = "scope_probe_etag" if "scope_probe_etag" in qualifiers else "etag"
        require(qualifiers.setdefault(field, etag) == etag and source.get("etag", etag) == etag,
                "conflicting ETag declarations")
    limit = MAX_INSPECT if prior else MAX_OCR if fmt == "periodical" else MAX_OBJECT
    if max_bytes is not None:
        limit = min(limit, integer(max_bytes, 1))
    if size is not None:
        require(size <= limit, "document exceeds bounded acquisition")
        limit = max(1, size)
    claim = {"limit": limit, "checksums": checks, "qualifiers": qualifiers}
    task = {k: source[k] for k in ("source_id", "origin_family", "source_url", "format")}
    task.update(acquisition=claim, input={"sha256": checks.get("sha256"), "bytes": size},
                capabilities=[fmt], parser_version=version(fmt), scope=dict(OBJECT), contract=contract,
                evidence_schema=SCHEMA, action=action, data_kind=data_kind, provider=provider,
                transport=transport, durability=durability, options={k: source[k] for k in OPTIONS if k in source})
    if provenance:
        task["provenance"] = provenance
    if source.get("lineage"):
        task["lineage"] = source["lineage"]
    if fmt == "periodical":
        task["edition"] = source["edition"]
        task["labels_sha256"] = digest(labels_sha256 or LABELS)
        if transport == "retained":
            task["metadata"] = source["metadata"]
    if prior:
        # Use the re-evaluated discovery fact, never a user-supplied inspection flag.
        task["inspection_prior"] = {k: prior[k] for k in
            ("kind", "source_url", "historical_basis", "carrier_publication_year") if k in prior}
        task["inspection_prior"]["witness_sha256"] = decision.get("prior_sha256", fingerprint(prior))
    task["object_identity"] = identity(task)
    return task


def validate(task):
    expected = {"source_id", "origin_family", "source_url", "format", "acquisition", "object_identity",
                "input", "capabilities", "parser_version", "scope", "contract", "evidence_schema",
                "action", "data_kind", "provider", "transport", "durability", "task_id", "options"}
    fmt = task["format"]
    require(fmt in FORMATS and task["capabilities"] == [fmt] and wire(task["scope"]) == wire(OBJECT),
            "invalid native operation")
    digest(task["parser_version"])
    require(isinstance(task["options"], dict) and task["options"].keys() <= set(OPTIONS),
            "unsupported parser options")
    if "lineage" in task:
        lineage = task["lineage"]
        require(isinstance(lineage, dict) and len(wire(lineage)) <= 2048 and lineage["producer"] == "catalog"
                and lineage["action"] == task["action"] and fmt != "periodical", "invalid discovery lineage")
        candidate = digest(task["provenance"]["candidate_id"])
        require(task["source_id"] == "candidate:" + candidate and task["provenance"]["source_locator"]
                and lineage["parent"] and lineage["resource_id"], "incomplete discovery witness")
        integer(lineage["witness_count"], 1)
        for key in ("source_sha256", "semantics_sha256", "witnesses_sha256"):
            digest(lineage[key])
        if "metadata_url" not in lineage:
            digest(lineage["witness_sha256"])
    maximum = MAX_OBJECT
    if fmt == "periodical":
        from .periodical import validate_source
        expected.update(("edition", "labels_sha256"))
        validate_source({k: task[k] for k in ("source_id", "origin_family", "source_url", "format",
                                              "data_kind", "edition")}, task["data_kind"])
        digest(task["labels_sha256"])
        require(task["action"] == "consume", "invalid edition action")
        maximum = MAX_OCR
        if task["transport"] == "retained":
            expected.add("metadata")
            reference(task["metadata"], 2 * MIB)
    else:
        _validate({**task, "schema": EXECUTION_SCHEMA, "input": None}, require_input=False)
    if task["action"] == "inspect":
        expected.add("inspection_prior")
        prior = task["inspection_prior"]
        require(prior["kind"] == "retained_historical_original" and
                prior["source_url"] == task["source_url"], "inspection witness mismatch")
        digest(prior["witness_sha256"])
        maximum = MAX_INSPECT
    else:
        require(task["action"] == "consume", "invalid document action")
    if "recovery_of" in task:
        expected.add("recovery_input")
        reference(task["recovery_input"], maximum)
    require(set(task) - {"recovery_of", "provenance", "lineage"} == expected, "invalid document fields")
    claim = task["acquisition"]
    require(set(claim) == {"limit", "checksums", "qualifiers"} and isinstance(claim["qualifiers"], dict),
            "invalid acquisition claims")
    limit = integer(claim["limit"], 1, maximum)
    ref = task["input"]
    require(set(ref) == {"sha256", "bytes"} and ref["sha256"] == claim["checksums"].get("sha256"),
            "invalid claimed input")
    acquisition_identity(task["source_url"], ref["bytes"], claim["checksums"], claim["qualifiers"])
    if ref["bytes"] is not None:
        integer(ref["bytes"], 0, limit)
    if task["transport"] == "retained":
        reference(ref, limit)
        require(validator(task) is None, "an HTTP validator requires a verified acquisition")
    for key in ("etag", "scope_probe_etag"):
        if key not in claim["qualifiers"]:
            continue
        tag = claim["qualifiers"][key]
        require(tag == validator(task), "conflicting ETag declarations")
        require(isinstance(tag, str) and len(tag) >= 2 and tag.startswith('"') and tag.endswith('"')
                and all(32 < ord(ch) < 127 and ch != '"' for ch in tag[1:-1]), "expected strong ETag")
    require(task["object_identity"] == identity(task), "incorrect acquisition identity")


def reference(value, maximum):
    require(set(value) == {"sha256", "bytes"}, "invalid content reference")
    digest(value["sha256"])
    integer(value["bytes"], 0, maximum)
    return value


def execution_task(task, ref, url):
    """Only the explicitly admitted subset reaches the production parser."""
    return {"schema": EXECUTION_SCHEMA, "input": ref, "source_id": task["source_id"],
            "origin_family": task["origin_family"], "source_url": url, "data_kind": task["data_kind"],
            "format": "text" if task["format"] == "periodical" else task["format"],
            **task.get("provenance", {}), **task["options"]}


def validate_binding(task, binding):
    """Validate the worker's verification receipt, including every promised digest."""
    require(set(binding) == {"input", "checksums", "url", "etag", "proof", "result", "records", "inspection"},
            "invalid content binding")
    claim = task["acquisition"]
    content = reference(binding["input"], claim["limit"])
    require(task.get("recovery_input", content) == content, "recovery requires identical content")
    digest(binding["proof"])
    reference(binding["result"], 2**63-1)
    integer(binding["records"])
    require(task["input"]["bytes"] in (None, content["bytes"]), "wrong input length")
    require(binding["checksums"].get("sha256") == content["sha256"]
            and all(binding["checksums"].get(k) == v for k, v in claim["checksums"].items()),
            "verified content differs from acquisition claims")
    acquisition_identity(binding["url"], content["bytes"], binding["checksums"], {})
    require(binding["etag"] == validator(task), "incorrect validator")
    if task["format"] == "periodical":
        url = binding["url"]
        parts = urlsplit(url)
        require(public_url(url) == url and url.startswith("https://archive.org/download/" + task["edition"]["id"] + "/")
                and not parts.query and parts.path.endswith("_djvu.txt") and len(parts.path.split("/")) == 4
                and "sha1" in binding["checksums"], "invalid IA OCR binding")
    else:
        require(binding["url"] == task["source_url"], "unexpected content URL")
    states = ("scope_observed", "complete_without_scope") if task["action"] == "inspect" else (None,)
    require(binding["inspection"] in states, "invalid inspection state")


def validate_segment(manifest, task, limits):
    """A closed segment proves output rows, only the final one advances the input."""
    binding = manifest["binding"]
    validate_binding(task, binding)
    count = integer(manifest["record_count"], 0 if not binding["records"] else 1, limits.records)
    start = integer(manifest["record_start"], 1)
    stop = start + count
    require(stop <= binding["records"] + 1 and (start == 1) == (manifest["subbatch_index"] == 0),
            "invalid native record sequence")
    ref = reference(manifest["segment"], manifest["uncompressed_bytes"])
    require(bool(ref["bytes"]) == bool(count), "invalid native result length")
    complete = stop == binding["records"] + 1
    if start == 1 and complete:
        require(ref == binding["result"], "single frame does not match parser result")
    end = 2 if complete else 1
    require(wire(manifest["coverage"]) == wire({"start": 1, "end": end})
            and integer(manifest["next_cursor"]) == end, "invalid document coverage")


def validate_sequence(manifests):
    """The complete parser output and all its manifests publish together."""
    require(manifests, "missing native coverage receipt")
    binding = manifests[0]["binding"]
    cursor = size = 0
    for index, m in enumerate(manifests):
        require(all(m[k] == manifests[0][k] for k in ("attempt_id", "task_id", "node_id", "binding"))
                and m["subbatch_index"] == index and m["record_start"] == cursor + 1,
                "noncontiguous native output")
        cursor += m["record_count"]
        size += m["segment"]["bytes"]
    require(cursor == binding["records"] and size == binding["result"]["bytes"]
            and manifests[-1]["next_cursor"] == 2 and all(m["next_cursor"] == 1 for m in manifests[:-1]),
            "incomplete native receipt")
    return binding


def validate_group(manifests, cost):
    binding = validate_sequence(manifests)
    require(cost.get("input_verified_bytes") == binding["input"]["bytes"]
            and not cost["unknown"], "incomplete native receipt")
    return binding


DDL = """
CREATE TABLE IF NOT EXISTS document_receipts(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts,task_id TEXT NOT NULL REFERENCES tasks,
 content TEXT NOT NULL,bytes INTEGER NOT NULL, binding BLOB NOT NULL);
CREATE INDEX IF NOT EXISTS document_binding ON document_receipts(task_id,content);
CREATE INDEX IF NOT EXISTS catalog_acquisition ON tasks(json_extract(description,'$.object_identity'))
 WHERE json_extract(description,'$.lineage.producer')='catalog' AND recovery_of IS NULL;
CREATE TABLE IF NOT EXISTS source_witnesses(
 task_id TEXT REFERENCES tasks,witness TEXT,body BLOB NOT NULL,PRIMARY KEY(task_id,witness)) WITHOUT ROWID;
"""


def witness(db, task, *, owner=None):
    body = task.get("edition")
    if "lineage" in task:
        body = {**task["lineage"], "source_locator": task["provenance"]["source_locator"]}
    if body:
        db.execute("INSERT OR IGNORE INTO source_witnesses VALUES(?,?,?)",
                   (owner or task["task_id"], fingerprint(body), wire(body)))


def catalog_reservation(db, task):
    """Do not reissue an identical file after a different parent witnessed it.

    The original task ID and result retain the first exact locator. An
    additional locator is a separate witness, never a rewritten receipt.
    """
    if "lineage" not in task or task.get("recovery_of"):
        return None
    for row in db.execute("""SELECT * FROM tasks WHERE json_extract(description,'$.lineage.producer')='catalog'
            AND recovery_of IS NULL AND json_extract(description,'$.object_identity')=?
            ORDER BY enqueued,task_id""", (task["object_identity"],)):
        if same_work(decode(row["description"]), task):
            return row
    return None


def same_work(left, right):
    # Discovery location can vary across requests, but never silently change a
    # declaration, adapter, access boundary or durability commitment.
    def immutable(t):
        result = {k: v for k, v in t.items() if k not in ("lineage", "edition")}
        if "lineage" in t:
            result.pop("task_id")
            result["provenance"] = {k: v for k, v in t["provenance"].items() if k != "source_locator"}
        return result
    return wire(immutable(left)) == wire(immutable(right))
