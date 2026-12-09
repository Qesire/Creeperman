"""Conservative difference over exact file members in retained catalogs."""

import hashlib
import json
import re
import stat

from .core import canonical
from .source_equivalence import parser_code

SCHEMA = "source-inventory-member-coverage-v1"
# These adapters consume one complete input through EOF with no member selectors
# or optional format dependencies. Containers need their own member receipts.
WHOLE_INPUT_FORMATS = frozenset(("urls", "cdx", "cdxj"))
_LOCATOR_METADATA = frozenset(("schema", "acquisition", "acquisition_key", "input",
                              "priority", "source_document_id", "witness", "metadata_witness",
                              "source_relevance_witnesses", "inspection_prior"))

# Read the exact expression-index range in rowid order, then check at most this
# many receipts. An unusually crowded range falls back to ordinary admission.
_SHORTLIST_SIZE = 32
_COVERAGE_SQL = """
WITH shortlist AS MATERIALIZED (
    SELECT id,task,manifest,result_sha,state
    FROM source_jobs INDEXED BY source_jobs_content
    WHERE json_extract(task,'$.source_url')=? AND json_extract(task,'$.format')=?
    AND coalesce(json_extract(task,'$.input.sha256'),json_extract(manifest,'$.input.sha256'))=?
    ORDER BY rowid LIMIT ?
)
SELECT j.id,j.task,j.manifest,j.result_sha FROM shortlist j
CROSS JOIN source_deliveries d ON d.job=j.id AND d.result_delivery='full'
WHERE j.state='parsed'
"""


def _scope(task):
    scope = {key: value for key, value in task.items() if key not in _LOCATOR_METADATA}
    qualifiers = scope.get("acquisition_qualifiers", {})
    if isinstance(qualifiers, dict):
        scope["acquisition_qualifiers"] = {key: value for key, value in qualifiers.items() if key != "metadata_mtime"}
    semantics = scope.get("source_semantics")
    if isinstance(semantics, dict) and isinstance(semantics.get("witnesses"), list):
        distinct = sorted({canonical(witness) for witness in semantics["witnesses"]})
        scope["source_semantics"] = {**semantics, "witnesses": [json.loads(value) for value in distinct]}
    return scope


def covered_member(db, task, result_path):
    """Find a committed exact scope without reading the original or its result."""
    checksums = task.get("checksums", {})
    sha, size = checksums.get("sha256"), task.get("expected_bytes")
    if (task["format"] not in WHOLE_INPUT_FORMATS or not task.get("candidate_id")
            or task.get("operation_id") or not task.get("metadata_witness")
            or not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{64}", sha)
            or type(size) is not int or size < 0):
        return None
    original = {"sha256": sha, "bytes": size}
    scope = _scope(task)
    code = parser_code()
    for row in db.execute(_COVERAGE_SQL, (task["source_url"], task["format"], sha, _SHORTLIST_SIZE)):
        if not row["manifest"]:
            continue
        consumed, manifest = json.loads(row["task"]), json.loads(row["manifest"])
        if not isinstance(manifest, dict) or _scope(consumed) != scope or manifest.get("input") != original:
            continue
        stats = manifest.get("stats")
        if manifest.get("parser_code") != code or not isinstance(stats, dict) or stats.get("rejected") != 0:
            continue
        bound = {**consumed, "schema": "source-execution-v1", "input": original}
        if manifest.get("task_sha256") != hashlib.sha256(canonical(bound)).hexdigest():
            continue
        result = manifest.get("result")
        if not isinstance(result, dict) or result.get("sha256") != row["result_sha"]:
            continue
        try:
            stored = result_path(row["result_sha"]).lstat()
        except (OSError, ValueError, TypeError):
            continue
        if not stat.S_ISREG(stored.st_mode) or stored.st_size != result.get("bytes"):
            continue
        return {"schema": SCHEMA, "job": row["id"], "input": original, "parser_result": result,
                "parser_code": code, "scope_sha256": hashlib.sha256(canonical(scope)).hexdigest()}
    return None
