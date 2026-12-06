"""Exact, adjudicated reprocessing operations; completed jobs remain immutable.

The Harley Hahn ISO's zero-output parser never reached DATA.Z/HARLNET.MVB.
The measured member chain and edition are recorded in
audit/engineering/directory_parser_adjudication_20261206.json. This is one
source-specific capability upgrade, not a request to redownload all results
when parser code changes. Queue identity makes the named operation idempotent.
"""
from __future__ import annotations

import json
import re


HARLEY_URL = "https://archive.org/download/yellow-pages-1997/YellowPages1997.iso"
HARLEY_BYTES = 41598976
HARLEY_SHA1 = "e4daaf4efe1812ca66dc3dcdfc68da8ef692984f"
OPERATION_ID = "harley-hahn-1997-installshield-v1"


def _unread_payload(queue, manifest):
    metadata = manifest.get("media_metadata") or {}
    formats = metadata.get("parsed_member_formats")
    if isinstance(formats, dict):
        if formats.get("installshield-v3"):
            return None
        return {"basis": "completed_member_formats_lacked_installshield_v3",
                "previous_member_formats": formats,
                "previous_member_outcomes": metadata.get("member_parse_outcomes")}
    reference = manifest.get("result") or {}
    sha256 = reference.get("sha256")
    if isinstance(sha256, str) and re.fullmatch(r"[0-9a-f]{64}", sha256):
        path = queue.result_path(sha256)
        try:
            with path.open("rb") as source:
                for line in source:
                    item = json.loads(line)
                    record = item.get("record") or {}
                    if (record.get("reason") == "unsupported_iso_member_format"
                            and (record.get("media_member") or {}).get("member_path") == "/DATA.Z;1"):
                        return {"basis": "retained_unsupported_iso_member", "member_path": "/DATA.Z;1",
                                "previous_parser_result": reference}
        except (FileNotFoundError, ValueError):
            pass
    # This exact historical completion was also independently reported as
    # 112 rejections and no observations. A review-only delivery may leave its
    # parser on the worker; that is not a new manual approval dependency.
    stats = manifest.get("stats") or {}
    if stats.get("records") == stats.get("rejected") == 112:
        return {"basis": "adjudicated_exact_source_zero_output_receipt",
                "previous_rejections": 112, "member_path": "/DATA.Z;1"}
    return None


def pending(queue):
    """Return new descriptors from the one indexed exact-URL history only."""
    if queue.db.execute("""SELECT 1 FROM source_jobs WHERE json_extract(task,'$.source_url')=?
            AND json_extract(task,'$.operation_id')=? LIMIT 1""", (HARLEY_URL, OPERATION_ID)).fetchone():
        return []
    rows = queue.db.execute("""SELECT id,task,manifest FROM source_jobs
        WHERE json_extract(task,'$.source_url')=? AND json_extract(task,'$.format')='iso9660'
          AND state='parsed' AND manifest IS NOT NULL ORDER BY id""", (HARLEY_URL,))
    result = []
    for row in rows:
        task, manifest = json.loads(row["task"]), json.loads(row["manifest"])
        if task.get("operation_id") or (task.get("checksums") or {}).get("sha1") != HARLEY_SHA1:
            continue
        original, stats = manifest.get("input") or {}, manifest.get("stats") or {}
        if (original.get("bytes") != HARLEY_BYTES or type(stats.get("observations")) is not int
                or stats["observations"] != 0
                or not re.fullmatch(r"[0-9a-f]{64}", str(original.get("sha256", "")))
                or task.get("expected_bytes", HARLEY_BYTES) not in (None, HARLEY_BYTES)
                or (task.get("input") or {}).get("bytes", HARLEY_BYTES) != HARLEY_BYTES):
            continue
        evidence = _unread_payload(queue, manifest)
        if evidence is None:
            continue
        result.append({**task, "input": original, "operation_id": OPERATION_ID,
            "previous_job_id": row["id"], "expected_bytes": HARLEY_BYTES,
            "required_formats": sorted(set(task.get("required_formats") or ()) | {"installshield-v3", "winhelp"}),
            "parser_upgrade": {"id": OPERATION_ID, "previous_job_id": row["id"],
                "reason": "Read the demonstrated DATA.Z to HARLNET.MVB directory chain with the installed adapters",
                "evidence": evidence, "adjudication": "directory_parser_adjudication_20261206"}})
    return result
