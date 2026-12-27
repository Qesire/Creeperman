"""Incrementally learn from a local live Frontier and its PC's acknowledged frames."""
from __future__ import annotations

from pathlib import Path

from . import directory_growth, portal
from .common import decode, digest, fingerprint, identifier, require


def _parts(hub, aid):
    # Do not filter by state here. A CLEANED prefix is not a complete original.
    rows = hub.execute("""
        SELECT b.batch_id,b.attempt_id,b.manifest,b.receipt,b.reported,b.node_id,
               b.state,b.received,b.cleaned,b.lost,r.at AS retired
        FROM batches b LEFT JOIN producer_retired r USING(batch_id)
        WHERE b.attempt_id=? ORDER BY b.ordinal""", (aid,)).fetchall()
    if not rows or any(b["state"] != "CLEANED" or b["lost"] is not None
                       or any(b[k] is None for k in ("receipt", "received", "cleaned", "retired"))
                       for b in rows):
        return []
    parts = [dict(b, manifest=decode(b["manifest"]), receipt=decode(b["receipt"])) for b in rows]
    if parts[-1]["manifest"]["next_cursor"] != 2 or any(
            b["manifest"]["subbatch_index"] != i for i, b in enumerate(parts)):
        return []
    return parts


def _attempt(db, hub, aid, folder, entries, rescan_leads=False):
    row = hub.execute("""
        SELECT a.task_id,a.attempt_id,a.node_id,a.issued,a.expires,a.reported,
               a.requests_max,a.bytes_max,a.requests,a.bytes,a.late,a.unknown,
               a.outcome,a.reason,a.details,t.provider,t.description,t.state
        FROM attempts a JOIN tasks t USING(task_id) WHERE a.attempt_id=?
          AND a.reported IS NOT NULL AND a.requests>0 AND NOT a.late AND NOT a.unknown
          AND a.reported<a.expires""", (aid,)).fetchone()
    if row is None:
        return False
    task = decode(row["description"])
    if not (task.get("contract") or "").startswith("directory-"):
        return False
    a, parts = dict(row), []
    if a["outcome"] == "complete":
        if a["state"] != "PRODUCED" or not (parts := _parts(hub, aid)):
            return False
        a["details"] = decode(a["details"])
    files = [folder / (digest(b["batch_id"]) + ".ndjson.zst") for b in parts]
    if any(not path.exists() for path in files):
        return False
    try:
        return directory_growth.record(db, a["provider"], a, task=task, parts=parts,
                                       folder=folder, entries=entries, rescan_leads=rescan_leads)
    except (FileNotFoundError, ValueError):
        # evidence.records checks is_file() before open(). A local move can
        # race either check. Do not turn corruption into a missing receipt.
        if all(path.exists() for path in files):
            raise
        return False


def ingest(db, frontier_path, evidence_dir, reviews=None, *, rescan_leads=False):
    """Write into the caller's growth transaction. Reviews must already be pinned.

    Read the control journal in read-only mode and release its snapshot before
    opening any evidence. Retry holes by ID, never by a report-time watermark.
    """
    reviews = {} if reviews is None else reviews
    folder = Path(evidence_dir)
    known, failed = {}, set()
    for aid, token, failures in db.execute("SELECT aid,reviewed,failures FROM debits"):
        known[aid] = token
        if failures:
            failed.add(aid)
    for aid, entries in reviews.items():
        require(isinstance(entries, list) and identifier(aid), "invalid directory review")
        if known.get(aid) is not None:
            require(known[aid] == fingerprint(entries), "changed receipt")
    added = 0
    with portal.readonly(frontier_path) as hub:
        hub.execute("PRAGMA trusted_schema=OFF")
        identity = portal.decode_identity(hub)
        require(isinstance(identity, list) and len(identity) == 2 and identity[0] == "recorded",
                "expected recorded Frontier")
        grants = hub.execute("""
            SELECT attempt_id,provider,issued,expires,reported,cost,requests_max,bytes_max,reason
            FROM discovery_attempts WHERE lane='pages' AND provider IS NOT NULL
              AND reported IS NOT NULL AND cost IS NOT NULL ORDER BY issued""")
        for row in grants:
            if row["attempt_id"] not in known or (
                    row["attempt_id"] not in failed and directory_growth.failed_lookup(row["reason"])):
                added += directory_growth.record(db, row["provider"], dict(row, cost=decode(row["cost"])))
        pending = [aid for aid, in hub.execute("SELECT attempt_id FROM direct_reports ORDER BY rowid")
                   if rescan_leads or aid not in known or (known[aid] is None and aid in reviews)]
        hub.commit()
        for aid in pending:
            added += _attempt(db, hub, aid, folder, reviews.get(aid), rescan_leads)
    return added
