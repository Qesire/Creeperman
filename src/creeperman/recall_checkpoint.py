"""Read only newly committed source receipts, in one consistent SQLite snapshot.

A cursor is an optimization bound to the matching append-only source ledger.
The caller persists it only after proving every proposed key is in the destination.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import zlib
from .recall_editions import LATE_VOLUMES, outside_period


def held_keys(db):
    """Keys whose first receipt was a verified out-of-period volume. Preserve later evidence."""
    held = set()
    for item in LATE_VOLUMES:
        for blob, in db.execute('SELECT data FROM observations WHERE id=?', (item,)):
            row = json.loads(zlib.decompress(blob))
            if outside_period(row) and not row.get('support_only'):
                held.add((row['year'],row['hostname']))
    return held


def checkpoint(db: sqlite3.Connection, known: set[tuple[int, str]], start: int = 0,
               *, admissible=None, isolated=None, replay_only=False):
    """Optionally reconsider later receipts after an observation-specific exclusion.

    isolated maps a verified, previously excluded (year, hostname) to its issue
    rowid. Preserve the original support flag for pool identity. Return the first
    rejected row as usual, then at most one later admissible row for that key.
    A repair replay emits only later supports from the supplied quarantine.
    """
    if type(start) is not int or start < 0:
        raise ValueError("invalid source cursor")
    if admissible is None and (isolated is not None or replay_only):
        raise ValueError("review requires an observation rule")
    reopen = dict(isolated or {})
    if any(type(n) is not int or n < 1 or (not replay_only and n > start)
           for n in reopen.values()):
        raise ValueError("invalid quarantine boundary")
    db.execute("SAVEPOINT source_snapshot")
    try:
        maximum, = db.execute("SELECT coalesce(max(rowid),0) FROM issues").fetchone()
        if start > maximum:
            raise ValueError("cursor outside ledger")
        pending, result = set(), []
        held = held_keys(db)
        for rid, item, count, sha in db.execute(
                "SELECT rowid,id,n,sha FROM issues WHERE rowid>? ORDER BY rowid", (start,)):
            digest = hashlib.sha256()
            length = 0
            for seq, blob in db.execute(
                    "SELECT seq,data FROM observations WHERE id=? ORDER BY seq", (item,)):
                if seq != length:
                    raise ValueError("missing sequence for " + item)
                length += 1
                try:
                    digest.update(blob)
                    record = json.loads(zlib.decompress(blob))
                    key = record["year"], record["hostname"]
                    if (record["edition"] != item or type(key[0]) is not int or
                            not isinstance(key[1], str) or not key[1]):
                        raise ValueError("invalid observation in " + item)
                except (zlib.error, KeyError, TypeError, UnicodeError) as exc:
                    raise ValueError("unreadable observation in " + item) from exc
                if outside_period(record) or key in known or key in pending:
                    continue
                support = record.get("support_only") is True
                if replay_only and (not support or key not in reopen):
                    continue
                if admissible is not None:
                    if key in reopen:
                        if rid <= reopen[key] or not admissible(record):
                            continue
                    elif support and key not in held:
                        continue
                    elif not admissible(record):
                        reopen[key] = rid
                        result.append(record)
                        continue
                elif support:
                    if key not in held:
                        continue
                    record.pop("support_only")
                    record["recovered_after_date_check"] = True
                pending.add(key)
                result.append(record)
            if length != count or digest.hexdigest() != sha:
                raise ValueError("receipt count or digest mismatch for " + item)
        return maximum, result
    finally:
        db.execute("RELEASE SAVEPOINT source_snapshot")


def anchor(db: sqlite3.Connection, cursor: int):
    """Identify the cursor's source even when different imports have equal lengths."""
    row = db.execute("SELECT id,n,sha,finished FROM issues WHERE rowid=?", (cursor,)).fetchone()
    if not row:
        raise ValueError("cursor not found")
    return hashlib.sha256(json.dumps(row, separators=(",", ":")).encode()).hexdigest()

