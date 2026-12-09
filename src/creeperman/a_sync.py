"""Versioned A delta consumption with checkpoint fallback for worker nodes.

The coordinator publishes a full reviewed snapshot (checkpoint) plus one delta
file per revision.  A node applies contiguous deltas to its local accepted-key
copy; any gap, digest mismatch or authority change falls back to the current
checkpoint.  The local copy is an efficiency layer: the central coordinator
always rechecks current A before awarding.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .core import YEARS, canonical, host, sha

SCHEMA = "reviewed-a-delta-v1"
DDL = """
CREATE TABLE IF NOT EXISTS a_sync_accepted(
 hostname TEXT NOT NULL,year INTEGER NOT NULL,first_revision INTEGER NOT NULL,
 PRIMARY KEY(hostname,year)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS a_sync_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
"""


def _meta(db, key, value=None):
    if value is not None:
        db.execute("INSERT INTO a_sync_meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                   (key, canonical(value).decode()))
        return value
    row = db.execute("SELECT value FROM a_sync_meta WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def _checkpoint(db, pointer, ledger_path, authority):
    if sha(ledger_path) != pointer["sha256"]:
        raise ValueError("reviewed checkpoint digest differs from its pointer")
    digest, count = hashlib.sha256(), 0
    with ledger_path.open("rb") as stream:
        rows = []
        for raw in stream:
            digest.update(raw)
            record = json.loads(raw)
            h, year = record.get("hostname"), record.get("year")
            if (record.get("authority") != authority or not isinstance(h, str) or host(h) != h
                    or type(year) is not int or year not in YEARS):
                raise ValueError("reviewed checkpoint contains an invalid host-year")
            rows.append((h, year, pointer["revision"]))
            count += 1
    if digest.hexdigest() != pointer["sha256"] or count != pointer["host_years"]:
        raise ValueError("reviewed checkpoint fingerprint or count mismatch")
    with db:
        db.execute("DELETE FROM a_sync_accepted")
        db.executemany("INSERT OR IGNORE INTO a_sync_accepted VALUES(?,?,?)", rows)
        _meta(db, "revision", pointer["revision"])
        _meta(db, "sha256", pointer["sha256"])
    return {"mode": "checkpoint", "applied": count, "revision": pointer["revision"]}


def sync_accepted(db, pointer_path, *, authority):
    """Bring a local accepted-key copy to the current published revision."""
    db.executescript(DDL)
    pointer_path = Path(pointer_path)
    pointer_dir = pointer_path.parent
    pointer = json.loads(pointer_path.read_bytes())
    if pointer.get("authority") != authority:
        raise ValueError("reviewed pointer belongs to another authority")
    local_rev = _meta(db, "revision")
    local_sha = _meta(db, "sha256")
    if local_rev is not None and local_rev <= pointer["revision"]:
        base_sha, applied = local_sha, 0
        try:
            with db:
                for revision in range(local_rev + 1, pointer["revision"] + 1):
                    matches = sorted(pointer_dir.glob(f"reviewed-delta-{revision}-*.json"))
                    if len(matches) != 1:
                        raise ValueError(f"missing or ambiguous delta for revision {revision}")
                    delta = json.loads(matches[0].read_bytes())
                    if (delta.get("schema") != SCHEMA or delta.get("authority") != authority
                            or delta.get("revision") != revision or delta.get("base_sha256") != base_sha):
                        raise ValueError(f"delta {revision} breaks the continuity chain")
                    for record in delta.get("retractions", []):
                        db.execute("DELETE FROM a_sync_accepted WHERE hostname=? AND year=?",
                                   (record["hostname"], record["year"]))
                    for record in delta.get("additions", []):
                        h, year = record["hostname"], record["year"]
                        if host(h) != h or type(year) is not int or year not in YEARS:
                            raise ValueError("delta contains an invalid host-year")
                        applied += db.execute("INSERT OR IGNORE INTO a_sync_accepted VALUES(?,?,?)",
                                              (h, year, revision)).rowcount
                    base_sha = delta["result_sha256"]
                if base_sha != pointer["sha256"]:
                    raise ValueError("delta chain does not reach the current checkpoint")
                _meta(db, "revision", pointer["revision"])
                _meta(db, "sha256", pointer["sha256"])
            return {"mode": "delta", "applied": applied, "revision": pointer["revision"]}
        except (OSError, ValueError, KeyError, TypeError):
            db.rollback()
    return _checkpoint(db, pointer, pointer_dir / pointer["ledger"], authority)