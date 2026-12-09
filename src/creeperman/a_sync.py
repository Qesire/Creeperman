"""Replicate exact reviewed membership from digest-bound publications."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path

from .core import YEARS, canonical, host, sha

SCHEMA = "reviewed-a-delta-v1"
HEX = re.compile(r"[0-9a-f]{64}")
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


def _key(record):
    h, year = record["hostname"], record["year"]
    if not isinstance(h, str) or host(h) != h or type(year) is not int or year not in YEARS:
        raise ValueError("reviewed publication contains an invalid host-year")
    return h, year


def update_membership_digest(digest, hostname, year):
    digest.update(canonical([hostname, year]))


def _verify_membership(db, pointer):
    digest, count = hashlib.sha256(), 0
    for h, year in db.execute("SELECT hostname,year FROM a_sync_accepted ORDER BY hostname,year"):
        update_membership_digest(digest, h, year)
        count += 1
    if count != pointer["host_years"] or (
            "membership_sha256" in pointer and digest.hexdigest() != pointer["membership_sha256"]):
        raise ValueError("reviewed membership fingerprint or count mismatch")


def _checkpoint(db, pointer, ledger_path, authority):
    digest = hashlib.sha256()
    with db, ledger_path.open("rb") as stream:
        db.execute("DELETE FROM a_sync_accepted")
        rows = []
        for raw in stream:
            digest.update(raw)
            record = json.loads(raw)
            if record.get("authority") != authority:
                raise ValueError("checkpoint record belongs to another authority")
            rows.append((*_key(record), pointer["revision"]))
            if len(rows) == 4096:
                db.executemany("INSERT INTO a_sync_accepted VALUES(?,?,?)", rows)
                rows.clear()
        db.executemany("INSERT INTO a_sync_accepted VALUES(?,?,?)", rows)
        if digest.hexdigest() != pointer["sha256"]:
            raise ValueError("reviewed checkpoint digest differs from its pointer")
        _verify_membership(db, pointer)
        _set_version(db, pointer)
    return {"mode": "checkpoint", "applied": pointer["host_years"], "revision": pointer["revision"]}


def _set_version(db, pointer):
    for key in ("authority", "revision", "sha256"):
        _meta(db, key, pointer[key])


def validate_pointer(pointer, authority):
    if (pointer.get("authority") != authority or not isinstance(authority, str) or not HEX.fullmatch(authority)
            or type(pointer["revision"]) is not int or pointer["revision"] < 0
            or type(pointer["host_years"]) is not int or pointer["host_years"] < 0
            or not HEX.fullmatch(pointer["sha256"])
            or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", pointer["ledger"])
            or ("membership_sha256" in pointer and not HEX.fullmatch(pointer["membership_sha256"]))):
        raise ValueError("invalid reviewed checkpoint pointer")


def delta_name(revision, digest):
    return f"reviewed-delta-{revision}-{digest}.json"


def sync_accepted(db, pointer_path, *, authority, fetch=None):
    """Apply a verified delta chain or a streamed checkpoint in one transaction.

    A remote fetch callback receives a kind, name, and expected SHA-256 and
    returns a temporary local file. The caller owns those temporary files.
    """
    db.executescript(DDL)
    pointer_path = Path(pointer_path)
    pointer = json.loads(pointer_path.read_bytes())
    validate_pointer(pointer, authority)
    local_rev = _meta(db, "revision")
    local_sha = _meta(db, "sha256")
    if _meta(db, "authority") != authority:
        local_rev = None
    if local_rev == pointer["revision"] and local_sha == pointer["sha256"]:
        return {"mode": "current", "applied": 0, "revision": local_rev}
    if local_rev is not None and local_rev > pointer["revision"]:
        raise ValueError("reviewed publication would roll back local membership")

    def file_for(kind, name, digest):
        return fetch(kind, name, digest) if fetch else pointer_path.parent / name

    if local_rev is not None and pointer.get("membership_sha256") and pointer.get("delta_sha256"):
        try:
            # Read backward through digest-bound immutable links, then apply forward.
            links = []
            revision, expected = pointer["revision"], pointer["delta_sha256"]
            while revision > local_rev:
                if not isinstance(expected, str) or not HEX.fullmatch(expected):
                    raise ValueError("reviewed delta link is missing or invalid")
                path = file_for("delta", delta_name(revision, expected), expected)
                if sha(path) != expected:
                    raise ValueError("reviewed delta digest mismatch")
                delta = json.loads(path.read_bytes())
                if (delta.get("schema") != SCHEMA or delta.get("authority") != authority
                        or delta.get("revision") != revision):
                    raise ValueError("reviewed delta identity mismatch")
                links.append(path)
                revision, expected = delta["base_revision"], delta.get("base_delta_sha256")
                if type(revision) is not int or revision < local_rev or revision >= delta["revision"]:
                    raise ValueError("reviewed delta revisions break the continuity chain")
            base_sha, applied = local_sha, 0
            with db:
                for path in reversed(links):
                    delta = json.loads(path.read_bytes())
                    if delta["base_sha256"] != base_sha:
                        raise ValueError("reviewed delta breaks the continuity chain")
                    for record in delta["retractions"]:
                        db.execute("DELETE FROM a_sync_accepted WHERE hostname=? AND year=?", _key(record))
                    for record in delta["additions"]:
                        applied += db.execute("INSERT INTO a_sync_accepted VALUES(?,?,?)",
                                              (*_key(record), delta["revision"])).rowcount
                    base_sha = delta["result_sha256"]
                if base_sha != pointer["sha256"]:
                    raise ValueError("delta chain does not reach the current checkpoint")
                _verify_membership(db, pointer)
                _set_version(db, pointer)
            return {"mode": "delta", "applied": applied, "revision": pointer["revision"]}
        except (OSError, ValueError, KeyError, TypeError, sqlite3.IntegrityError):
            pass
    ledger = file_for("checkpoint", pointer["ledger"], pointer["sha256"])
    return _checkpoint(db, pointer, ledger, authority)
