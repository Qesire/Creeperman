"""One immutable JSON payload, with separate resource and observation references.

The public SQL views retain the old read contract. Native writers use bounded
batches; compatibility UPDATE/INSERT triggers are for migrations and callers
already using a Frontier connection, not a second copy of each JSON document.
"""
from __future__ import annotations

import hashlib
import json


LEGACY_DDL = """
CREATE TABLE IF NOT EXISTS resources(id TEXT PRIMARY KEY, body TEXT NOT NULL, rank INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS observations(parent TEXT NOT NULL, resource_id TEXT NOT NULL,
 locator TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(parent,resource_id,locator));
"""

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS source_metadata_payloads(
 id INTEGER PRIMARY KEY,sha256 BLOB NOT NULL UNIQUE,body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_resource_refs(
 id TEXT PRIMARY KEY,payload_id INTEGER NOT NULL,rank INTEGER NOT NULL,kind TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_observation_refs(
 parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,payload_id INTEGER NOT NULL,
 PRIMARY KEY(parent,resource_id,locator)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_resource_counts(kind TEXT PRIMARY KEY,total INTEGER NOT NULL) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS source_resource_count_insert AFTER INSERT ON source_resource_refs BEGIN
 INSERT INTO source_resource_counts VALUES(new.kind,1) ON CONFLICT(kind) DO UPDATE SET total=total+1;
END;
CREATE TRIGGER IF NOT EXISTS source_resource_count_delete AFTER DELETE ON source_resource_refs BEGIN
 UPDATE source_resource_counts SET total=total-1 WHERE kind=old.kind;
END;
CREATE TRIGGER IF NOT EXISTS source_resource_count_update AFTER UPDATE OF kind ON source_resource_refs
WHEN old.kind IS NOT new.kind BEGIN
 UPDATE source_resource_counts SET total=total-1 WHERE kind=old.kind;
 INSERT INTO source_resource_counts VALUES(new.kind,1) ON CONFLICT(kind) DO UPDATE SET total=total+1;
END;
"""

VIEW_DDL = """
CREATE VIEW IF NOT EXISTS resources AS SELECT r.id,p.body,r.rank
 FROM source_resource_refs r JOIN source_metadata_payloads p ON p.id=r.payload_id;
CREATE VIEW IF NOT EXISTS observations AS SELECT o.parent,o.resource_id,o.locator,p.body
 FROM source_observation_refs o JOIN source_metadata_payloads p ON p.id=o.payload_id;
"""

_PAYLOAD_INSERT = """
 INSERT OR IGNORE INTO source_metadata_payloads(sha256,body) VALUES(source_payload_sha256(new.body),new.body);
 SELECT CASE WHEN (SELECT body FROM source_metadata_payloads WHERE sha256=source_payload_sha256(new.body)) IS NOT new.body
   THEN RAISE(ABORT,'metadata payload digest collision') END;
"""
_PAYLOAD_ID = "(SELECT id FROM source_metadata_payloads WHERE sha256=source_payload_sha256(new.body))"
_KIND = "coalesce(CASE WHEN json_valid(new.body) THEN json_extract(new.body,'$.kind') END,'')"

VIEW_DDL += f"""
CREATE TRIGGER IF NOT EXISTS source_resources_insert INSTEAD OF INSERT ON resources BEGIN
 {_PAYLOAD_INSERT}
 INSERT INTO source_resource_refs VALUES(new.id,{_PAYLOAD_ID},new.rank,{_KIND});
END;
CREATE TRIGGER IF NOT EXISTS source_resources_update INSTEAD OF UPDATE ON resources BEGIN
 {_PAYLOAD_INSERT}
 UPDATE source_resource_refs SET id=new.id,payload_id={_PAYLOAD_ID},rank=new.rank,kind={_KIND} WHERE id=old.id;
END;
CREATE TRIGGER IF NOT EXISTS source_resources_delete INSTEAD OF DELETE ON resources BEGIN
 DELETE FROM source_resource_refs WHERE id=old.id;
END;
CREATE TRIGGER IF NOT EXISTS source_observations_insert INSTEAD OF INSERT ON observations BEGIN
 {_PAYLOAD_INSERT}
 INSERT INTO source_observation_refs VALUES(new.parent,new.resource_id,new.locator,{_PAYLOAD_ID});
END;
CREATE TRIGGER IF NOT EXISTS source_observations_update INSTEAD OF UPDATE ON observations BEGIN
 {_PAYLOAD_INSERT}
 UPDATE source_observation_refs SET parent=new.parent,resource_id=new.resource_id,locator=new.locator,payload_id={_PAYLOAD_ID}
 WHERE parent=old.parent AND resource_id=old.resource_id AND locator=old.locator;
END;
CREATE TRIGGER IF NOT EXISTS source_observations_delete INSTEAD OF DELETE ON observations BEGIN
 DELETE FROM source_observation_refs WHERE parent=old.parent AND resource_id=old.resource_id AND locator=old.locator;
END;
"""
DDL = TABLE_DDL + VIEW_DDL


def register(db):
    db.create_function("source_payload_sha256", 1,
                       lambda body: hashlib.sha256(body.encode("utf-8")).digest(), deterministic=True)


def compact_enabled(db):
    row = db.execute("SELECT type FROM sqlite_schema WHERE name='observations'").fetchone()
    return row is not None and row[0] == "view"


def payload_ids(db, bodies):
    """Store one bounded batch and return exact-byte-checked payload references."""
    unique = {hashlib.sha256(body.encode("utf-8")).digest(): body for body in bodies}
    if not unique:
        return {}
    db.executemany("INSERT OR IGNORE INTO source_metadata_payloads(sha256,body) VALUES(?,?)", unique.items())
    rows = db.execute("SELECT sha256,id,body FROM source_metadata_payloads WHERE sha256 IN (" +
                      ",".join("?" for _ in unique) + ")", tuple(unique)).fetchall()
    if len(rows) != len(unique) or any(row["body"] != unique[row["sha256"]] for row in rows):
        raise ValueError("metadata payload digest collision")
    return {row["body"]: row["id"] for row in rows}


def write_batch(db, parent, provider, rows, *, compact):
    """Write resources and independent witnesses; return only newly seen keys.

    ``rows`` contains (resource_id, locator, JSON text, rank, kind, record).
    The caller owns its response transaction, including candidate updates.
    """
    if not rows:
        return []
    table = "source_observation_refs" if compact else "observations"
    existing = set(map(tuple, db.execute(f"""SELECT o.resource_id,o.locator FROM json_each(?) changed
        CROSS JOIN {table} o ON o.parent=? AND o.resource_id=json_extract(changed.value,'$[0]')
        AND o.locator=json_extract(changed.value,'$[1]')""",
        (json.dumps([(r[0], r[1]) for r in rows]), parent)).fetchall()))
    fresh, seen = [], set(existing)
    for row in rows:
        key = row[:2]
        if key not in seen:
            fresh.append(row)
            seen.add(key)
    if compact:
        ids = payload_ids(db, (r[2] for r in rows))
        db.executemany("""INSERT INTO source_resource_refs VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE
            SET payload_id=excluded.payload_id,rank=excluded.rank,kind=excluded.kind
            WHERE excluded.rank>source_resource_refs.rank OR
            (excluded.rank=source_resource_refs.rank AND excluded.payload_id!=source_resource_refs.payload_id AND
             (?!='optical_catalog' OR (SELECT body FROM source_metadata_payloads WHERE id=excluded.payload_id)>
                                    (SELECT body FROM source_metadata_payloads WHERE id=source_resource_refs.payload_id)))""",
            ((rid, ids[body], rank, kind, provider) for rid, _, body, rank, kind, _ in rows))
        db.executemany("INSERT INTO source_observation_refs VALUES(?,?,?,?)",
                       ((parent, rid, locator, ids[body]) for rid, locator, body, _, _, _ in fresh))
    else:
        db.executemany("""INSERT INTO resources VALUES(?,?,?) ON CONFLICT(id) DO UPDATE
            SET body=excluded.body,rank=excluded.rank WHERE excluded.rank>resources.rank OR
            (excluded.rank=resources.rank AND excluded.body!=resources.body AND
             (?!='optical_catalog' OR excluded.body>resources.body))""",
            ((rid, body, rank, provider) for rid, _, body, rank, _, _ in rows))
        db.executemany("INSERT INTO observations VALUES(?,?,?,?)",
                       ((parent, rid, locator, body) for rid, locator, body, _, _, _ in fresh))
    edges = dict.fromkeys((parent, row[0], row[4]) for row in rows)
    db.executemany("INSERT OR IGNORE INTO edges VALUES(?,?,?)", edges)
    return fresh
