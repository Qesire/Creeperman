"""Indexed publisher-record rotation and conservative file identity aliases.

Related files remain separate jobs. Rotation changes scheduling order only;
byte equivalence, evidence eligibility and net contribution are never inferred
from membership in the same publisher record.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3

from .core import canonical
from .source_identity import acquisition_identity, record_identity_details, task_record
from .source_precheck import claims, locator_key, size_value

BINDING_MARKER = "source-file-identity-binding-v1"

DDL = """
CREATE TABLE IF NOT EXISTS source_file_identities(job TEXT PRIMARY KEY,fingerprint TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS source_file_identity_lookup ON source_file_identities(fingerprint,job);
CREATE TABLE IF NOT EXISTS source_record_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),turn_seq INTEGER NOT NULL);
INSERT OR IGNORE INTO source_record_clock VALUES(1,0);
CREATE TABLE IF NOT EXISTS source_record_groups(
 record_key TEXT PRIMARY KEY,provider TEXT,record_id TEXT,known INTEGER NOT NULL,
 files INTEGER NOT NULL DEFAULT 0,started_files INTEGER NOT NULL DEFAULT 0,parsed_files INTEGER NOT NULL DEFAULT 0,
 first_parsed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS source_record_lanes(
 record_key TEXT NOT NULL,priority INTEGER NOT NULL,turn_seq INTEGER NOT NULL,queued_files INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(record_key,priority));
CREATE INDEX IF NOT EXISTS source_record_lane_ready ON source_record_lanes(priority DESC,turn_seq,record_key) WHERE queued_files>0;
CREATE TABLE IF NOT EXISTS source_record_members(
 job TEXT PRIMARY KEY,record_key TEXT NOT NULL,flavor TEXT,priority INTEGER NOT NULL,
 state TEXT NOT NULL,available REAL NOT NULL,format TEXT NOT NULL,size_unknown INTEGER NOT NULL,
 declared_bytes INTEGER,created REAL NOT NULL,attempts INTEGER NOT NULL,conflicting INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS source_record_member_ready ON source_record_members(
 record_key,priority,state,size_unknown,declared_bytes,created,job);
CREATE TABLE IF NOT EXISTS source_record_totals(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),records INTEGER NOT NULL,files INTEGER NOT NULL,
 started_records INTEGER NOT NULL,parsed_records INTEGER NOT NULL,complete_records INTEGER NOT NULL,
 started_files INTEGER NOT NULL,parsed_files INTEGER NOT NULL,ungrouped_files INTEGER NOT NULL,conflicting_files INTEGER NOT NULL);
INSERT OR IGNORE INTO source_record_totals VALUES(1,0,0,0,0,0,0,0,0,0);
"""


def _totals(prefix):
    p = prefix + "."
    return {
        "records": f"{p}known*({p}files>0)", "files": f"{p}known*{p}files",
        "started_records": f"{p}known*({p}started_files>0)",
        "parsed_records": f"{p}known*({p}parsed_files>0)",
        "complete_records": f"{p}known*({p}files>0 AND {p}parsed_files={p}files)",
        "started_files": f"{p}known*{p}started_files", "parsed_files": f"{p}known*{p}parsed_files",
        "ungrouped_files": f"(1-{p}known)*{p}files"}


for event in ("INSERT", "UPDATE", "DELETE"):
    new, old = _totals("NEW"), _totals("OLD")
    changes = [name + "=" + name + ("+(" + new[name] + ")" if event != "DELETE" else "")
               + ("-(" + old[name] + ")" if event != "INSERT" else "") for name in new]
    DDL += (f"CREATE TRIGGER IF NOT EXISTS source_record_total_{event.lower()} AFTER {event} ON source_record_groups BEGIN "
            "UPDATE source_record_totals SET " + ",".join(changes) + " WHERE singleton=1; END;\n")


def _member_delta(prefix, sign):
    return (f"UPDATE source_record_groups SET files=files+({sign}),"
            f"started_files=started_files+({sign})*({prefix}.attempts>0),"
            f"parsed_files=parsed_files+({sign})*({prefix}.state='parsed')"
            + (f",first_parsed=max(first_parsed,({prefix}.state='parsed'))" if sign > 0 else "")
            + f" WHERE record_key={prefix}.record_key;"
            f"UPDATE source_record_lanes SET queued_files=queued_files+({sign})*({prefix}.state='queued') "
            f"WHERE record_key={prefix}.record_key AND priority={prefix}.priority;"
            f"UPDATE source_record_totals SET conflicting_files=conflicting_files+({sign})*{prefix}.conflicting WHERE singleton=1;")


for event in ("INSERT", "UPDATE", "DELETE"):
    DDL += (f"CREATE TRIGGER IF NOT EXISTS source_record_member_{event.lower()} AFTER {event} ON source_record_members BEGIN "
            + (_member_delta("OLD", -1) if event != "INSERT" else "")
            + (_member_delta("NEW", 1) if event != "DELETE" else "") + " END;\n")

DDL += """
CREATE TRIGGER IF NOT EXISTS source_record_job_update AFTER UPDATE OF state,priority,available,attempts ON source_jobs
WHEN EXISTS(SELECT 1 FROM source_record_members WHERE job=NEW.id) BEGIN
 UPDATE source_record_clock SET turn_seq=turn_seq+1 WHERE singleton=1 AND NOT EXISTS(
  SELECT 1 FROM source_record_lanes l JOIN source_record_members m ON m.record_key=l.record_key
  WHERE m.job=NEW.id AND l.priority=NEW.priority);
 INSERT OR IGNORE INTO source_record_lanes(record_key,priority,turn_seq,queued_files)
  SELECT m.record_key,NEW.priority,c.turn_seq,0 FROM source_record_members m,source_record_clock c WHERE m.job=NEW.id;
 UPDATE source_record_members SET state=NEW.state,priority=NEW.priority,available=NEW.available,attempts=NEW.attempts WHERE job=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS source_record_job_delete AFTER DELETE ON source_jobs BEGIN
 DELETE FROM source_record_members WHERE job=OLD.id;
 DELETE FROM source_file_identities WHERE job=OLD.id;
END;
"""


def _bound_observation(source, task):
    """A legacy hash cannot reveal its qualifiers; use its exact saved witness."""
    witness = task.get("metadata_witness") or task.get("witness")
    if source is None or not task.get("candidate_id") or not isinstance(witness, dict):
        return None
    keys = ("parent", "resource_id", "locator", "source_sha256", "source_url")
    if any(key not in witness for key in keys):
        return None
    from .source_candidates import WITNESSES
    try:
        row = source.execute(WITNESSES + """ WHERE w.candidate_id=? AND w.parent=? AND w.resource_id=? AND w.locator=?""",
                             (task["candidate_id"], witness["parent"], witness["resource_id"], witness["locator"])).fetchone()
        if row is None or any(row[key] != witness[key] for key in ("source_sha256", "source_url")):
            return None
        record = json.loads(row["observation"])
        size = size_value(record["size"]) if record.get("size") is not None else None
        if (locator_key(record.get("url")) != task["source_url"] or claims(record) != task.get("checksums", {})
                or size != task.get("expected_bytes")):
            return None
        return record
    except (sqlite3.OperationalError, ValueError, TypeError, KeyError):
        return None


def describe(task, source=None):
    record = None
    conflict = task.get("source_record_conflict") is True
    needs_witness = "acquisition_qualifiers" not in task or "source_record" not in task
    if needs_witness:
        record = _bound_observation(source, task)
    group = None if "source_record" in task and task["source_record"] is None else task_record(task)
    if "source_record" not in task and record is not None:
        declared = record_identity_details({"record_id": task.get("record_id"), "doi": task.get("doi"),
                                            "file_name": task.get("source_file_name")}, task["source_url"])
        witnessed = record_identity_details(record, task["source_url"])
        if (declared["status"] == "conflicting" or witnessed["status"] == "conflicting"
                or declared["identity"] and witnessed["identity"] and declared["identity"]["key"] != witnessed["identity"]["key"]):
            group = None
            conflict = True
        else:
            group = witnessed["identity"] or group
    qualifiers = task.get("acquisition_qualifiers")
    if qualifiers is None and record is not None:
        qualifiers = {key: record[key] for key in ("version", "metadata_mtime", "access_hint", "license_hint") if key in record}
        # A retained witness must actually explain the legacy opaque key. A
        # matching URL/digest alone does not prove its hidden version or mtime.
        old = hashlib.sha256(canonical([task["source_url"], task.get("expected_bytes"), task.get("checksums", {}), qualifiers])).hexdigest()
        current = acquisition_identity(task["source_url"], task.get("expected_bytes"), task.get("checksums", {}), qualifiers)
        if task.get("acquisition_key") not in (old, current):
            qualifiers = None
    key = None
    if task.get("checksums") and isinstance(qualifiers, dict):
        try:
            size = size_value(task["expected_bytes"]) if task.get("expected_bytes") is not None else None
            acquisition = acquisition_identity(task["source_url"], size, task["checksums"], qualifiers)
            identity = [task["source_url"], task["format"], acquisition]
            if task.get("operation_id"):
                identity.append({"operation_id": task["operation_id"]})
            key = hashlib.sha256(canonical(identity)).hexdigest()
        except (ValueError, TypeError, KeyError):
            pass
    return {"fingerprint": key, "record": None if conflict else group, "conflicting": conflict}


def ensure_lane(db, record_key, priority):
    if db.execute("SELECT 1 FROM source_record_lanes WHERE record_key=? AND priority=?", (record_key, priority)).fetchone():
        return
    db.execute("UPDATE source_record_clock SET turn_seq=turn_seq+1 WHERE singleton=1")
    db.execute("INSERT INTO source_record_lanes SELECT ?,?,turn_seq,0 FROM source_record_clock WHERE singleton=1",
               (record_key, priority))


def register(db, identity, task, description):
    """Add a materialized identity; never alter the immutable task descriptor."""
    key = description["fingerprint"]
    if key:
        db.execute("INSERT OR IGNORE INTO source_file_identities VALUES(?,?)", (identity, key))
    prior = db.execute("SELECT record_key,conflicting FROM source_record_members WHERE job=?", (identity,)).fetchone()
    if prior is not None:
        # An unstarted remote job may have become bound to retained bytes.
        # Read the authoritative descriptor after that permitted upgrade, not
        # a later witness's unverified estimate for a leased or parsed job.
        current = json.loads(db.execute("SELECT task FROM source_jobs WHERE id=?", (identity,)).fetchone()[0])
        declared = (current.get("input") or {}).get("bytes", current.get("expected_bytes"))
        try:
            current_size = size_value(declared)
        except ValueError:
            current_size = None
        db.execute("UPDATE source_record_members SET size_unknown=?,declared_bytes=? WHERE job=? AND declared_bytes IS NOT ?",
                   (int(current_size is None), current_size, identity, current_size))
    group = description["record"]
    conflict = description.get("conflicting", False) or bool(prior and prior["conflicting"])
    if prior is not None:
        old = db.execute("SELECT known FROM source_record_groups WHERE record_key=?", (prior["record_key"],)).fetchone()
        if group is None and "source_record" not in task and not conflict:
            return False  # An absent new witness cannot erase an established grouping.
        if group is not None and old["known"] and prior["record_key"] != group["key"]:
            conflict = True
    if conflict:
        group = None
    record_key = group["key"] if group else "job:" + identity
    if prior is not None and prior["record_key"] == record_key:
        if conflict and not prior["conflicting"]:
            db.execute("UPDATE source_record_members SET conflicting=1 WHERE job=?", (identity,))
        return False
    new_record = db.execute("INSERT OR IGNORE INTO source_record_groups(record_key,provider,record_id,known) VALUES(?,?,?,?)",
               (record_key, group["provider"] if group else None, group["record_id"] if group else None, int(group is not None))).rowcount
    row = db.execute("SELECT state,priority,available,created,attempts FROM source_jobs WHERE id=?", (identity,)).fetchone()
    ensure_lane(db, record_key, row["priority"])
    if prior is not None:
        db.execute("UPDATE source_record_members SET record_key=?,flavor=?,conflicting=? WHERE job=?",
                   (record_key, group.get("flavor") if group else None, int(conflict), identity))
        return False
    declared = (task.get("input") or {}).get("bytes", task.get("expected_bytes"))
    try:
        size = size_value(declared)
    except ValueError:
        size = None
    db.execute("INSERT INTO source_record_members VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (identity, record_key,
        group.get("flavor") if group else None, row["priority"], row["state"], row["available"], task["format"],
        int(size is None), size, row["created"], row["attempts"], int(conflict)))
    return group is not None and bool(new_record)


def migrate(db, source=None):
    """One bounded pass over old descriptors, not a per-claim history scan."""
    db.execute("DELETE FROM source_queue_settings WHERE key=?", (BINDING_MARKER,))
    after = 0
    while True:
        rows = db.execute("SELECT j.rowid AS seq,j.id,j.task FROM source_jobs j WHERE j.rowid>? ORDER BY j.rowid LIMIT 256", (after,)).fetchall()
        if not rows:
            return
        for row in rows:
            task = json.loads(row["task"])
            register(db, row["id"], task, describe(task, source))
        after = rows[-1]["seq"]


def repair_source_binding(db, source, source_path):
    """Fill legacy aliases when their source ledger becomes available later.

    A schema upgrade without ``source_db`` cannot certify hidden qualifiers.
    Keep a separate source binding and rowid watermark, so a later intake can
    resolve those missing aliases once. Claims never perform this history pass.
    New rows are checked incrementally; metadata versions still need their
    exact original witness and a matching legacy acquisition key.
    """
    from .source_candidates import FILE_FEED_KEY
    try:
        row = source.execute("SELECT value FROM settings WHERE key=?", (FILE_FEED_KEY,)).fetchone()
        generation = row[0] if row else None
    except sqlite3.OperationalError:
        generation = None
    binding = hashlib.sha256(canonical([str(source_path), generation])).hexdigest()

    def current():
        row = db.execute("SELECT value FROM source_queue_settings WHERE key=?", (BINDING_MARKER,)).fetchone()
        try:
            saved = json.loads(row[0]) if row else {}
        except ValueError:
            saved = {}
        if not isinstance(saved, dict):
            saved = {}
        last = db.execute("SELECT rowid,id FROM source_jobs ORDER BY rowid DESC LIMIT 1").fetchone()
        high, last_job = (last[0], last[1]) if last else (0, None)
        through = saved.get("through_rowid", 0)
        same = (saved.get("source_binding") == binding and type(through) is int and 0 <= through <= high)
        if same and through == high and saved.get("last_job") != last_job:
            same = False  # Queue rewind followed by rowid reuse must not hide a new descriptor.
        return saved, high, last_job, through if same else 0, same

    saved, high, last_job, after, same = current()
    if same and after == high:
        return {"examined": 0, "aliases_added": 0, "already_current": True, "through_rowid": high}
    examined = added = 0
    with db:
        if not db.in_transaction:
            db.execute("BEGIN IMMEDIATE")
        saved, high, last_job, after, same = current()
        if same and after == high:
            return {"examined": 0, "aliases_added": 0, "already_current": True, "through_rowid": high}
        while True:
            rows = db.execute("""SELECT j.rowid AS seq,j.id,j.task FROM source_jobs j
                LEFT JOIN source_file_identities i ON i.job=j.id
                WHERE j.rowid>? AND j.rowid<=? AND i.job IS NULL
                  AND json_type(j.task,'$.candidate_id')='text'
                  AND json_type(j.task,'$.checksums')='object' AND json_extract(j.task,'$.checksums')<>'{}'
                ORDER BY j.rowid LIMIT 256""", (after, high)).fetchall()
            if not rows:
                break
            for row in rows:
                task = json.loads(row["task"])
                description = describe(task, source)
                register(db, row["id"], task, description)
                examined += 1
                added += int(description["fingerprint"] is not None)
            after = rows[-1]["seq"]
        value = {"source_binding": binding, "through_rowid": high, "last_job": last_job}
        db.execute("INSERT INTO source_queue_settings VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                   (BINDING_MARKER, canonical(value).decode()))
    return {"examined": examined, "aliases_added": added, "already_current": False, "through_rowid": high}


def existing_file(db, fingerprint, reference=None):
    if not fingerprint:
        return None
    rows = db.execute("""SELECT j.id,j.task,j.manifest FROM source_file_identities i JOIN source_jobs j ON j.id=i.job
        WHERE i.fingerprint=? ORDER BY j.state='parsed' DESC,j.state='leased' DESC,j.created,j.id""", (fingerprint,)).fetchall()
    for row in rows:
        if reference is not None:
            known = (json.loads(row["task"]).get("input") or (json.loads(row["manifest"]).get("input") if row["manifest"] else None))
            if known is not None and known != reference:
                continue
            if db.execute("SELECT 1 FROM source_acquisitions WHERE job=? AND sha<>? LIMIT 1", (row["id"], reference["sha256"])).fetchone():
                continue
        return row["id"]
    return None


def next_lane(db, formats, now, after=None, *, exclude_deferred=False, custody_only=False):
    where, values = "", ()
    if after is not None:
        priority, turn, key = after
        where = " AND (l.priority<? OR (l.priority=? AND (l.turn_seq>? OR (l.turn_seq=? AND l.record_key>?))))"
        values = (priority, priority, turn, turn, key)
    eligible = """m.state='queued' AND m.available<=? AND {}m.format IN (SELECT value FROM json_each(?))"""
    if exclude_deferred:
        eligible += " AND NOT EXISTS (SELECT 1 FROM temp.source_claim_deferrals d WHERE d.job=m.job)"
    if custody_only:
        # Start from the compact owner-specific set, especially for empty pulls.
        return db.execute("""SELECT l.record_key,l.priority,l.turn_seq FROM temp.source_claim_custody c
            CROSS JOIN source_record_members m ON m.job=c.job
            CROSS JOIN source_record_lanes l ON l.record_key=m.record_key AND l.priority=m.priority
            WHERE l.queued_files>0""" + where + " AND " + eligible.format("") +
            " ORDER BY l.priority DESC,l.turn_seq,l.record_key LIMIT 1", (*values, now, json.dumps(formats))).fetchone()
    # The ready index has mixed sort directions. Seek in the current priority
    # first, then the next lower priority, within the existing claim transaction.
    # A single OR predicate can rescan the entire visited prefix for each lane.
    members = ("SELECT 1 FROM source_record_members m INDEXED BY source_ready_member"
               " WHERE m.record_key=l.record_key AND m.priority=l.priority AND ")
    match = "EXISTS (" + members + eligible.format("") + ")"
    encoded = json.dumps(formats)
    bindings = (now, encoded)
    if len(formats) > 1:
        # A one-file lane otherwise costs one index seek per supported format
        # when that file is cooling down. Unary + keeps the TEXT format test
        # but disqualifies it as a seek term. The partial index covers all the
        # fields needed here. Retain format/time seeks on large records.
        small = "EXISTS (" + members + eligible.format("+") + ")"
        match = "CASE WHEN l.queued_files<=? THEN " + small + " ELSE " + match + " END"
        bindings = (len(formats), now, encoded, now, encoded)

    def first(predicate, params):
        return db.execute(
            "SELECT l.record_key,l.priority,l.turn_seq FROM source_record_lanes l WHERE l.queued_files>0"
            + predicate + " AND " + match +
            " ORDER BY l.priority DESC,l.turn_seq,l.record_key LIMIT 1",
            (*params, *bindings)).fetchone()

    if after is None:
        return first("", ())
    same = first(" AND l.priority=? AND (l.turn_seq,l.record_key)>(?,?)", (priority, turn, key))
    if same is not None:
        return same
    return first(" AND l.priority<?", (priority,))


def member_batch(db, lane, formats, now, after=None, limit=256, *, exclude_deferred=False, custody_only=False):
    where, values = "", ()
    if after is not None:
        unknown, size, created, identity = after
        # NULL sizes are sorted together after known byte lengths.
        where = " AND (m.size_unknown,coalesce(m.declared_bytes,-1),m.created,m.job)>(?,?,?,?)"
        values = (unknown, -1 if size is None else size, created, identity)
    if exclude_deferred:
        where += " AND NOT EXISTS (SELECT 1 FROM temp.source_claim_deferrals d WHERE d.job=m.job)"
    members = ("temp.source_claim_custody c CROSS JOIN source_record_members m ON m.job=c.job"
               if custody_only else "source_record_members m")
    return db.execute("SELECT m.*,j.task FROM " + members + """ JOIN source_jobs j ON j.id=m.job
        WHERE m.record_key=? AND m.priority=? AND m.state='queued' AND m.available<=? AND m.format IN ("""
        + ",".join("?" for _ in formats) + ")" + where +
        " ORDER BY m.size_unknown,m.declared_bytes,m.created,m.job LIMIT ?",
        (lane["record_key"], lane["priority"], now, *formats, *values, limit)).fetchall()


def rotate(db, lane):
    db.execute("UPDATE source_record_clock SET turn_seq=turn_seq+1 WHERE singleton=1")
    db.execute("UPDATE source_record_lanes SET turn_seq=(SELECT turn_seq FROM source_record_clock WHERE singleton=1) "
               "WHERE record_key=? AND priority=?", (lane["record_key"], lane["priority"]))


def first_parsed_record(db, identity):
    row = db.execute("""SELECT g.known,g.first_parsed FROM source_record_members m JOIN source_record_groups g
        ON g.record_key=m.record_key WHERE m.job=?""", (identity,)).fetchone()
    return bool(row and row["known"] and row["first_parsed"] == 0)


def summary(db):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_record_totals'").fetchone():
        return {"available": False, "reason": "source_record_group_schema_not_installed"}
    row = dict(db.execute("SELECT * FROM source_record_totals WHERE singleton=1").fetchone())
    return {"available": True, "schema": "source-record-groups-v1", "publisher_records": row["records"], "file_jobs": row["files"],
            "records_with_started_file": row["started_records"], "records_with_parsed_file": row["parsed_records"],
            "records_all_known_files_parsed": row["complete_records"], "started_file_jobs": row["started_files"],
            "parsed_file_jobs": row["parsed_files"], "ungrouped_file_jobs": row["ungrouped_files"],
            "conflicting_record_file_jobs": row["conflicting_files"],
            "scheduler": "explicit_priority_then_record_fifo_rotation_then_known_file_bytes",
            "scope": "publisher version records, not equivalent files, independent coverage, eligible host-years or EED; all known files includes deferred files already admitted"}
