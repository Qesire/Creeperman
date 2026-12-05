"""Measure source-ledger growth and explicitly compact retained metadata."""
from __future__ import annotations

import argparse
from contextlib import closing, ExitStack
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import time
import tempfile

from .source_queue import readonly
from . import source_payloads
from .core import canonical

COMPACTION = "source-metadata-compaction-v1"
_ORDERS = {"bodies": "sha", "resources": "id", "observations": "parent,resource_id,locator",
           "attempts": "task_id", "documents": "id", "edges": "parent,child,relation",
           "source_candidates": "id", "source_candidate_witnesses": "candidate_id,parent,resource_id,locator",
           "source_candidate_decisions": "seq"}


def measure(path, *, previous=None):
    path = Path(path).resolve(strict=True)
    measured = time.time()
    files = {"database": path.stat().st_size}
    for name, suffix in (("wal", "-wal"), ("shm", "-shm")):
        target = Path(str(path) + suffix)
        files[name] = target.stat().st_size if target.exists() else 0
    with closing(readonly(path)) as db:
        objects = dict(db.execute("SELECT name,type FROM sqlite_schema WHERE type IN ('table','view')").fetchall())
        tables = {name for name, typ in objects.items() if typ == "table"}
        counts = {}
        for name in ("bodies", "resources", "observations", "attempts", "documents", "source_candidates",
                     "discovery_nodes", "discovery_edges", "page_requests", "source_metadata_payloads",
                     "source_resource_refs", "source_observation_refs"):
            if name in objects:
                counts[name] = db.execute('SELECT count(*) FROM "' + name + '"').fetchone()[0]
        payloads = {}
        for name, column in (("bodies", "bytes"), ("resources", "body"), ("observations", "body"),
                             ("source_metadata_payloads", "body")):
            if name in tables:
                payloads[name] = db.execute('SELECT coalesce(sum(length(CAST("' + column + '" AS BLOB))),0) FROM "' + name + '"').fetchone()[0]
        try:
            allocation = [dict(row) for row in db.execute("""SELECT name,sum(pgsize) AS allocated_bytes,
                sum(payload) AS payload_bytes,sum(unused) AS unused_bytes FROM dbstat GROUP BY name
                ORDER BY allocated_bytes DESC""").fetchall()]
            allocation_error = None
        except sqlite3.OperationalError as exc:
            allocation, allocation_error = [], str(exc)
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        result = {"schema": "source-storage-measurement-v1", "database": str(path),
            "measured_epoch": measured, "measured_utc": datetime.fromtimestamp(measured, timezone.utc).isoformat(),
            "journal_mode": db.execute("PRAGMA journal_mode").fetchone()[0],
            "sqlite_version": sqlite3.sqlite_version, "physical_bytes": files,
            "logical_allocated_bytes": page_size * db.execute("PRAGMA page_count").fetchone()[0],
            "reusable_page_bytes": page_size * db.execute("PRAGMA freelist_count").fetchone()[0],
            "row_counts": counts, "materialized_payload_bytes": payloads,
            "metadata_storage": "referenced_payloads" if "source_metadata_payloads" in tables and objects.get("observations") == "view" else "legacy_inline",
            "allocations": allocation, "allocation_error": allocation_error,
            "disk_free_bytes": shutil.disk_usage(path.parent).free,
            "retention_action": "none", "qualified_new_host_years": None}
    if previous is not None:
        if previous.get("schema") != result["schema"] or previous.get("database") != str(path):
            raise ValueError("previous measurement must describe this same source ledger")
        elapsed = measured - previous["measured_epoch"]
        if elapsed <= 0:
            raise ValueError("measurement clock did not advance")
        growth = result["logical_allocated_bytes"] - previous["logical_allocated_bytes"]
        result["interval"] = {"seconds": elapsed, "logical_growth_bytes": growth,
            "logical_growth_bytes_per_hour": growth * 3600 / elapsed,
            "row_changes": {k: v - previous.get("row_counts", {}).get(k, v) for k, v in counts.items()}}
    return result


def logical_fingerprints(db):
    """Hash exact logical rows; raw BLOBs are read in bounded chunks."""
    objects = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type IN ('table','view')").fetchall()}
    result = {}
    for name, order in _ORDERS.items():
        if name not in objects:
            continue
        digest, count = hashlib.sha256(), 0
        if name == "bodies":
            cursor = db.execute("SELECT rowid,sha,length(bytes) FROM bodies ORDER BY sha")
            for rowid, sha, size in cursor:
                content = hashlib.sha256()
                with db.blobopen("bodies", "bytes", rowid, readonly=True) as blob:
                    while block := blob.read(1024 * 1024):
                        content.update(block)
                digest.update(canonical([sha, size, content.hexdigest()]))
                count += 1
        else:
            cursor = db.execute('SELECT * FROM "' + name + '" ORDER BY ' + order)
            for row in cursor:
                digest.update(canonical(list(row)))
                count += 1
        cursor.close()
        result[name] = {"rows": count, "sha256": digest.hexdigest()}
    return result


def _execute_schema(db, script):
    # executescript() commits an existing transaction. Keep migration DDL and
    # its final table/view swap inside the same rollback boundary instead.
    pending = ""
    for line in script.splitlines(keepends=True):
        pending += line
        if sqlite3.complete_statement(pending):
            db.execute(pending)
            pending = ""
    if pending.strip():
        raise ValueError("incomplete compact metadata schema")


def _detach_metadata_triggers(db):
    """Keep exact dependent trigger definitions across the transactional swap.

    SQLite validates every trigger during ALTER TABLE.  The old metadata
    names are briefly absent between DROP and their replacements; triggers
    attached to other tables must therefore be recreated after the views and
    edges table exist.  No ordinary writes run while they are detached.
    """
    references = re.compile(r"\b(?:resources|observations|edges)\b", re.IGNORECASE)
    triggers = [dict(row) for row in db.execute(
        "SELECT name,tbl_name,sql FROM sqlite_schema WHERE type='trigger' AND sql IS NOT NULL ORDER BY rowid")
        if references.search(row["sql"])]
    for trigger in triggers:
        db.execute('DROP TRIGGER "' + trigger["name"].replace('"', '""') + '"')
    return triggers


def _restore_metadata_triggers(db, triggers):
    for trigger in triggers:
        db.execute(trigger["sql"])
        restored = db.execute("SELECT tbl_name,sql FROM sqlite_schema WHERE type='trigger' AND name=?",
                              (trigger["name"],)).fetchone()
        if restored is None or tuple(restored) != (trigger["tbl_name"], trigger["sql"]):
            raise ValueError("metadata compaction changed a dependent trigger: " + trigger["name"])


def _space_estimate(db, path, *, vacuum, already_compact):
    page_size = db.execute("PRAGMA page_size").fetchone()[0]
    allocated = page_size * db.execute("PRAGMA page_count").fetchone()[0]
    if already_compact:
        return {"database_allocated_bytes": allocated, "migration_copy_upper_bytes": 0,
                "required_extra_bytes": 2 * allocated if vacuum else 0,
                "disk_free_bytes": shutil.disk_usage(path.parent).free}
    resources = db.execute("SELECT count(*),coalesce(sum(length(CAST(body AS BLOB))),0),"
                           "coalesce(sum(length(CAST(id AS BLOB))),0) FROM resources").fetchone()
    observations = db.execute("SELECT count(*),coalesce(sum(length(CAST(body AS BLOB))),0),"
        "coalesce(sum(length(CAST(parent AS BLOB))+length(CAST(resource_id AS BLOB))+length(CAST(locator AS BLOB))),0) FROM observations").fetchone()
    edges = db.execute("SELECT count(*),coalesce(sum(length(CAST(parent AS BLOB))+length(CAST(child AS BLOB))+"
                       "length(CAST(relation AS BLOB))),0) FROM edges").fetchone()
    # Measured JSON and key bytes form a conservative no-deduplication bound.
    # Add digest/index/record overhead and SQLite page fill overhead. The WAL
    # and the destination pages can coexist; VACUUM needs another copy later.
    records = resources[0] + observations[0]
    logical = resources[1] + observations[1] + resources[2] + observations[2] + records * 112 + edges[1] * 2 + edges[0] * 32
    copied = math.ceil(logical * 1.5 / page_size) * page_size + 16 * page_size
    required = 2 * copied + (2 * (allocated + copied) if vacuum else 0)
    return {"database_allocated_bytes": allocated, "legacy_payload_bytes": resources[1] + observations[1],
            "migration_copy_upper_bytes": copied, "required_extra_bytes": required,
            "disk_free_bytes": shutil.disk_usage(path.parent).free}


def _backup(db, destination):
    """Publish a complete SQLite backup without overwriting any existing file."""
    fd, temporary = tempfile.mkstemp(prefix=destination.name + ".", suffix=".partial", dir=destination.parent)
    os.close(fd)
    try:
        with closing(sqlite3.connect(temporary)) as target:
            db.backup(target)
            if target.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise ValueError("pre-compaction backup failed SQLite quick_check")
        # Windows flushes through a handle that needs write access. Reopen
        # without truncation; retaining fsync is part of publishing the backup.
        with open(temporary, "r+b") as stream:
            stream.flush()
            os.fsync(stream.fileno())
        # link() creates a new directory entry exclusively, on the same local
        # filesystem as the temporary backup. It cannot replace an old backup.
        os.link(temporary, destination)
        if os.name != "nt":
            # Persist the published name before the source migration can commit.
            parent = os.open(destination.parent, os.O_RDONLY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def compact(path, *, batch_size=512, vacuum=False, backup=None, progress=None):
    """Explicit stopped-writer migration; failed validation rolls back in full.

    The old raw-response/HTTP/witness ledgers keep their exact logical rows.
    A post-commit VACUUM is optional; if interrupted, the validated compact
    schema remains usable and another invocation can finish reclamation.
    """
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("compaction batch size must be positive")
    from .locking import collector_lock
    from .sqlite_runtime import connect, schema_lock
    path = Path(path).resolve(strict=True)
    started = time.perf_counter()
    before = measure(path)
    with ExitStack() as stack:
        # Stop the whole source node before this command. These two locks also
        # reject an accidentally running local catalog/page collector.
        stack.enter_context(collector_lock(str(path) + ".catalog", wait=False))
        stack.enter_context(collector_lock(str(path) + ".pages", wait=False))
        db = stack.enter_context(closing(connect(path)))
        stack.enter_context(schema_lock(db))
        source_payloads.register(db)
        already = source_payloads.compact_enabled(db)
        estimate = _space_estimate(db, path, vacuum=vacuum, already_compact=already)
        backup_path = Path(backup).resolve() if backup is not None else None
        if backup_path is not None:
            if backup_path == path or backup_path.exists():
                raise FileExistsError("backup destination must be a new file")
            backup_path.parent.mkdir(parents=True, exist_ok=True)
            extra = 2 * estimate["database_allocated_bytes"]
            same_disk = os.stat(backup_path.parent).st_dev == os.stat(path.parent).st_dev
            estimate["backup_extra_bytes"] = extra
            if same_disk:
                estimate["required_extra_bytes"] += extra
            elif shutil.disk_usage(backup_path.parent).free < extra:
                raise OSError("insufficient free disk for the pre-compaction backup")
        if estimate["disk_free_bytes"] < estimate["required_extra_bytes"]:
            raise OSError("insufficient free disk for metadata compaction: " + json.dumps(estimate, sort_keys=True))
        if backup_path is not None:
            _backup(db, backup_path)
        receipt = None
        if not already:
            unknown = db.execute("""SELECT name FROM sqlite_schema WHERE type IN ('index','trigger')
                AND tbl_name IN ('resources','observations','edges') AND sql IS NOT NULL
                AND name!='source_edges_child'""").fetchall()
            if unknown:
                raise ValueError("inspect custom metadata schema before compaction: " + ", ".join(r[0] for r in unknown))
            batch_size = min(batch_size, db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
            with db:
                db.execute("BEGIN IMMEDIATE")
                original = logical_fingerprints(db)
                _execute_schema(db, source_payloads.TABLE_DDL)
                for table in ("resources", "observations"):
                    cursor = db.execute("SELECT * FROM " + table + " ORDER BY " + _ORDERS[table])
                    copied = 0
                    try:
                        while rows := cursor.fetchmany(batch_size):
                            ids = source_payloads.payload_ids(db, (r["body"] for r in rows))
                            if table == "resources":
                                values = []
                                for row in rows:
                                    try:
                                        kind = json.loads(row["body"]).get("kind") or ""
                                    except (ValueError, AttributeError):
                                        kind = ""
                                    values.append((row["id"], ids[row["body"]], row["rank"], kind))
                                db.executemany("INSERT INTO source_resource_refs VALUES(?,?,?,?)", values)
                            else:
                                db.executemany("INSERT INTO source_observation_refs VALUES(?,?,?,?)",
                                    ((r["parent"], r["resource_id"], r["locator"], ids[r["body"]]) for r in rows))
                            copied += len(rows)
                            if progress:
                                progress({"stage": table, "rows": copied})
                    finally:
                        cursor.close()
                db.execute("""CREATE TABLE source_compact_edges(parent TEXT NOT NULL,child TEXT NOT NULL,
                    relation TEXT NOT NULL,PRIMARY KEY(parent,child,relation)) WITHOUT ROWID""")
                db.execute("INSERT INTO source_compact_edges SELECT * FROM edges")
                triggers = _detach_metadata_triggers(db)
                for table in ("resources", "observations", "edges"):
                    db.execute("DROP TABLE " + table)
                db.execute("ALTER TABLE source_compact_edges RENAME TO edges")
                db.execute("CREATE INDEX source_edges_child ON edges(child,parent)")
                _execute_schema(db, source_payloads.VIEW_DDL)
                _restore_metadata_triggers(db, triggers)
                verified = logical_fingerprints(db)
                if verified != original:
                    raise ValueError("metadata compaction changed logical evidence rows")
                receipt = {"schema": COMPACTION, "logical_fingerprints": verified,
                           "verified": True, "migrated_utc": datetime.now(timezone.utc).isoformat(),
                           "payloads": db.execute("SELECT count(*) FROM source_metadata_payloads").fetchone()[0]}
                db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (COMPACTION, canonical(receipt).decode()))
        else:
            saved = db.execute("SELECT value FROM settings WHERE key=?", (COMPACTION,)).fetchone()
            receipt = json.loads(saved[0]) if saved else {"schema": COMPACTION, "new_database": True}
        checkpoint = tuple(db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone())
        reclaimed = False
        if vacuum:
            if checkpoint[0]:
                raise RuntimeError("metadata compacted; close remaining readers and rerun --vacuum to reclaim pages")
            db.execute("VACUUM")
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            reclaimed = True
    return {"schema": COMPACTION, "already_compact": already, "receipt": receipt,
            "space_estimate": estimate, "vacuum_completed": reclaimed,
            "backup": str(backup_path) if backup_path is not None else None,
            "elapsed_seconds": time.perf_counter() - started, "before": before, "after": measure(path)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("measure", "compact"), nargs="?", default="measure")
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--batch-size", type=int, default=512)
    parser.add_argument("--vacuum", action="store_true", help="reclaim freed pages after validated compaction; stop all source services first")
    parser.add_argument("--backup", type=Path, help="new SQLite backup file made before compaction; never overwritten")
    args = parser.parse_args(argv)
    if args.command == "compact":
        if args.previous:
            parser.error("--previous is only available for measurements")
        result = compact(args.db, batch_size=args.batch_size, vacuum=args.vacuum, backup=args.backup)
    else:
        if args.vacuum or args.backup:
            parser.error("--vacuum and --backup require the compact command")
        result = measure(args.db, previous=json.loads(args.previous.read_bytes()) if args.previous else None)
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("x", encoding="utf-8") as output:
            output.write(encoded)
    print(encoded, end="")


if __name__ == "__main__":
    main()
