"""Incremental local learning from a recorded direct-deposit Frontier.

The explicit lower bounds refer to one activation on append-only ledgers.
Cursors and unresolved IDs commit with growth debits. A missing segment or
late cleanup stays pending independently of subsequent successful reports.
"""
from pathlib import Path
import time

from . import directory_growth as growth, directory_watch, portal
from .common import bind, decode, integer, require


def compact(result):
    """Keep per-service stock while avoiding thousands of zeroes every tick."""
    out = dict(result)
    for field in ("pending", "created"):
        if isinstance(result.get(field), dict):
            out[field] = {k: v for k, v in result[field].items() if v}
    # Journald splits long records mid-JSON. Retain aggregate counts when
    # hundreds of witnessed continuations are waiting on a shared reader.
    if isinstance(out.get("pending"), dict) and len(out["pending"]) > 96:
        from collections import Counter
        values = out.pop("pending").values()
        out["pending_items"] = sum(v for v in values if isinstance(v, int))
        out["pending_states"] = dict(Counter(str(v).split(":")[0] for v in values if not isinstance(v, int)))
    forecast = result.get("forecast")
    if isinstance(forecast, dict):
        out["forecast"] = {k: v for k, v in forecast.items()
                           if k not in ("strategy", "search_order", "inflight_by_provider")}
    return out


def _page(db, hub, table, start, count):
    old = db.execute("SELECT pos,aid FROM growth_cursor WHERE kind=?", (table,)).fetchone()
    pos = old[0] if old else start
    if pos:
        marker = hub.execute(f"SELECT attempt_id FROM {table} WHERE rowid=?", (pos,)).fetchone()
        require(marker and (not old or marker[0] == old[1]), "directory cursor changed")
    rows = hub.execute(f"SELECT rowid,attempt_id FROM {table} WHERE rowid>? ORDER BY rowid LIMIT ?",
                       (pos, count)).fetchall()
    if rows:
        db.executemany("INSERT OR IGNORE INTO growth_pending(kind,aid) VALUES(?,?)",
                       [(table, row[1]) for row in rows])
        db.execute("INSERT OR REPLACE INTO growth_cursor VALUES(?,?,?)", (table, *rows[-1]))
    return len(rows)


def _observe(db, hub, table, aid, folder):
    if table == "discovery_attempts":
        row = hub.execute("""SELECT attempt_id,provider,issued,expires,reported,cost,requests_max,
                              bytes_max,reason,lane FROM discovery_attempts WHERE attempt_id=?""",
                          (aid,)).fetchone()
        require(row is not None, "lost discovery grant")
        if row["lane"] != "pages" or row["provider"] is None:
            return False
        if row["reported"] is None or row["cost"] is None:
            return None
        return growth.record(db, row["provider"], dict(row, cost=decode(row["cost"])))
    row = hub.execute("""SELECT a.outcome,a.reported,a.late,a.unknown,a.requests,a.expires,t.description
                         FROM attempts a JOIN tasks t USING(task_id) WHERE a.attempt_id=?""", (aid,)).fetchone()
    require(row is not None, "lost direct report")
    if not (decode(row["description"]).get("contract") or "").startswith("directory-"):
        return False
    if row["reported"] is None:
        return None
    if row["late"] or row["unknown"] or not row["requests"] or row["reported"] >= row["expires"]:
        return False
    if db.execute("SELECT 1 FROM debits WHERE aid=?", (aid,)).fetchone():
        return False
    added = directory_watch._attempt(db, hub, aid, folder, None)
    return True if added else None


def ingest(db, frontier, folder, offsets, *, size=128, now=None):
    """Consume bounded pages without holding a live read transaction through file I/O."""
    require(db.in_transaction and len(offsets) == 2, "need growth transaction and two offsets")
    now = time.time() if now is None else now
    integer(size, 1, 1024)
    db.execute("CREATE TABLE IF NOT EXISTS growth_cursor(kind TEXT PRIMARY KEY,pos INTEGER,aid TEXT)")
    db.execute("""CREATE TABLE IF NOT EXISTS growth_pending(
        kind TEXT,aid TEXT,tries INTEGER DEFAULT 0,due REAL DEFAULT 0,error TEXT,
        PRIMARY KEY(kind,aid))""")
    db.execute("CREATE INDEX IF NOT EXISTS growth_due ON growth_pending(due)")
    added = scanned = 0
    with portal.readonly(frontier) as hub:
        hub.execute("PRAGMA trusted_schema=OFF")
        identity = portal.decode_identity(hub)
        require(isinstance(identity, list) and len(identity) == 2 and identity[0] == "recorded",
                "expected recorded Frontier")
        bind(db, "directory-tail-v1", [str(Path(frontier).resolve()), identity, list(offsets)])
        for table, start in zip(("direct_reports", "discovery_attempts"), offsets):
            scanned += _page(db, hub, table, integer(start), size)
        hub.commit()
        pending = db.execute("""SELECT kind,aid,tries FROM growth_pending WHERE due<=?
                                ORDER BY due,rowid LIMIT ?""", (now, 2*size)).fetchall()
        for kind, aid, tries in pending:
            try:
                changed = _observe(db, hub, kind, aid, Path(folder))
                error = "pending"
            except (ValueError, OSError) as exc:
                changed, error = None, type(exc).__name__
            if changed is None:
                db.execute("""UPDATE growth_pending SET tries=tries+1,due=?,error=?
                            WHERE kind=? AND aid=?""", (now + min(300, 2**min(tries, 9)), error, kind, aid))
            else:
                added += int(changed)
                db.execute("DELETE FROM growth_pending WHERE kind=? AND aid=?", (kind, aid))
    return added, scanned, dict(db.execute("SELECT coalesce(error,'queued'),count(*) FROM growth_pending GROUP BY error"))
