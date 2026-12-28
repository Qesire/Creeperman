"""Shared in-flight HTTP grants for measured origins without an explicit spacing rule.

The existing provider ledger remains the only place that debits request and
byte ceilings. Grow by a window of confirmed healthy replies; cut on pressure.
A missing/uncertain report holds its own slot through expiry, never all peers.
"""
from __future__ import annotations

from .common import require

DDL = """
CREATE TABLE IF NOT EXISTS origin_windows(
 provider TEXT PRIMARY KEY REFERENCES providers, width INTEGER NOT NULL, credit INTEGER NOT NULL,
 peak INTEGER NOT NULL, granted INTEGER NOT NULL, pressure INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS origin_grants(
 attempt TEXT PRIMARY KEY, provider TEXT REFERENCES origin_windows, deadline REAL NOT NULL);
CREATE INDEX IF NOT EXISTS origin_pending ON origin_grants(provider,deadline);
"""


def add(db, key):
    db.execute("""INSERT OR IGNORE INTO origin_windows SELECT provider,
        CASE WHEN observations>0 AND failures=0 THEN 2 ELSE 1 END,0,0,0,0
        FROM provider_feedback WHERE provider=?""", (key,))
    require(db.execute("SELECT 1 FROM origin_windows WHERE provider=?", (key,)).fetchone(),
            "missing adaptive provider")


def enable(db, providers):
    for key in providers:
        add(db, key)
    for key, in db.execute("SELECT provider FROM origin_windows").fetchall():
        if key not in providers:
            require(not db.execute("SELECT 1 FROM origin_grants WHERE provider=?", (key,)).fetchone(),
                    "drain active HTTP grants before disabling parallelism")
            db.execute("DELETE FROM origin_windows WHERE provider=?", (key,))


def reserve(db, state, key, attempt, now, expires, *, probe_timeout=None):
    window = db.execute("""SELECT w.width,f.header_rate,f.robots,f.updated,f.failures FROM origin_windows w
                           JOIN provider_feedback f USING(provider) WHERE provider=?""", (key,)).fetchone()
    if not window:
        return None
    width, rate, robots, updated, failures = window
    # A declared minimum inter-request time requires one global clock.
    if max(state["interval"], rate, robots) > 0:
        width = 1
    db.execute("DELETE FROM origin_grants WHERE provider=? AND deadline<=?", (key, now))
    count, _ = db.execute("SELECT count(*),min(deadline) FROM origin_grants WHERE provider=?", (key,)).fetchone()
    require(count < width, "provider slot unavailable")
    db.execute("INSERT INTO origin_grants VALUES(?,?,?)", (attempt, key, expires + state["interval"]))
    db.execute("""UPDATE origin_windows SET granted=granted+1,peak=max(peak,?) WHERE provider=?""",
               (count + 1, key))
    busy = until(db, key, width, now)
    # After a refusal or a full transport timeout without feedback, avoid
    # opening a whole persisted window of simultaneous cold robots GETs.
    # Reserve one real job across the fleet. A network completion replaces
    # this hint immediately. If the probe disappears, the next slot can try
    # after one socket timeout. Keep its grant and all provider floors intact.
    if (probe_timeout and width > 1 and
            (failures or (updated is not None and now - updated >= probe_timeout))):
        busy = max(busy, min(expires, now + probe_timeout))
    return busy


def until(db, key, width, now):
    # When capacity has contracted wait until there are fewer than width live
    # reservations. This projection is also consumed by existing v1 pollers.
    row = db.execute("""SELECT deadline FROM origin_grants WHERE provider=? AND deadline>?
                        ORDER BY deadline DESC LIMIT 1 OFFSET ?""", (key, now, width-1)).fetchone()
    return row[0] if row else 0


def finish(db, provider, attempt, now, *, good, bad, uncertain, floor, wait):
    row = db.execute("""SELECT g.deadline,w.width,w.credit FROM origin_grants g
        JOIN origin_windows w USING(provider) WHERE g.attempt=? AND g.provider=?""", (attempt, provider)).fetchone()
    if not row:
        return None
    deadline, width, credit = row
    if not uncertain or deadline <= now:
        db.execute("DELETE FROM origin_grants WHERE attempt=?", (attempt,))
    if bad:
        width, credit = max(1, width//2), 0
    elif good and deadline > now and not floor:
        credit += 1
        if credit >= width:
            peak = db.execute("SELECT peak FROM origin_windows WHERE provider=?", (provider,)).fetchone()[0]
            width += int(peak >= width)
            credit = 0
    if floor:
        width, credit = 1, 0
    db.execute("""UPDATE origin_windows SET width=?,credit=?,pressure=pressure+? WHERE provider=?""",
               (width, credit, int(bad), provider))
    return until(db, provider, width, now)
