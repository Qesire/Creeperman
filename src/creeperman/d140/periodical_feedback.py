"""Incremental, read-only Frontier diagnostics and offline, leaseable investigation tickets."""
from __future__ import annotations

import json
import time
from itertools import chain
from pathlib import Path

from . import portal
from .common import (KINDS, bind, database, digest, fingerprint, identifier, integer, require,
                     save, seconds as timestamp, uid)


SCHEMA = "d140.periodical-diagnostics.v1"
_DDL = """
CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, cursor INTEGER NOT NULL, anchor TEXT);
INSERT OR IGNORE INTO progress VALUES(1,0,NULL);
CREATE TABLE IF NOT EXISTS waiting(position INTEGER PRIMARY KEY, attempt TEXT NOT NULL, checked REAL NOT NULL);
CREATE INDEX IF NOT EXISTS oldest_check ON waiting(checked,position);
CREATE TABLE IF NOT EXISTS totals(
 category TEXT,reason TEXT,n INTEGER,requests INTEGER,bytes INTEGER,elapsed_ms INTEGER,
 PRIMARY KEY(category,reason)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS hourly(
 hour INTEGER,parser TEXT,category TEXT,n INTEGER,requests INTEGER,bytes INTEGER,elapsed_ms INTEGER,
 PRIMARY KEY(hour,parser,category)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS tickets(
 ticket TEXT PRIMARY KEY,scope TEXT NOT NULL,state TEXT NOT NULL,category TEXT,reason TEXT,
 series TEXT,parser TEXT,task TEXT,attempt TEXT,report TEXT,first REAL,last REAL,
 n INTEGER,requests INTEGER,bytes INTEGER,elapsed_ms INTEGER,
 agent TEXT,lease TEXT,claimed REAL,expires REAL,receipt TEXT,resolved REAL);
CREATE UNIQUE INDEX IF NOT EXISTS open_scope ON tickets(scope) WHERE state='OPEN';
CREATE UNIQUE INDEX IF NOT EXISTS leased_scope ON tickets(scope) WHERE state='LEASED';
CREATE INDEX IF NOT EXISTS queue ON tickets(state,n DESC,requests DESC,bytes DESC,first,ticket);
CREATE INDEX IF NOT EXISTS expiry ON tickets(state,expires);
"""
_ROWS = """
 SELECT a.rowid AS position,a.attempt_id,a.task_id,a.reported,a.reason,a.outcome,a.requests,
        a.bytes,a.elapsed_ms,a.unknown,a.late,a.report_hash,t.parser_version,
        json_extract(t.description,'$.edition.series') AS series
 FROM attempts a CROSS JOIN tasks t ON t.task_id=a.task_id
"""
_DELIVERY = {
    "legacy": "replay_retained_metadata",
    "publication": "publication_equivalence_fixture",
    "access": "review_source_permissions",
    "integrity": "verify_original_and_receipt",
    "ocr": "inspect_public_ocr_inventory",
    "metadata": "validate_edition_metadata",
    "transport": "review_provider_telemetry",
    "grant": "reconcile_request_budget",
    "late": "inspect_lease_timing",
    "unknown": "reconcile_uncertain_debit",
    "other": "classify_retained_attempt",
}


def category(outcome, reason, *, late=False, unknown=False):
    if unknown:
        return "unknown"
    if late:
        return "late"
    if outcome == "complete":
        return "complete"
    if reason == "invalid_or_restricted_edition":
        return "legacy"
    if reason.startswith("periodical_publication_") or reason == "periodical_later_volume":
        return "publication"
    if reason in ("periodical_restricted", "periodical_dark", "periodical_unavailable",
                  "periodical_ocr_private", "periodical_collection_excluded", "robots_denied",
                  "service_backoff_401", "service_backoff_403", "redirect_outside_grant"):
        return "access"
    if "checksum" in reason or reason in ("periodical_identifier_mismatch", "periodical_retained_ocr_mismatch",
                                         "periodical_ocr_unsafe_path", "periodical_ambiguous_or_nontext_ocr"):
        return "integrity"
    if "grant" in reason or reason == "periodical_ocr_exceeds_grant":
        return "grant"
    if reason.startswith(("periodical_ocr_", "ocr_label_")):
        return "ocr"
    if reason.startswith("periodical_"):
        return "metadata"
    if reason.startswith(("source_http_", "service_backoff_", "network_", "robots_")):
        return "transport"
    return "other"


def _ticket(row):
    observed = dict(category=row["category"], reason=row["reason"], series=row["series"],
                    parser_version=row["parser"], task_id=row["task"], attempt_id=row["attempt"],
                    report_sha256=row["report"], first_reported=row["first"], last_reported=row["last"],
                    attempts=row["n"], requests=row["requests"], bytes=row["bytes"], elapsed_ms=row["elapsed_ms"])
    return dict(ticket=row["ticket"], kind="periodical_diagnosis", scope=row["scope"], observed=observed,
                deliverable=_DELIVERY[row["category"]], state=row["state"],
                network=False, requeue=False, settlement=False)


def _add(counts, requests, size, elapsed):
    counts[0] += 1
    counts[1] += requests
    counts[2] += size
    counts[3] += elapsed


def _aggregate(owner, kind, rows, now):
    """Prepare one immutable episode of diagnostics without holding any database lock."""
    totals, hourly, work = {}, {}, {}
    waiting = []
    for r in rows:
        if r["series"] is None:
            continue
        reported = r["reported"]
        if reported is None:
            waiting.append((r["position"], r["attempt_id"], now))
            continue
        reason = r["reason"] or "unspecified"
        # A malformed error string must never turn a diagnostic into a command or expose a URL.
        if not (reason.isascii() and len(reason) <= 96 and reason.replace("_", "").isalnum()):
            reason = "unclassified"
        group = category(r["outcome"], reason, late=r["late"], unknown=r["unknown"])
        requests, size, elapsed = r["requests"] or 0, r["bytes"] or 0, r["elapsed_ms"] or 0
        bucket = (int(reported // 3600), r["parser_version"], group)
        _add(totals.setdefault((group, reason), [0, 0, 0, 0]), requests, size, elapsed)
        _add(hourly.setdefault(bucket, [0, 0, 0, 0]), requests, size, elapsed)
        if group != "complete":
            key = (group, reason, r["series"], r["parser_version"])
            stats = work.get(key)
            if stats is None:
                stats = work[key] = [r, reported, reported, [0, 0, 0, 0]]
            stats[1], stats[2] = min(stats[1], reported), max(stats[2], reported)
            _add(stats[3], requests, size, elapsed)
    tickets = []
    for fields, (row, first, last, counts) in work.items():
        scope = fingerprint([SCHEMA, owner, kind, fields])
        ticket = fingerprint([scope, row["attempt_id"]])
        tickets.append((ticket, scope, *fields, row["task_id"], row["attempt_id"],
                        row["report_hash"], first, last, *counts))
    return waiting, [(*k, *v) for k, v in totals.items()], [(*k, *v) for k, v in hourly.items()], tickets


def _apply(cache, pending, totals, hourly, tickets):
    cache.executemany("INSERT OR REPLACE INTO waiting VALUES(?,?,?)", pending)
    cache.executemany("""INSERT INTO totals VALUES(?,?,?,?,?,?)
            ON CONFLICT(category,reason) DO UPDATE SET n=n+excluded.n,requests=requests+excluded.requests,
            bytes=bytes+excluded.bytes,elapsed_ms=elapsed_ms+excluded.elapsed_ms""", totals)
    cache.executemany("""INSERT INTO hourly VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(hour,parser,category) DO UPDATE SET n=n+excluded.n,requests=requests+excluded.requests,
            bytes=bytes+excluded.bytes,elapsed_ms=elapsed_ms+excluded.elapsed_ms""", hourly)
    cache.executemany("""INSERT INTO tickets(ticket,scope,state,category,reason,series,parser,task,attempt,report,
            first,last,n,requests,bytes,elapsed_ms) VALUES(?,?,'OPEN',?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(scope) WHERE state='OPEN' DO UPDATE SET
            n=n+excluded.n, requests=requests+excluded.requests,bytes=bytes+excluded.bytes,
            elapsed_ms=elapsed_ms+excluded.elapsed_ms,first=min(first,excluded.first),last=max(last,excluded.last)""",
            tickets)


def _position(cache, limit):
    cursor, anchor = cache.execute("SELECT cursor,anchor FROM progress WHERE id=1").fetchone()
    # A long transfer must not keep later attempts out of the projection.
    waiting = dict(cache.execute("SELECT position,attempt FROM waiting ORDER BY checked,position LIMIT ?",
                                 (min(limit, 256),)))
    return cursor, anchor, waiting


def _advance(cache, frontier, owner, kind, now, limit):
    cursor, anchor, waiting = _position(cache, limit)
    updates = []
    with portal.readonly(frontier) as front:
        source = front.execute("SELECT value FROM identity WHERE name='frontier-v1'").fetchone()
        identity = json.loads(source[0]) if source else None
        require(identity and identity[0] == kind, "different Frontier data kind")
        if cursor:
            row = front.execute("SELECT attempt_id FROM attempts WHERE rowid=?", (cursor,)).fetchone()
            require(row and row[0] == anchor, "different Frontier attempt history")
        target = front.execute("SELECT coalesce(max(rowid),0) FROM attempts").fetchone()[0]
        if waiting:
            placeholders = ",".join("?" for _ in waiting)
            updates = front.execute(_ROWS + f" WHERE a.rowid IN ({placeholders})", tuple(waiting)).fetchall()
            require(len(updates) == len(waiting) and all(waiting[r["position"]] == r["attempt_id"] for r in updates),
                    "different pending attempt history")
        rows = front.execute(_ROWS + " WHERE a.rowid>? ORDER BY a.rowid LIMIT ?", (cursor, limit)).fetchall()
    # Merge in the v1 order. The first observed attempt remains the identity
    # of each ticket even when a waiting report and fresh results share a scope.
    batches = _aggregate(owner, kind, chain(updates, rows), now)
    cache.execute("BEGIN IMMEDIATE")
    bind(cache, SCHEMA, [owner, kind, identity])
    require(_position(cache, limit) == (cursor, anchor, waiting), "concurrent diagnostic projection")
    cache.executemany("DELETE FROM waiting WHERE position=?", ((p,) for p in waiting))
    _apply(cache, *batches)
    if rows:
        cursor, anchor = rows[-1]["position"], rows[-1]["attempt_id"]
        cache.execute("UPDATE progress SET cursor=?,anchor=? WHERE id=1", (cursor, anchor))
    return dict(cursor=cursor, target=target, pending=cursor < target,
                awaiting_report=cache.execute("SELECT count(*) FROM waiting").fetchone()[0])


def refresh(path, frontier, owner, kind, output, *, now, limit=8192, top=32):
    """One bounded incremental page. Only the diagnostic projection and its JSON snapshot are written."""
    require(owner and kind in KINDS, "invalid diagnostic owner or data kind")
    require(len({Path(p).resolve() for p in (path, frontier, output)}) == 3, "separate diagnostics paths required")
    integer(limit, 1, 65536)
    integer(top, 1, 512)
    timestamp(now)
    with database(path, schema=_DDL) as cache:
        step = _advance(cache, frontier, owner, kind, now, limit)
        counts = [dict(r) for r in cache.execute("""SELECT category,reason,n AS attempts,requests,bytes,elapsed_ms
                                                  FROM totals ORDER BY n DESC,category,reason""")]
        hour = int(now // 3600)
        recent = [dict(r) for r in cache.execute("""SELECT parser AS parser_version,category,
                 sum(n) AS attempts,sum(requests) AS requests,sum(bytes) AS bytes,sum(elapsed_ms) AS elapsed_ms
                 FROM hourly WHERE hour BETWEEN ? AND ? GROUP BY parser,category ORDER BY parser,category""",
                 (hour-23, hour))]
        tickets = [_ticket(r) for r in cache.execute("""SELECT * FROM tickets WHERE state='OPEN'
                       ORDER BY n DESC,requests DESC,bytes DESC,first,ticket LIMIT ?""", (top,))]
        state = {s: n for s, n in cache.execute(
            "SELECT state,count(*) FROM tickets WHERE state IN ('OPEN','LEASED') GROUP BY state")}
        head = dict(**step, attempts=sum(c["attempts"] for c in counts),
                    open_tickets=state.get("OPEN", 0), leased_tickets=state.get("LEASED", 0))
    report = dict(schema=SCHEMA, data_kind=kind, authority=owner, at=now, **head, counts=counts, tickets=tickets,
                  recent=dict(since=(hour-23)*3600, through=now, by_parser=recent))
    save(Path(output), report, replace=True)
    return dict(state="published", **head, sha256=fingerprint(report))


def tick(controller):
    from .cli import Node
    front = Node(controller.fcfg)
    require(front.role == "frontier" and front.kind == controller.node.kind, "wrong frontier")
    folder = controller.status.parent
    return refresh(folder / "periodical-feedback.sqlite", front.root / "frontier.sqlite",
                   controller.owner["authority"], front.kind, folder / "periodical-diagnostics.json", now=time.time())


def claim(path, agent, *, now, seconds=900):
    """One offline investigation per scope. A new observation during review opens a successor."""
    require(Path(path).is_file(), "diagnostics have not been projected")
    identifier(agent)
    timestamp(now)
    integer(seconds, 1)
    with database(path, write=True) as db:
        row = db.execute("SELECT * FROM tickets WHERE state='LEASED' AND expires<=? ORDER BY expires,ticket LIMIT 1",
                         (now,)).fetchone()
        if row is None:
            row = db.execute("""SELECT * FROM tickets t WHERE state='OPEN' AND NOT EXISTS
                (SELECT 1 FROM tickets l WHERE l.state='LEASED' AND l.scope=t.scope)
                ORDER BY n DESC,requests DESC,bytes DESC,first,ticket LIMIT 1""").fetchone()
        if row is None:
            return None
        lease = uid()
        db.execute("UPDATE tickets SET state='LEASED',agent=?,lease=?,claimed=?,expires=? WHERE ticket=?",
                   (agent, lease, now, now + seconds, row["ticket"]))
        return {**_ticket(row), "state": "LEASED", "lease": lease, "agent": agent, "expires": now + seconds}


def resolve(path, ticket, lease, receipt_sha256, *, now):
    """Record an investigation receipt, never an approval, source retry or ledger decision."""
    require(Path(path).is_file(), "diagnostics have not been projected")
    timestamp(now)
    digest(receipt_sha256)
    with database(path, write=True) as db:
        row = db.execute("SELECT * FROM tickets WHERE ticket=? AND lease=?", (digest(ticket), identifier(lease))).fetchone()
        require(row is not None, "unknown or superseded diagnostic lease")
        if row["state"] == "DONE":
            require(row["receipt"] == receipt_sha256, "conflicting diagnostic receipt")
        else:
            require(row["state"] == "LEASED" and row["claimed"] <= now < row["expires"], "expired diagnostic lease")
            db.execute("UPDATE tickets SET state='DONE',receipt=?,resolved=? WHERE ticket=?", (receipt_sha256, now, ticket))
        return dict(ticket=ticket, state="DONE", receipt_sha256=receipt_sha256)
