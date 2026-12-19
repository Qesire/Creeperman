"""One atomic host clock for source, catalog, page and optical HTTP admission.

The source hub installs this table in the shared source ledger. Older standalone
collectors keep their existing timing until the table is present. Reservations
are scheduling facts; HTTP receipts stay in the actual producer's own table.
"""
from contextlib import closing
from datetime import datetime
import math
from pathlib import Path
import time
from urllib.parse import urlsplit

from .sqlite_runtime import connect, initialize_schema

DDL = """
CREATE TABLE IF NOT EXISTS source_http_clocks(
 host TEXT PRIMARY KEY,last_started REAL NOT NULL,next_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_http_rates(
 host TEXT PRIMARY KEY,interval REAL NOT NULL,observed_at REAL NOT NULL,
 deadline REAL NOT NULL);
CREATE TABLE IF NOT EXISTS source_http_latency(
 host TEXT PRIMARY KEY,delay REAL NOT NULL,observed_at REAL NOT NULL);
"""
PROVIDERS = {"api.crossref.org": "crossref", "api.datacite.org": "datacite", "zenodo.org": "zenodo",
             "archive.org": "ia", "doi.org": "doi", "en.wikipedia.org": "wikipedia"}


def install(db):
    initialize_schema(db, "source-http-clock", DDL, version="3")


def enabled(db):
    cursor = db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_http_clocks'")
    try:
        return cursor.fetchone() is not None
    finally:
        cursor.close()


def _stamp(value):
    try:
        return datetime.fromisoformat(value).timestamp() if value else 0
    except (ValueError, TypeError, OverflowError):
        return 0


def _historical_start(db, tables, p):
    # The started index cannot filter the URL prefixes. On a new host
    # max(started) can visit every row in timestamp order, randomly reading
    # the whole table. Read the historical attempts in table order once.
    host, last = p.hostname, 0
    if "page_requests" in tables:
        value = db.execute("SELECT max(started) FROM page_requests WHERE host=?", (host,)).fetchone()[0]
        last = max(last, _stamp(value))
    if "attempts" in tables:
        prefixes = ("https://" + p.netloc + "/", "http://" + p.netloc + "/")
        value = db.execute("""SELECT max(started) FROM attempts NOT INDEXED
            WHERE substr(url,1,length(?))=? OR substr(url,1,length(?))=?""",
            (prefixes[0], prefixes[0], prefixes[1], prefixes[1])).fetchone()[0]
        last = max(last, _stamp(value))
    return last


def seed_history(db, url):
    """Initialize an absent clock from history, without reserving a request.

    This transaction owns only the catalog writer. A racing reservation is
    authoritative and is never overwritten. reserve() still checks all rate,
    cooldown and latency policies under both writers.
    """
    p = urlsplit(url)
    if db.in_transaction:
        raise ValueError("clock bootstrap requires a separate connection")
    with db:
        db.execute("BEGIN IMMEDIATE")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if "source_http_clocks" not in tables or db.execute(
                "SELECT 1 FROM source_http_clocks WHERE host=?", (p.hostname,)).fetchone():
            return False
        last = _historical_start(db, tables, p)
        db.execute("INSERT INTO source_http_clocks(host,last_started,next_epoch) VALUES(?,?,0)", (p.hostname, last))
    return True


def reserve(db, url, delay, *, now=None, previous=0):
    """Return the delay until admission, or reserve now and return zero.

    Call before inserting this request's started receipt. ``previous`` lets an
    optical producer bootstrap its separate request ledger without copying it.
    An enclosing write transaction is respected; otherwise this call owns a
    short IMMEDIATE transaction and commits before returning.
    """
    if not enabled(db):
        return 0
    if not isinstance(delay, (int, float)) or not math.isfinite(delay) or delay < 0:
        raise ValueError("HTTP clock delay must be finite and nonnegative")
    now = time.time() if now is None else now
    p = urlsplit(url)
    host, provider = p.hostname, PROVIDERS.get(p.hostname)
    if host is None:
        raise ValueError("HTTP clock requires a host")
    owned = not db.in_transaction
    if owned:
        db.execute("BEGIN IMMEDIATE")
    try:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'").fetchall()}
        # The insert reserves the writer before any clock read even when the
        # caller supplied an existing transaction.
        new = db.execute("INSERT OR IGNORE INTO source_http_clocks VALUES(?,0,0)", (host,)).rowcount
        row = db.execute("SELECT last_started,next_epoch FROM source_http_clocks WHERE host=?", (host,)).fetchone()
        last, until = max(row[0], previous or 0), row[1]
        if new:
            last = max(last, _historical_start(db, tables, p))
        if "page_cooldown" in tables:
            value = db.execute("SELECT max(until_epoch) FROM page_cooldown WHERE host IN (?,?)", (host, p.scheme + "://" + p.netloc)).fetchone()[0]
            until = max(until, value or 0)
        if provider and "cooldown" in tables:
            value = db.execute("SELECT until_epoch FROM cooldown WHERE provider=?", (provider,)).fetchone()
            until = max(until, value[0] if value else 0)
        if provider and "catalog_rate" in tables:
            value = db.execute("SELECT max(seconds) FROM catalog_rate WHERE provider=? AND action='*'", (provider,)).fetchone()[0]
            delay = max(delay, value or 0)
        # Keep the requester's configured spacing separate from an observed
        # rate. A later response can relax the latter without cancelling a
        # real Retry-After or an explicit local interval.
        rate = (db.execute("SELECT interval,deadline FROM source_http_rates WHERE host=?", (host,)).fetchone()
                if "source_http_rates" in tables else None)
        latency = (db.execute("SELECT delay FROM source_http_latency WHERE host=?", (host,)).fetchone()
                   if "source_http_latency" in tables else None)
        effective = max(delay, rate[0] if rate else 0, latency[0] if latency else 0)
        ready = max(until, rate[1] if rate else 0, last + effective if last else 0)
        if ready > now:
            # A denied request is not a reservation. In particular, do not
            # turn a replaceable observed rate into a permanent clock floor.
            if last > row[0]:
                db.execute("UPDATE source_http_clocks SET last_started=? WHERE host=?", (last, host))
            result = ready - now
        else:
            db.execute("UPDATE source_http_clocks SET last_started=?,next_epoch=? WHERE host=?", (now, now + delay, host))
            if rate:
                db.execute("UPDATE source_http_rates SET deadline=? WHERE host=?", (now + rate[0], host))
            result = 0
        if owned:
            db.commit()
        return result
    except BaseException:
        if owned:
            db.rollback()
        raise


def observe(db, host, interval, *, observed_at=None, started=0):
    """Share a real response's rate, including its immediate admission deadline.

    The newest observation replaces the prior rate; replaying an older durable
    receipt cannot restore an obsolete limit. Explicit cooldowns live in the
    clock table and survive rate relaxation.
    """
    if not enabled(db):
        return
    if not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval <= 0:
        raise ValueError("observed HTTP interval must be finite and positive")
    observed_at = time.time() if observed_at is None else observed_at
    owned = not db.in_transaction
    if owned:
        db.execute("BEGIN IMMEDIATE")
    try:
        db.execute("INSERT OR IGNORE INTO source_http_clocks VALUES(?,?,0)", (host, started or 0))
        db.execute("UPDATE source_http_clocks SET last_started=max(last_started,?) WHERE host=?", (started or 0, host))
        last = db.execute("SELECT last_started FROM source_http_clocks WHERE host=?", (host,)).fetchone()[0]
        db.execute("""INSERT INTO source_http_rates VALUES(?,?,?,?) ON CONFLICT(host)
            DO UPDATE SET interval=excluded.interval,observed_at=excluded.observed_at,deadline=excluded.deadline
            WHERE excluded.observed_at>=source_http_rates.observed_at""",
            (host, interval, observed_at, last + interval if last else 0))
        if owned:
            db.commit()
    except BaseException:
        if owned:
            db.rollback()
        raise


def observe_latency(db, url, headers, *, success):
    """Update the shared host delay from response-header latency at target concurrency one.

    Body reads and parsing are outside the sample. Only a complete success can
    lower the average, and independent configured/server delays still apply.
    """
    latency = getattr(headers, "latency", None)
    observed_at = getattr(headers, "observed_at", None)
    if (latency is None or observed_at is None or not math.isfinite(latency) or latency < 0
            or not math.isfinite(observed_at)):
        return
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_http_latency'").fetchone() is None:
        return
    target = min(60, latency)
    db.execute("""INSERT INTO source_http_latency VALUES(?,?,?) ON CONFLICT(host) DO UPDATE SET
        delay=CASE WHEN ? THEN (delay+excluded.delay)/2 ELSE max(delay,(delay+excluded.delay)/2) END,
        observed_at=excluded.observed_at WHERE excluded.observed_at>source_http_latency.observed_at""",
        (urlsplit(url).hostname, target, observed_at, success))


def defer(db, host, until):
    if not enabled(db):
        return
    with db:
        db.execute("""INSERT INTO source_http_clocks VALUES(?,0,?) ON CONFLICT(host)
            DO UPDATE SET next_epoch=max(next_epoch,excluded.next_epoch)""", (host, until))


def reserve_path(path, url, delay, *, now=None, previous=0):
    if path is None or not Path(path).is_file():
        return 0
    with closing(connect(path)) as db:
        return reserve(db, url, delay, now=now, previous=previous)


def defer_path(path, host, until):
    if path is not None and Path(path).is_file():
        with closing(connect(path)) as db:
            defer(db, host, until)
