"""Stream finalized CDXJ shards through a disk-local replica and a durable Hub inbox."""
import argparse
from datetime import datetime, timezone
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
import hashlib
import io
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import sys
import threading
import time

from . import replica_inbox, replica_transfer as transfer
from .baseline_index import BaselineIndex
from .core import canonical
from .locking import collector_lock

RECONCILE = 60.0
POLL_RECONCILE = 1.0


class Heartbeat:
    """Publish supervision state without converting idle polls into work."""
    def __init__(self, path, role, scope):
        self.path = Path(path) if path is not None else None
        self.role, self.scope = role, str(scope)
        self.started = datetime.now(timezone.utc).isoformat()
        self.previous_counts = None
        self.last_written = 0
        self.last_state = None
        self.last_progress = None
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = None
        self.latest = None
        if self.path is not None and self.path.is_file():
            try:
                previous = json.loads(self.path.read_bytes())
                if previous.get("role") == role and previous.get("scope") == self.scope:
                    self.last_progress = previous.get("last_progress_utc")
            except (OSError, ValueError):
                pass

    def __enter__(self):
        if self.path is not None:
            def pulse():
                while not self.stop.wait(1):
                    with self.lock:
                        self._publish()
            self.thread = threading.Thread(target=pulse, name=self.role + "-heartbeat", daemon=True)
            self.thread.start()
        return self

    def __exit__(self, kind, error, traceback):
        self.stop.set()
        if self.thread is not None:
            self.thread.join()
        if kind is not None:
            self.update({**(self.latest or {}), "error": str(error)},
                        "stopped" if kind is KeyboardInterrupt else "failed", force=True)

    def _publish(self):
        if self.path is None or self.latest is None:
            return
        # Only liveness changes during a long pack or review. A still-running
        # CPU operation does not establish another committed result.
        report = {**self.latest, "updated_utc": datetime.now(timezone.utc).isoformat()}
        from .optical_watch import publish
        publish(self.path, report)
        self.last_written = time.monotonic()
        self.last_state = report["state"]

    def update(self, stats, state=None, *, force=False):
        with self.lock:
            state = state or stats.get("state", "waiting")
            now = time.time()
            counts = tuple(stats.get(key, 0) for key in ("packed", "confirmed", "accepted", "reused"))
            if self.previous_counts is not None and counts != self.previous_counts:
                self.last_progress = datetime.fromtimestamp(now, timezone.utc).isoformat()
            self.previous_counts = counts
            active_states = ("packing", "sending", "processing")
            report = {**stats, "role": self.role, "scope": self.scope, "pid": os.getpid(),
                      "state": state, "started_utc": self.started,
                      "updated_utc": datetime.fromtimestamp(now, timezone.utc).isoformat(),
                      "last_progress_utc": self.last_progress,
                      "work_active": state in active_states}
            self.latest = report
            changed_activity = (state in active_states) != (self.last_state in active_states)
            if self.path is not None and (force or changed_activity or time.monotonic() - self.last_written >= 1):
                self._publish()
            return report


class InboxWake(threading.Event):
    """Wake the reviewer with a bounded list of just-published content addresses."""
    def __init__(self):
        super().__init__()
        self.guard = threading.Lock()
        self.names = deque()
        self.overflow = False

    def published(self, digest):
        with self.guard:
            if len(self.names) < 256:
                self.names.append(digest)
            else:
                self.overflow = True
            self.set()

    def pop(self):
        with self.guard:
            name = self.names.popleft() if self.names else None
            overflow, self.overflow = self.overflow, False
            if not self.names:
                self.clear()
            return name, overflow


class DirectoryFeed:
    """Yield entries without a listing barrier. Rescan on rename or periodic reconciliation."""
    def __init__(self, directory, once, *, notifications=False):
        self.directory = directory
        self.once = once
        self.notifications = notifications
        self.entries = None
        self.signature = None
        self.reconcile_at = 0
        self.completed = False

    def next(self):
        if self.entries is None:
            if self.once and self.completed:
                return None
            now = time.monotonic()
            if self.notifications and now < self.reconcile_at:
                return None
            meta = self.directory.stat()
            signature = (meta.st_dev, meta.st_ino, meta.st_mtime_ns)
            if signature == self.signature and now < self.reconcile_at:
                return None
            self.entries = os.scandir(self.directory)
            self.signature = signature
            # A directory timestamp is a hint, not a portable change journal.
            # Without publication notifications, an unchanged Windows/mounted
            # directory timestamp must not hide a completed packet for a minute.
            # Keep the longer full reconciliation only for notified consumers.
            interval = RECONCILE if self.notifications else POLL_RECONCILE
            self.reconcile_at = time.monotonic() + interval
            self.completed = False
        entry = next(self.entries, None)
        if entry is None:
            self.close()
            self.completed = True
        return entry

    def close(self):
        if self.entries is not None:
            self.entries.close()
            self.entries = None


def _state_dir(state, *scope):
    # Different sources, baseline generations and Hub destinations need their own delivery receipts.
    key = hashlib.sha256(canonical([str(x) for x in scope])).hexdigest()
    path = state / key
    path.mkdir(parents=True, exist_ok=True)
    return path


def _connect(state):
    db = sqlite3.connect(state / "stream.sqlite")
    db.execute("PRAGMA journal_mode=WAL")
    return db


def _stamp(path):
    meta = path.lstat()
    if not stat.S_ISREG(meta.st_mode):
        raise ValueError("expected a regular published file")
    return json.dumps(transfer._stat_id(meta))


def _error(stage, name, exc):
    print(json.dumps({"stage": stage, "file": name, "error": str(exc)}), file=sys.stderr, flush=True)


def _retry(attempts):
    return time.time() + min(60, 2 ** min(attempts, 6))


def _stopped(stop):
    if stop is None:
        return False
    if isinstance(stop, Path):
        return stop.exists()
    return stop() if callable(stop) else stop.is_set()


def _hash(body):
    return hashlib.sha256(body).hexdigest()


def _restore_packet(path, directory, db, index, authority, source_id, family):
    # A queued derived file can be regenerated even while the window is full.
    # Only publish bytes matching the previously journaled address.
    digest = path.name.split(".")[0]
    for (name,) in db.execute("SELECT name FROM sources WHERE digest=?", (digest,)):
        try:
            source = directory / name
            _stamp(source)
            body, _ = transfer._encode_shard(source, authority, source_id, family, index)
            if _hash(body) == digest:
                replica_inbox.receive(path.parent, digest, io.BytesIO(body), len(body))
                return
        except (OSError, ValueError):
            continue


def _pack_one(path, db, outbox, index, authority, source_id, family, stats):
    # Mark this identity only after its complete packet exists or was already confirmed by the Hub.
    version = ""
    try:
        version = _stamp(path)
        seen = db.execute("SELECT version, retry FROM sources WHERE name=?", (path.name,)).fetchone()
        if seen and seen[0] == version and (seen[1] == 0 or seen[1] > time.time()):
            return
        body, _ = transfer._encode_shard(path, authority, source_id, family, index)
        digest = _hash(body)
        if _stamp(path) != version:
            raise ValueError("shard replaced during packing")
        sent = db.execute("SELECT delivered FROM packets WHERE digest=?", (digest,)).fetchone()
        if not sent or not sent[0]:
            # Finish the local file and its directory entry before committing the source checkpoint.
            replica_inbox.receive(outbox, digest, io.BytesIO(body), len(body))
        with db:
            db.execute("INSERT OR IGNORE INTO packets(digest) VALUES (?)", (digest,))
            db.execute("INSERT OR REPLACE INTO sources VALUES (?,?,0,?)", (path.name, version, digest))
        stats["packed"] += 1
    except (OSError, ValueError) as exc:
        with db:
            db.execute("INSERT OR REPLACE INTO sources VALUES (?,?,?,NULL)", (path.name, version, _retry(4)))
        stats["pack_errors"] += 1
        _error("pack", path.name, exc)


def _worker_loop(directory, state, authority, source_id, family, index, hub, *, once, stop, poll, window, heartbeat=None):
    outbox = state / "outbox"
    outbox.mkdir(exist_ok=True)
    stats = {"packed": 0, "pack_errors": 0, "send_errors": 0, "confirmed": 0, "body_bytes": 0,
             "uploaded": 0, "skipped": 0, "reconciled": 0, "retries": 0}
    beat = Heartbeat(heartbeat, "replica-worker", state)
    beat.update(stats, "starting", force=True)
    with beat, closing(_connect(state)) as db, closing(DirectoryFeed(directory, once)) as feed, ThreadPoolExecutor(1) as sender:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS sources(name TEXT PRIMARY KEY, version TEXT NOT NULL, retry REAL NOT NULL, digest TEXT);
            CREATE INDEX IF NOT EXISTS source_packet ON sources(digest);
            CREATE TABLE IF NOT EXISTS packets(digest TEXT PRIMARY KEY, delivered INTEGER NOT NULL DEFAULT 0,
                retry REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS ready ON packets(retry) WHERE delivered=0;
        """)
        # A process can stop after publishing the file but before journaling it, or after journaling
        # the Hub receipt but before local cleanup. Recover both boundaries without reading old sources.
        with db, os.scandir(outbox) as entries:
            for entry in entries:
                match = transfer.PACKET_NAME.fullmatch(entry.name)
                if match:
                    db.execute("INSERT OR IGNORE INTO packets(digest) VALUES (?)", (match[1],))
                    if db.execute("SELECT delivered FROM packets WHERE digest=?", (match[1],)).fetchone()[0]:
                        Path(entry.path).unlink(missing_ok=True)
        pending = db.execute("SELECT count(*) FROM packets WHERE delivered=0").fetchone()[0]
        stats["peak_pending_packets"] = pending
        future = None
        while True:
            stopping = _stopped(stop)
            if future is not None and (future.done() or stopping):
                try:
                    future.result()
                except (OSError, RuntimeError, ValueError) as exc:
                    hub.close()
                    stats["send_errors"] += 1
                    _error("deliver", path.name, exc)
                    with db:
                        db.execute("UPDATE packets SET retry=?,attempts=attempts+1 WHERE digest=?", (_retry(attempts), digest))
                else:
                    with db:
                        db.execute("UPDATE packets SET delivered=1, retry=0 WHERE digest=?", (digest,))
                    path.unlink(missing_ok=True)
                    stats["confirmed"] += 1
                    pending -= 1
                future = None
            if stopping:
                break
            if future is None and pending:
                row = db.execute("SELECT digest,attempts FROM packets WHERE delivered=0 AND retry<=? "
                                 "ORDER BY retry,rowid LIMIT 1", (time.time(),)).fetchone()
                if row:
                    digest, attempts = row
                    path = outbox / (digest + ".cdxr.gz")
                    if not path.exists():
                        _restore_packet(path, directory, db, index, authority, source_id, family)
                    future = sender.submit(replica_inbox._deliver_one, hub, path, stats, 1, 0)
            if pending < window:
                entry = feed.next()
                if entry is not None:
                    if os.path.normcase(entry.name).endswith(".cdxj"):
                        beat.update({**stats, "pending": pending, "scan_complete": feed.completed}, "packing")
                        _pack_one(Path(entry.path), db, outbox, index, authority, source_id, family, stats)
                        pending = db.execute("SELECT count(*) FROM packets WHERE delivered=0").fetchone()[0]
                        stats["peak_pending_packets"] = max(pending, stats["peak_pending_packets"])
                    continue
            beat.update({**stats, "pending": pending, "scan_complete": feed.completed},
                        "sending" if future is not None else "retry_wait" if pending else "waiting_for_source")
            if once and future is None and (feed.completed or pending >= window):
                break
            if future is not None:
                wait((future,), timeout=poll)
            else:
                time.sleep(poll)
        # An operator can also resolve a rejected input by withdrawing it.
        deferred = sum((directory / name).exists() for (name,) in db.execute("SELECT name FROM sources WHERE retry>0"))
        result = {**stats, "pending": pending, "pack_deferred": deferred, "scan_complete": feed.completed}
        beat.update(result, "completed_once" if once else "stopped", force=True)
        return result


def worker(directory, baseline, audit, model, source_id, origin_family, hub, token, *,
           state=None, index_dir=None, once=False, stop=None, poll=0.5, window=8, heartbeat=None):
    from .optical_worker import Hub
    if type(window) is not int or window < 1:
        raise ValueError("window must be a positive number of unconfirmed disk packets")
    transfer._identity(source_id, origin_family)
    directory = Path(directory).resolve(strict=True)
    authority, annual = transfer._binding(baseline, audit, model)
    with closing(Hub(hub, token, {})) as connection:
        root = state or directory.parent / "replica-stream"
        journal = _state_dir(root, "worker", directory, authority, source_id, origin_family, connection.origin)
        with collector_lock(journal / "worker"), BaselineIndex(baseline, annual, index_dir or root / "baseline-index") as index:
            return _worker_loop(directory, journal, authority, source_id, origin_family, index, connection,
                                once=once, stop=stop, poll=poll, window=window, heartbeat=heartbeat)


def _discover_packet(path, db):
    match = transfer.PACKET_NAME.fullmatch(path.name)
    if not match:
        return 0
    try:
        version = _stamp(path)
    except (OSError, ValueError) as exc:
        _error("inbox", path.name, exc)
        return 0
    prior = db.execute("SELECT version,pending FROM packets WHERE digest=?", (match[1],)).fetchone()
    if prior and prior[0] == version:
        return 0
    with db:
        db.execute("""INSERT INTO packets(digest,version) VALUES (?,?)
            ON CONFLICT(digest) DO UPDATE SET version=excluded.version, pending=1, retry=0, attempts=0
            WHERE packets.version!=excluded.version""", (match[1], version))
    return int(not prior or not prior[1])


def _review_one(row, directory, config, out, db, stats, snapshot):
    digest, retained, attempts = row
    path = directory / (digest + ".cdxr.gz")
    try:
        # Keep retractions possible even after a completed inbox file has been archived.
        if not path.exists() and retained:
            path = Path(retained)
        _stamp(path)
        receipt, reused = transfer._admit(path, config, out, digest)
        actual = json.dumps([receipt["authority"], receipt["reviewed_sha256"]])
        keys = set()
        if actual == snapshot:
            fingerprint = hashlib.sha256()
            with Path(receipt["pending_path"]).open("rb") as pending:
                for line in pending:
                    fingerprint.update(line)
                    record = json.loads(line)
                    keys.add((record["observed_year"], record["hostname"]))
            if fingerprint.hexdigest() != receipt["pending_sha256"] or len(keys) != receipt["pending_host_years"]:
                raise ValueError("pending review keys differ from their receipt")
    except Exception as exc:
        stats["errors"] += 1
        _error("review", path.name, exc)
        with db:
            db.execute("UPDATE packets SET retry=?,attempts=attempts+1 WHERE digest=?", (_retry(attempts), digest))
    else:
        # A can change and change back between polls; mark only the snapshot actually admitted.
        rows_delta = keys_delta = 0
        with db:
            if actual == snapshot:
                # Replace this packet's contribution to the CURRENT review view.
                # Replayed packets and different packets containing the same
                # hostname-year never increment the exact key count twice.
                old_keys = set(db.execute("SELECT year,hostname FROM review_packet_keys WHERE digest=?", (digest,)))
                lost, gained = old_keys - keys, keys - old_keys
                db.executemany("DELETE FROM review_packet_keys WHERE digest=? AND year=? AND hostname=?",
                               ((digest, year, host) for year, host in lost))
                db.executemany("UPDATE review_host_years SET packets=packets-1 WHERE year=? AND hostname=?", lost)
                removed = db.executemany("DELETE FROM review_host_years WHERE year=? AND hostname=? AND packets=0", lost).rowcount
                added = db.executemany("INSERT OR IGNORE INTO review_host_years VALUES(?,?,0)", gained).rowcount
                db.executemany("UPDATE review_host_years SET packets=packets+1 WHERE year=? AND hostname=?", gained)
                db.executemany("INSERT INTO review_packet_keys VALUES(?,?,?)", ((digest, year, host) for year, host in gained))
                prior = db.execute("SELECT raw_rows FROM review_packet_counts WHERE digest=?", (digest,)).fetchone()
                rows_delta = receipt["pending_rows"] - (prior[0] if prior else 0)
                keys_delta = added - removed
                db.execute("INSERT OR REPLACE INTO review_packet_counts VALUES(?,?,?)",
                           (digest, receipt["pending_rows"], len(keys)))
            db.execute("UPDATE packets SET pending=?,retry=?,attempts=0,retained=? WHERE digest=?",
                       (actual != snapshot, 0 if actual == snapshot else time.time()+0.5, receipt["packet_path"], digest))
        stats["reused" if reused else "accepted"] += 1
        stats["pending_rows"] += rows_delta
        stats["pending_host_years"] += keys_delta
        stats["duplicate_pending_rows"] = stats["pending_rows"] - stats["pending_host_years"]
        stats["pending"] -= int(actual == snapshot)


def _review_counts(db, stats):
    rows = db.execute("SELECT coalesce(sum(raw_rows),0) FROM review_packet_counts").fetchone()[0]
    keys = db.execute("SELECT count(*) FROM review_host_years").fetchone()[0]
    stats.update(pending_rows=rows, pending_host_years=keys, duplicate_pending_rows=rows - keys,
                 qualified_new_host_years=None, qualified_new_eed=None,
                 metrics_scope="current_reviewed_snapshot")


def hub(directory, config, *, out=None, state=None, once=False, stop=None, wake=None, poll=0.5, progress=None, heartbeat=None):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    node = Path(config["state"])
    out = (out or node / "replica-review").resolve()
    journal = _state_dir(state or node / "replica-stream", "hub", directory, out, node.resolve())
    pointer = Path(config["reviewed_pointer"])
    stats = {"accepted": 0, "reused": 0, "pending_rows": 0, "errors": 0}
    beat = Heartbeat(heartbeat, "replica-hub", journal)
    beat.update(stats, "starting", force=True)
    notifications = isinstance(wake, InboxWake)
    with beat, collector_lock(journal / "hub"), closing(_connect(journal)) as db, closing(DirectoryFeed(directory, once, notifications=notifications)) as feed:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS packets(digest TEXT PRIMARY KEY, version TEXT NOT NULL, retained TEXT,
                pending INTEGER NOT NULL DEFAULT 1, retry REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS ready ON packets(retry) WHERE pending=1;
            CREATE TABLE IF NOT EXISTS ledger(id INTEGER PRIMARY KEY, signature TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS review_packet_counts(
                digest TEXT PRIMARY KEY, raw_rows INTEGER NOT NULL, host_years INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS review_packet_keys(
                digest TEXT NOT NULL, year INTEGER NOT NULL, hostname TEXT NOT NULL,
                PRIMARY KEY(digest,year,hostname)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS review_host_years(
                year INTEGER NOT NULL, hostname TEXT NOT NULL, packets INTEGER NOT NULL,
                PRIMARY KEY(year,hostname)) WITHOUT ROWID;
        """)
        with db:
            # Upgrade retained receipts locally; no source request is repeated.
            db.execute("""UPDATE packets SET pending=1,retry=0 WHERE pending=0
                AND NOT EXISTS(SELECT 1 FROM review_packet_counts c WHERE c.digest=packets.digest)""")
        _review_counts(db, stats)
        next_check = 0
        pointer_ok = False
        stats["pending"] = db.execute("SELECT count(*) FROM packets WHERE pending=1").fetchone()[0]
        reported_idle = None
        while not _stopped(stop):
            if notifications and wake.is_set():
                digest, overflow = wake.pop()
                if digest:
                    stats["pending"] += _discover_packet(directory / (digest + ".cdxr.gz"), db)
                if overflow:
                    feed.reconcile_at = 0
            elif wake is not None and wake.is_set():
                wake.clear()
                feed.reconcile_at = 0
            if time.monotonic() >= next_check:
                next_check = time.monotonic() + poll
                try:
                    binding = json.loads(pointer.read_bytes())
                    snapshot = json.dumps([binding["authority"], binding["sha256"]])
                except (KeyError, OSError, ValueError) as exc:
                    _error("ledger", pointer.name, exc)
                    pointer_ok = False
                    if once:
                        raise
                else:
                    pointer_ok = True
                    stats["reviewed_snapshot"] = {"authority": binding["authority"], "sha256": binding["sha256"]}
                    saved = db.execute("SELECT signature FROM ledger WHERE id=1").fetchone()
                    if saved != (snapshot,):
                        with db:
                            db.execute("UPDATE packets SET pending=1,retry=0,attempts=0")
                            db.execute("DELETE FROM review_packet_counts")
                            db.execute("DELETE FROM review_packet_keys")
                            db.execute("DELETE FROM review_host_years")
                            db.execute("INSERT OR REPLACE INTO ledger VALUES (1,?)", (snapshot,))
                        _review_counts(db, stats)
                        stats["pending"] = db.execute("SELECT count(*) FROM packets WHERE pending=1").fetchone()[0]
            entry = feed.next()
            if entry is not None:
                stats["pending"] += _discover_packet(Path(entry.path), db)
            row = db.execute("SELECT digest,retained,attempts FROM packets WHERE pending=1 AND retry<=? "
                             "ORDER BY retry,rowid LIMIT 1", (time.time(),)).fetchone() if pointer_ok else None
            if row:
                beat.update(stats, "processing")
                _review_one(row, directory, config, out, db, stats, snapshot)
                stats["metrics_complete"] = pointer_ok and feed.completed and stats["pending"] == 0
                stats["state"] = "processing"
                reported_idle = None
                report = beat.update(stats)
                if progress is not None:
                    progress(report)
            if entry is None and row is None:
                stats["metrics_complete"] = pointer_ok and feed.completed and stats["pending"] == 0
                stats["state"] = "queue_empty" if stats["metrics_complete"] else "waiting"
                report = beat.update(stats)
                marker = (stats["state"], stats["pending"], stats["metrics_complete"], stats["pending_host_years"])
                if progress is not None and marker != reported_idle:
                    progress(report)
                    reported_idle = marker
                if once:
                    break
                if wake is None:
                    time.sleep(poll)
                else:
                    wake.wait(poll)
        beat.update(stats, "completed_once" if once else "stopped", force=True)
        return stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    roles = parser.add_subparsers(dest="role", required=True)
    edge = roles.add_parser("worker")
    for name in ("directory", "baseline", "audit", "model"):
        edge.add_argument("--" + name, type=Path, required=True)
    for name in ("source-id", "origin-family", "hub"):
        edge.add_argument("--" + name, required=True)
    edge.add_argument("--token-file", type=Path)
    edge.add_argument("--index-dir", type=Path)
    edge.add_argument("--window", type=int, default=8, help="maximum unconfirmed packets on disk")
    center = roles.add_parser("hub")
    center.add_argument("--directory", type=Path, required=True)
    center.add_argument("--config", type=Path, required=True)
    center.add_argument("--out", type=Path)
    for command in (edge, center):
        command.add_argument("--once", action="store_true", help="process currently available work and return outstanding counts")
        command.add_argument("--state", type=Path)
        command.add_argument("--stop-file", dest="stop", type=Path)
        command.add_argument("--heartbeat", type=Path, help="atomic supervision status, separate from production progress")
        command.add_argument("--poll-seconds", dest="poll", type=float, default=0.5)
    args = vars(parser.parse_args(argv))
    role = args.pop("role")
    if not math.isfinite(args["poll"]) or not 0.01 <= args["poll"] <= 60:
        parser.error("poll-seconds must be in 0.01..60")
    if role == "worker":
        if args["window"] < 1:
            parser.error("window must be positive")
        from .optical_hub import load_token
        args["token"] = load_token(args.pop("token_file"))
        result = worker(**args)
    else:
        args["config"] = json.loads(args["config"].read_bytes())
        result = hub(**args)
    print(json.dumps(result, sort_keys=True), flush=True)
    return int(any(result.get(key) for key in ("pending", "pack_deferred", "pack_errors", "errors")))


if __name__ == "__main__":
    raise SystemExit(main())
