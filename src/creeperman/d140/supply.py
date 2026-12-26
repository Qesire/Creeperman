"""Pull approved, immutable source descriptions into the existing Frontier.

All file I/O and relevance lookups happen outside the claim write transaction.
A file cursor and its task reservations commit together. A rejected line does
not prevent other sources from making progress.
"""
from __future__ import annotations

import hashlib
import http.client
import os
import sqlite3
import time
from collections import Counter, deque
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

from ..core import sha
from ..locking import collector_lock
from . import dispatch, gate, native, publication_bulk, publication_projection, publication_turn
from .common import (
    KINDS,
    checked,
    database,
    decode,
    digest,
    fingerprint,
    integer,
    mkdir,
    require,
    save,
    wire,
)

DDL = """
CREATE TABLE IF NOT EXISTS supply_state(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), filling INTEGER, turn INTEGER);
INSERT OR IGNORE INTO supply_state VALUES(1,0,0);
CREATE TABLE IF NOT EXISTS supply_files(
 name TEXT PRIMARY KEY, sha TEXT, size INTEGER, state TEXT, turn INTEGER DEFAULT 0,
 position INTEGER DEFAULT 0, line INTEGER DEFAULT 0, error TEXT);
CREATE INDEX IF NOT EXISTS next_feed ON supply_files(state,turn,name);
CREATE TABLE IF NOT EXISTS transfer_wait(
 name TEXT PRIMARY KEY REFERENCES supply_files, until REAL NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS supply_receipts(
 name TEXT REFERENCES supply_files, line INTEGER, checksum TEXT, disposition TEXT,
 task_id TEXT, created INTEGER, existing INTEGER, reason TEXT, PRIMARY KEY(name,line)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS publication_stages(
 slot INTEGER PRIMARY KEY, run INTEGER, at REAL, timing BLOB);
"""
SUFFIX = ".receipt.json"
WRITE_BATCH = 16


@dataclass(frozen=True)
class _Line:
    row: dict
    position: int = 0
    checksum: str = ""
    prepared: tuple | None = None
    reason: str | None = None
    pending: str | None = None
    quarantine: bool = False
    projection: object | None = None


@dataclass
class _WriteWindow:
    """Yield the next half-page sooner when a competing writer is active."""
    width: int = WRITE_BATCH
    quiet: int = 0

    def observe(self, waited, held, rows):
        # Compare with the actual cost of publishing a row on this disk. Two
        # row times blocked on BEGIN warrants a shorter turn. Recover after
        # one normal batch of rows with less than one row time of contention.
        if rows <= 0 or held <= 0:
            return
        if waited * rows >= 2 * held:
            self.width, self.quiet = WRITE_BATCH // 2, 0
        elif self.width < WRITE_BATCH and waited * rows < held:
            self.quiet += rows
            if self.quiet >= WRITE_BATCH:
                self.width, self.quiet = WRITE_BATCH, 0
        else:
            self.quiet = 0


class WitnessPending(ValueError):
    """An independently transferred witness or request receipt can arrive later."""

    def __init__(self, reason, *, attempt=None, paths=()):
        super().__init__(reason)
        self.attempt = attempt
        self.paths = paths


def _stat(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def seal(path, kind, **metadata):
    """Publish the small receipt last. Unsealed files are never consumed."""
    path = Path(path)
    require(kind in KINDS and path.suffix == ".jsonl" and path.is_file()
            and not path.is_symlink(), "expected a regular .jsonl source file")
    require(metadata.keys() <= {"queue_sha256", "counts"}, "unsupported receipt fields")
    before = _stat(path.stat())
    receipt = {"schema": "d140.sources.v1", "data_kind": kind, "sha256": sha(path),
               "bytes": before[2], **metadata}
    require(before == _stat(path.stat()), "source file changed before sealing")
    save(Path(str(path) + SUFFIX), receipt)
    return receipt


def can_stage(frontier, db, task):
    """Keep unassigned metadata during an enrolled worker's drain or renewal.

    The approved deployment can describe an adapter without being live.
    No pinned work may be added during drain. Actual claims always require
    a live identity, compatible adapter and a fresh resource check.
    """
    if db is None or not frontier.publisher or not frontier.elastic.get("releases"):
        return False
    from .resources import denied
    claimants = frontier.publisher["claimants"]
    # Include a concurrent renewal committed after the live roster lookup.
    for node, raw in db.execute("SELECT node,record FROM deployments WHERE state IN ('active','draining')"):
        profile = decode(raw)
        if (profile["node_id"] == node and profile["data_kind"] == frontier.kind
                and (claimants is None or node in claimants)
                and profile["release_sha256"] in frontier.elastic["releases"]
                and task["format"] in profile["capabilities"] and task["provider"] not in denied(frontier, profile)):
            return True
    return False


def prepare(frontier, values, isolation, queue=None, discovery=None, *, periodical_pages=None, catalog_key=None,
            _publication_db=None):
    """The one CLI admission boundary for both one-shot and continuous use."""
    private = {"history_db", "source_db", "periodical_pages", "approval_record", "catalog_key", "projection",
               "_publication_db"}
    require(not private.intersection(values),
            "unexpected witness path")
    approval = None
    if catalog_key and values["source"]["format"] != "periodical":
        from .catalog import verify_approval
        values, approval = verify_approval(values, catalog_key, frontier.kind)
    if values.get("transport") == "https":
        fixture = frontier.kind == "synthetic_fixture" and isolation == "offline_fixture"
        require(fixture or (frontier.kind == "recorded" and isolation in ("separate_quota", "old_provider_paused")),
                "network acquisition not enabled")
        require(fixture or queue is not None or isolation == "separate_quota",
                "supply the frozen queue and provider costs before acquisition")
    return frontier.prepare(**values, source_db=discovery, history_db=queue, periodical_pages=periodical_pages,
                            approval_record=approval, _publication_db=_publication_db)


def check_query(db, task):
    """Local grants cover new network work. Retained inputs still require the original page proof."""
    edition = task.get("edition")
    if task["transport"] != "https" or not edition or not (attempt := edition.get("query_attempt")):
        return
    event = db.execute("""SELECT a.url_sha256,a.reported,r.sha256 FROM discovery_attempts a
        LEFT JOIN discovery_responses r USING(attempt_id) WHERE a.attempt_id=? AND a.lane='periodical'""",
                       (attempt,)).fetchone()
    require(event and event["url_sha256"] == fingerprint(edition["query_url"]), "foreign discovery grant")
    if event["reported"] is None:
        raise WitnessPending("awaiting_query_report", attempt=attempt)
    require(event["sha256"] == edition["query_sha256"], "unconfirmed discovery page")


def _read(path, expected, row, limit):
    # Consume oversized lines without allocating a blob proportional to the
    # producer's input. The rejection and its exact checksum remain auditable.
    with path.open("rb") as stream:
        require(_stat(os.fstat(stream.fileno())) == expected, "changed source")
        result = _read_one(stream, row, limit)
        require(_stat(os.fstat(stream.fileno())) == expected and _stat(path.stat()) == expected, "changed source")
    return result


def _read_one(stream, row, limit):
    if stream.tell() != row["position"]:
        stream.seek(row["position"])
    raw = stream.readline(limit + 1)
    checksum = hashlib.sha256(raw)
    part = raw
    while part and not part.endswith(b"\n"):
        part = stream.readline(limit + 1)
        checksum.update(part)
    position = stream.tell()
    require(raw and position <= row["size"], "changed source")
    return raw, position, checksum.hexdigest()


def summary(db):
    return {"files": dict(db.execute("SELECT state,count(*) FROM supply_files GROUP BY state")),
            "rows": dict(db.execute("SELECT disposition,count(*) FROM supply_receipts GROUP BY disposition")),
            "file_errors": dict(db.execute("""SELECT error,count(*) FROM supply_files
                WHERE error IS NOT NULL GROUP BY error""")),
            "rejections": dict(db.execute("""SELECT reason,count(*) FROM supply_receipts
                WHERE reason IS NOT NULL GROUP BY reason""")),
            "filling": bool(db.execute("SELECT filling FROM supply_state").fetchone()[0])}


class Supply:
    def __init__(self, frontier, directory, *, low, high, page=32, max_pending=None,
                 isolation=None, queue=None, discovery=None, periodical_pages=None, catalog_db=None, catalog_key=None,
                 source_reader=None, source_reserve=256*1024**2, checkpoint="page"):
        self.frontier, self.directory = frontier, mkdir(directory)
        self.isolation, self.queue, self.discovery = isolation, queue, discovery
        self.periodical_pages, self.catalog_db = periodical_pages, catalog_db
        self.current_catalog = None
        self.source_reader, self.source_reserve = source_reader, integer(source_reserve)
        # Pulled files already have authenticated references in supply_files.
        # Keep them out of the externally sealed directory scan.
        self.received = self.directory / "received"
        if source_reader:
            require(frontier.discovery and frontier.discovery.get("pull_sources"), "no trusted source transfer owner")
        self.catalog_key = None
        if catalog_key is not None:
            from .catalog import approval_key
            require(catalog_db is None, "configure one Catalog trust source")
            self.catalog_key = approval_key(catalog_key)
        self.nodes = [n for n, caps in frontier.workers.items() if caps.intersection(native.FORMATS)]
        require(self.nodes or frontier.elastic.get("releases"), "no compatible workers")
        self.low = integer(low, 1)
        self.high = integer(high, low)
        self.page = integer(page, 1, 1000)
        minimum = self.high * max(len(self.nodes), 1)
        self.auto_pending = max_pending is None
        self.maximum = integer(8 * minimum if max_pending is None else max_pending, minimum)
        self.signatures, self.last_scan = {}, None
        self.last_version = None
        self.pending_reports = set()
        self.pending_files = set()
        self.transfer_retries = {}
        self._writes = _WriteWindow()
        self._prepared_grants = None
        self._busy_turns = 0
        require(checkpoint in ("page", "sqlite"), "invalid publisher checkpoint mode")
        self.checkpoint = checkpoint

    def _receive(self, db):
        """Pull only announced, bounded files before acquiring the task write lock."""
        from .source_transfer import receive
        waiting = False
        if self.source_reader is None:
            return waiting
        rows = db.execute("""SELECT f.*,w.until FROM supply_files f LEFT JOIN transfer_wait w USING(name)
                          WHERE f.state='TRANSFER' ORDER BY f.turn,f.name LIMIT 3""").fetchall()
        active = {r["name"] for r in rows}
        for name in self.transfer_retries.keys() - active:
            del self.transfer_retries[name]
        for row in rows:
            name = row["name"]
            # One broken file must neither hold up other lanes nor be retried
            # on every hot publisher tick. Keep explicit peer waits on restart.
            due, delay = self.transfer_retries.get(name, (0, 0))
            due = max(due, row["until"] or 0)
            if due > self.frontier.clock():
                waiting = True
                self.transfer_retries[name] = due, delay
                continue
            until = None
            try:
                receive(self.source_reader, row, mkdir(self.received), self.periodical_pages,
                        self.frontier.kind, self.source_reserve)
                status, error = "PENDING", None
            except (OSError, http.client.HTTPException) as exc:
                waiting = True
                status, error = "TRANSFER", "transfer_unavailable"
                delay = min(30, max(1, 2 * delay))
                now = self.frontier.clock()
                if retry := getattr(exc, "retry_after_s", None):
                    until = now + retry
                self.transfer_retries[name] = max(now + delay, until or 0), delay
            except (ValueError, TypeError, KeyError, RecursionError):
                status, error = "QUARANTINED", "invalid_transfer"
            if status != "TRANSFER":
                self.transfer_retries.pop(name, None)
            if status != row["state"] or error != row["error"] or until != row["until"]:
                with db:
                    db.execute("UPDATE supply_files SET state=?,error=? WHERE name=? AND state='TRANSFER'",
                               (status, error, name))
                    if until:
                        db.execute("INSERT OR REPLACE INTO transfer_wait VALUES(?,?)", (name, until))
                    elif row["until"] is not None:
                        db.execute("DELETE FROM transfer_wait WHERE name=?", (name,))
        return waiting

    def changed(self, watcher=None):
        """Cheap local wake signal. Only the sealed receipt can authorize an admission."""
        if self.last_scan != _stat(self.directory.stat()):
            return True
        if self.transfer_retries and self.frontier.clock() >= min(t for t, _ in self.transfer_retries.values()):
            return True
        # External witnesses need not change the feed directory or the
        # Frontier WAL. Only probe missing, trusted paths from the last page.
        # Presence prompts one retry through the normal admission checks.
        for paths in tuple(self.pending_files):
            try:
                for path in paths:
                    path.lstat()
            except OSError:
                continue
            self.pending_files.remove(paths)
            return True
        if watcher is None:
            return False
        version = watcher.execute("PRAGMA data_version").fetchone()[0]
        if version == self.last_version:
            return False
        self.last_version = version
        if self.source_reader and watcher.execute(
                "SELECT 1 FROM supply_files WHERE state='TRANSFER' AND error IS NULL LIMIT 1").fetchone():
            return True
        ready = watcher.execute(
            "SELECT 1 FROM supply_files WHERE state='PENDING' AND error IS NULL LIMIT 1").fetchone()
        # A report can arrive after the feed is sealed. An unrelated
        # worker poll must not cause another pass over blocked files.
        if not ready and self.pending_reports:
            ready = watcher.execute("""SELECT 1 FROM discovery_attempts
                WHERE attempt_id IN (SELECT value FROM json_each(?)) AND reported IS NOT NULL LIMIT 1""",
                (wire(sorted(self.pending_reports)).decode(),)).fetchone()
        if not ready:
            return False
        # A claim can drain an already sealed feed long before the ordinary
        # idle poll. Never refresh leases or change hysteresis in this probe.
        room = self._room(watcher, observe=True)
        return room["filling"] and room["room"] > 0

    def _discover(self, db, turn=None):
        generation = _stat(self.directory.stat())
        if generation == self.last_scan:
            return
        # Look up existing seals in bulk. Reopening a WAL read transaction
        # once per historic seal makes an append cost hundreds of snapshots.
        names = sorted(path.name[:-len(SUFFIX)] for path in self.directory.glob("*.jsonl" + SUFFIX))
        known = set()
        for first in range(0, len(names), 512):
            chunk = names[first:first+512]
            marks = ",".join("?" for _ in chunk)
            known.update(row[0] for row in db.execute(
                f"SELECT name FROM supply_files WHERE name IN ({marks})", chunk))
        additions = []
        for name in names:
            if name in known:
                continue
            receipt = self.directory / (name + SUFFIX)
            try:
                require(not receipt.is_symlink() and receipt.is_file() and receipt.stat().st_size <= 65536,
                        "invalid receipt")
                item = decode(receipt.read_bytes())
                require(item["schema"] == "d140.sources.v1" and item["data_kind"] == self.frontier.kind,
                        "source receipt mismatch")
                checksum, size = digest(item["sha256"]), integer(item["bytes"])
            except (ValueError, TypeError, KeyError, RecursionError):
                values = name, None, None, "QUARANTINED", "invalid_receipt"
            else:
                values = name, checksum, size, "PENDING" if size else "DONE", None
            additions.append(values)
        for first in range(0, len(additions), WRITE_BATCH):
            with db:
                if turn:
                    turn.begin(db)
                db.executemany("INSERT INTO supply_files(name,sha,size,state,error) VALUES(?,?,?,?,?)",
                               additions[first:first+WRITE_BATCH])
        self.last_scan = generation

    def _line(self, row, handles=None, stack=None):
        name = row["name"]
        if handles is not None and name in handles:
            return _read_one(handles[name][0], row, self.frontier.limits.rpc)
        path = self.received / name
        if not path.exists():
            path = self.directory / name
        require(not path.is_symlink(), "symlink source")
        signature = _stat(path.stat())
        if self.signatures.get(name) != signature:
            checked(path, row["size"], row["sha"])
            self.signatures[name] = signature
        if handles is None:
            return _read(path, signature, row, self.frontier.limits.rpc)
        stream = stack.enter_context(path.open("rb"))
        require(_stat(os.fstat(stream.fileno())) == signature, "changed source")
        handles[name] = (stream, path, signature)
        return _read_one(stream, row, self.frontier.limits.rpc)

    def _snapshot(self, stack, source):
        if self.catalog_db is None or not source.get("lineage"):
            return self.discovery
        if self.current_catalog is None:
            from .catalog import snapshot
            path = Path(self.catalog_db)
            try:
                path.lstat()  # SQLite reports a missing file and a busy snapshot as operational errors.
                self.current_catalog = stack.enter_context(snapshot(path, self.frontier.kind))
            except FileNotFoundError as exc:
                raise WitnessPending("catalog_unavailable", paths=(path,)) from exc
            except (OSError, sqlite3.OperationalError) as exc:
                raise WitnessPending("catalog_unavailable") from exc
        return self.current_catalog

    def _prepare(self, db, row, raw, position, checksum, stack):
        prepared, reason = None, None
        if len(raw) > self.frontier.limits.rpc:
            reason = "oversize"
        else:
            try:
                item = decode(raw)
            except (ValueError, RecursionError):
                reason = "invalid_json"
            else:
                try:
                    snapshot = self._snapshot(stack, item["source"])
                    prepared = prepare(self.frontier, item, self.isolation, self.queue, snapshot,
                                       periodical_pages=self.periodical_pages, catalog_key=self.catalog_key,
                                       _publication_db=db if self.frontier.publisher else None)
                    # Stop planning this file before its pending row. Online
                    # registration checks again at the shared write boundary.
                    edition = prepared[0].get("edition")
                    grant = None
                    if (self._prepared_grants is not None and edition
                            and prepared[0]["transport"] == "https" and edition.get("query_attempt")):
                        grant = (edition["query_attempt"], edition["query_url"], edition["query_sha256"])
                    if grant is None or grant not in self._prepared_grants:
                        check_query(db, prepared[0])
                        if grant is not None:
                            self._prepared_grants.add(grant)
                except WitnessPending:
                    raise
                except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
                    prepared, reason = None, "not_admitted"
        projection = publication_projection.project(prepared) if prepared and self.frontier.publisher else None
        return _Line(row, position, checksum, prepared, reason, projection=projection)

    def _page(self, db, stack, start, limit):
        """Plan the next round-robin slice without holding the Frontier write lock."""
        handles = {} if self.frontier.publisher else None
        with ExitStack() as files:
            # Positive hints only, valid for this preparation slice. Both
            # registration paths recheck exact grants inside the writer.
            self._prepared_grants = set() if handles is not None else None
            try:
                if handles is not None and self.periodical_pages is not None:
                    from .periodical import ChangedWitness, _verified_slice
                    try:
                        with _verified_slice():
                            batch = self._slice(db, stack, start, limit, files, handles)
                    except ChangedWitness:
                        # Nothing has been registered. Discard the local hints
                        # and reclassify each line against the current witness.
                        self._prepared_grants.clear()
                        batch = self._slice(db, stack, start, limit, files, handles)
                else:
                    batch = self._slice(db, stack, start, limit, files, handles)
            finally:
                self._prepared_grants = None
            # One handle can cover several interleaved lines. A failed
            # final check invalidates all of its prepared admissions, even
            # lines that were read successfully before the file changed.
            changed = set()
            for name, (stream, path, signature) in (handles or {}).items():
                try:
                    if (not path.is_symlink() and _stat(os.fstat(stream.fileno())) == signature
                            and _stat(path.stat()) == signature):
                        continue
                except FileNotFoundError:
                    pass
                changed.add(name)
            if not changed:
                return batch
            verified, quarantined = [], set()
            for item in batch:
                name = item.row["name"]
                if name not in changed:
                    verified.append(item)
                elif name not in quarantined:
                    verified.append(_Line(item.row, quarantine=True))
                    quarantined.add(name)
            return verified

    def _slice(self, db, stack, start, limit, files, handles):
        pending = deque(dict(r) for r in db.execute("""SELECT * FROM supply_files WHERE state='PENDING'
            AND (error IS NULL OR turn<=?) ORDER BY turn,name LIMIT ?""", (start, limit)))
        batch = []
        while pending and len(batch) < limit:
            row = pending.popleft()
            try:
                line = self._line(row, handles, files) if handles is not None else self._line(row)
            except (ValueError, FileNotFoundError, IsADirectoryError):
                batch.append(_Line(row, quarantine=True))
                continue
            try:
                item = self._prepare(db, row, *line, stack)
            except WitnessPending as exc:
                if exc.attempt:
                    self.pending_reports.add(exc.attempt)
                if exc.paths:
                    self.pending_files.add(exc.paths)
                batch.append(_Line(row, pending=str(exc)))
                continue
            batch.append(item)
            if item.position < row["size"]:
                pending.append({**row, "position": item.position, "line": row["line"]+1})
        return batch

    def _commit(self, db, item):
        row, reason = item.row, item.reason
        if item.quarantine:
            db.execute("""UPDATE supply_files SET state='QUARANTINED',error='missing_or_changed'
                          WHERE name=?""", (row["name"],))
            return "QUARANTINED", 0
        db.execute("UPDATE supply_state SET turn=turn+1")
        if item.pending:
            db.execute("""UPDATE supply_files SET error=?,turn=(SELECT turn FROM supply_state)
                          WHERE name=?""", (item.pending, row["name"]))
            return "WAITING", 0
        result = {}
        if item.prepared:
            db.execute("SAVEPOINT admission")
            try:
                if item.projection is None:
                    result = self.frontier.register(db, item.prepared)
                else:
                    result = self.frontier.register(db, item.prepared, projection=item.projection)
            except ValueError:
                db.execute("ROLLBACK TO admission")
                reason = "reservation_conflict"
            db.execute("RELEASE admission")
        created, existing = len(result.get("created", ())), len(result.get("existing", ()))
        state = ("REJECTED" if reason else "EXISTING" if not created else
                 "HISTORICAL" if result.get("prior") else "ADMITTED")
        db.execute("INSERT INTO supply_receipts VALUES(?,?,?,?,?,?,?,?)",
                   (row["name"], row["line"]+1, item.checksum, state, result.get("task_id"), created, existing, reason))
        cursor = db.execute("""UPDATE supply_files SET position=?,line=line+1,state=?,error=NULL,
            turn=(SELECT turn FROM supply_state) WHERE name=? AND position=? AND state='PENDING'""",
            (item.position, "DONE" if item.position == row["size"] else "PENDING", row["name"], row["position"]))
        require(cursor.rowcount == 1, "stale supply cursor")
        return state, created if state == "ADMITTED" else 0

    def _room(self, db, *, observe=False, turn=None):
        now = self.frontier.clock()
        if not observe:
            with db:
                if turn:
                    turn.begin(db)
                dispatch.refresh(db, now)
        if self.frontier.publisher:
            from .publication import room
            # Sealed feeds already have scoped grants. Admit metadata
            # independently of discovery, HTTP occupancy or a sleeping PC.
            capacity = room(self.frontier)
            work = bool(db.execute("SELECT 1 FROM supply_files WHERE state='PENDING' LIMIT 1").fetchone())
            return {"assigned": {}, "shared": db.execute(
                "SELECT coalesce(sum(n),0) FROM published_counts").fetchone()[0],
                "deficit": self.page if work else 0, "filling": work, "room": capacity}
        online, rooms = gate.online(self.frontier, db, now)
        elastic = self.frontier.elastic
        live_only = bool(elastic.get("profiles") or elastic.get("releases"))
        nodes = list(online) if live_only or online else self.nodes
        slots, free, needed = dispatch.depth(db, now, nodes, self.high,
                                            online or self.frontier.workers, rooms=rooms or None)
        low = sum(max(0, self.low - n) for n in slots.values()) > free
        filling = bool(db.execute("SELECT filling FROM supply_state").fetchone()[0])
        refill = bool(needed and (low or filling))
        if not observe and refill != filling:
            with db:
                db.execute("UPDATE supply_state SET filling=?", (refill,))
        cap = max(self.maximum, 8 * self.high * len(online)) if self.auto_pending else self.maximum
        pending = db.execute("""SELECT count(*) FROM (SELECT 1 FROM tasks
            WHERE state IN ('READY','DEFERRED') LIMIT ?)""", (cap,)).fetchone()[0]
        return {"assigned": slots, "shared": free, "deficit": needed,
                "filling": refill, "room": cap - pending}

    def tick(self):
        turn = publication_turn.Turn()
        try:
            return self._tick(turn)
        except sqlite3.OperationalError as exc:
            if not (self.frontier.publisher and turn.phase in ("open", "scan", "writer", "record")
                    and publication_turn.busy(exc)):
                raise
            # Only contention on the local publisher DB can take this path.
            # A RELEASE/COMMIT failure has already rolled this slice back.
            # The next invocation reads the durable cursor. Do not turn a
            # busy SQLite writer into a CLI transport outage and long sleep.
            self._busy_turns += 1
            return {"state": "replenishing", "reason": "sqlite_busy", "phase": turn.phase,
                    "rows": dict(turn.rows), "created": turn.created,
                    "publication": turn.summary(self._writes.width)}

    def _tick(self, turn):
        publisher = bool(self.frontier.publisher)
        with (collector_lock(self.frontier.path.parent / "supply"), database(self.frontier.path) as db,
              ExitStack() as stack):
            self.current_catalog = None
            if publisher:
                check = publication_turn.Checkpoint(db, self.frontier.path, self.checkpoint)
                stack.callback(check.close)
            turn.phase = "receive"
            waiting = self._receive(db)
            turn.phase = "scan"
            self._discover(db, turn if publisher else None)
            start = db.execute("SELECT turn FROM supply_state").fetchone()[0]
            room = self._room(db, turn=turn if publisher else None)
            turn.scanned = time.perf_counter() - turn.started - turn.waited
            if not room["filling"] or not room["room"]:
                return {"state": "buffered" if not room["filling"] else "backpressure", **room}
            if publisher:
                publication_bulk.configure(db)
            self.pending_reports.clear()  # At most one page of local wake hints.
            self.pending_files.clear()
            counts, created = turn.rows, 0
            state = "replenishing"
            target = min(room["deficit"], room["room"])
            remaining = self.page
            while remaining and created < target:
                # Two consecutive waits longer than a whole write slice mean
                # that lock handoffs dominate. Amortize them up to the normal
                # limit. Ordinary contention still gets the shorter turn.
                width = self._writes.width if publisher and turn.blocked < 2 else WRITE_BATCH
                turn.phase = "prepare"
                planning = time.perf_counter()
                batch = self._page(db, stack, start, min(width, remaining, target-created))
                page = publication_bulk.plan(self, batch) if publisher else None
                if page:
                    page = publication_bulk.warm(db, page)
                turn.prepared += time.perf_counter() - planning
                if not batch:
                    state = "awaiting_witness" if counts["WAITING"] or waiting else "sources_exhausted"
                    break
                # Always do a full preparation slice between transactions.
                # Immediately reacquiring the WAL can starve concurrent claims.
                outcomes, new = Counter(), 0
                turn.phase = "writer"
                with db:
                    if publisher:
                        waited = turn.begin(db)
                    else:
                        db.execute("BEGIN IMMEDIATE")
                    writing = time.perf_counter()
                    if page and publication_bulk.commit(db, page, batch, self.frontier.clock, check_query):
                        new = outcomes["ADMITTED"] = len(batch)
                    else:
                        for item in batch:
                            outcome, admitted = self._commit(db, item)
                            outcomes[outcome] += 1
                            new += admitted
                            if created + new >= target:
                                break
                held = time.perf_counter() - writing
                counts.update(outcomes)
                created += new
                turn.created = created
                rows = sum(outcomes.values())
                remaining -= rows
                turn.commits += 1
                turn.writing += held
                if publisher:
                    turn.blocked = turn.blocked + 1 if waited >= held else 0
                    turn.shortened += int(width < WRITE_BATCH)
                    self._writes.observe(waited, held, rows)
            if publisher and counts:
                turn.phase = "checkpoint"
                check.finish()
                turn.phase = "record"
                with db:
                    turn.begin(db)
                    now = self.frontier.clock()
                    run = db.execute("INSERT INTO publication_runs VALUES(?,?,?,?,?,?)",
                                     (now, (time.perf_counter()-turn.started)*1000, sum(counts.values()),
                                      created, turn.commits, turn.writing*1000)).lastrowid
                    timing = dict(turn.summary(self._writes.width), busy_turns=self._busy_turns, **check.metrics)
                    db.execute("INSERT OR REPLACE INTO publication_stages VALUES(?,?,?,?)",
                               (run % 128, run, now, wire(timing)))
                    if created:
                        dispatch.refresh(db, now)
                self._busy_turns = 0
            if counts["WAITING"] and not created and not db.execute(
                    "SELECT 1 FROM supply_files WHERE state='PENDING' AND error IS NULL LIMIT 1").fetchone():
                state = "awaiting_witness"
            if created:
                room = self._room(db, observe=publisher)
                if not room["filling"]:
                    state = "buffered"
                elif not room["room"]:
                    state = "backpressure"
            if publisher and counts:
                room["publication"] = timing
            return {"state": state, "rows": dict(counts), "created": created, **room}


def export_sources(history, output, *, kind, inputs, node, provider, output_max_bytes):
    """Translate an unattempted D139 backlog at the custodian, read-only.

    A physical original must already exist on the selected worker. Candidate
    and document IDs are kept, so the receiving side needs the same discovery
    snapshot for those rows. This never consumes or releases a D139 lease.
    """
    from ..source_execution import SCHEMA
    from .common import identifier, publish, sync, uid, wire
    from .history import inventory_databases, prior_scope
    from .protocol import admitted
    identifier(provider)
    identifier(node)
    integer(output_max_bytes, 1)
    dest = Path(output)
    require(dest.suffix == ".jsonl" and not dest.exists() and not Path(str(dest) + SUFFIX).exists(),
            "use a new .jsonl destination")
    mkdir(dest.parent)
    stage = dest.with_name(uid() + ".part")
    counts = Counter(exported=0)
    try:
        with (inventory_databases(history, kind=kind) as (discovery, queue, checksum),
              stage.open("xb") as stream):
            require(queue is not None, "queue inventory required")
            for row in queue.execute("""SELECT id,state,task,priority,available,attempts,token,manifest,result_sha
                    FROM source_jobs ORDER BY priority DESC,available,created,id"""):
                if row["state"] != "queued" or row["attempts"] or any(row[k] for k in ("token", "manifest", "result_sha")):
                    counts["not_fresh"] += 1
                    continue
                source = decode(row["task"])
                if (source.get("operation_id") or source.get("scope") or source.get("partial")
                        or source.get("record_locator") or source.get("format") not in native.FORMATS
                        or source["format"] == "periodical"
                        or set(source.get("required_formats", ())) - {source["format"]}):
                    counts["other_execution"] += 1
                    continue
                if not source.get("input"):
                    counts["unpinned"] += 1
                    continue
                options = {"provider": provider, "contract": source.get("contract", source.get("schema", SCHEMA)),
                           "transport": "retained"}
                try:
                    task = admitted(source, **options, data_kind=kind, source_db=discovery)
                except (ValueError, TypeError, KeyError):
                    counts["not_admitted"] += 1
                    continue
                if prior_scope(queue, task):
                    counts["historical"] += 1
                    continue
                try:
                    checked(Path(inputs) / task["input"]["sha256"], task["input"]["bytes"], task["input"]["sha256"])
                except (ValueError, FileNotFoundError):
                    counts["missing_original"] += 1
                    continue
                # This is an operator-to-operator transfer in a private directory.
                # Do not copy a legacy storage path, witness body or credentials.
                allowed = ("source_id", "source_url", "origin_family", "format", "input", "data_kind",
                           "source_semantics", "source_role", "source_role_basis", "candidate_id",
                           "source_document_id", "source_locator", "query_scope", "version", "checksums",
                           "expected_bytes", "acquisition_key", "acquisition_qualifiers", "source_scope_probe",
                           *native.OPTIONS)
                selected = {k: source[k] for k in allowed if k in source}
                try:
                    reduced = admitted(selected, **options, data_kind=kind, source_db=discovery)
                except (ValueError, TypeError, KeyError):
                    counts["needs_full_witness"] += 1
                    continue
                require(reduced == task, "loss of source identity during queue export")
                stream.write(wire({"source": selected, **options, "output_max_bytes": output_max_bytes,
                                   "node_id": node, "priority": row["priority"], "not_before": row["available"]}) + b"\n")
                counts["exported"] += 1
            sync(stream)
        publish(stage, dest)
        return seal(dest, kind, queue_sha256=checksum, counts=dict(counts))
    finally:
        stage.unlink(missing_ok=True)
