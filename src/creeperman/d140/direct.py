"""Direct evidence deposits. HTTP touches only the grant snapshot and files.

The HTTP response attests local custody, not evidence validity or annual
qualification. A control consumer accounts for grants without holding a
transaction during transfer. Only the local Inbox consumer opens review data.
"""
from __future__ import annotations

import hashlib
import heapq
import logging
import os
import shutil
import sqlite3
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager, nullcontext
from pathlib import Path

from ..locking import collector_lock
from . import portal, registry, task_header
from .common import (
    CHUNK, checked, database, decode, digest, fingerprint, identifier, integer, mkdir, publish,
    require, save, sync, sync_dir, wire,
)

ROUTE = "/v1/submit_batch"
MIME = "application/vnd.creeperman.deposit-v1"
_GROUP_LINKS = os.name != "nt"


def envelope(body, limits):
    raw = wire(body)
    require(len(raw) <= limits.rpc, "report too large")
    header = len(raw).to_bytes(4, "big") + raw
    return header, len(header) + sum(integer(m["compressed_bytes"], 1, limits.compressed)
                                     for m in body["batches"])


def stream(box, body, header):
    yield header
    for m in body["batches"]:
        path = box.file(m["batch_id"])
        require(path.is_file() and not path.is_symlink() and path.stat().st_size == m["compressed_bytes"],
                "missing retry frame")
        with path.open("rb") as src:
            while chunk := src.read(CHUNK):
                yield chunk


def _key(body):
    return fingerprint([body["node_id"], body["attempt_id"]])


def _frame(directory, manifest):
    return directory / (digest(manifest["batch_id"]) + ".ndjson.zst")


def _read(stream, length):
    block = stream.read(length)
    require(len(block) == length, "truncated deposit")
    return block


class Intake:
    def __init__(self, frontier, root, *, nodes, reserve, transitioning=()):
        self.frontier = frontier
        self.nodes = {identifier(n) for n in nodes}
        require(self.nodes and len(self.nodes) == len(nodes) and frontier.consumer not in self.nodes,
                "invalid direct worker identities")
        self.transitioning = set(transitioning)
        require(self.transitioning <= self.nodes, "unknown transition")
        self.reserve = integer(reserve)
        self.root = mkdir(root)
        self.ready = mkdir(self.root / "ready")
        self.queue = mkdir(self.root / "registered")
        self.tmp = mkdir(self.root / "receiving")
        self._reserved = 0
        self._guard = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        # Publication and drain are separate. A controller commit never
        # owns the lock needed to publish a new durable deposit.
        self._reports = {n: threading.Lock() for n in self.nodes}
        self._drains = {n: threading.Lock() for n in self.nodes}
        self._published = dict.fromkeys(self.nodes, 0)
        self._accounted = dict.fromkeys(self.nodes, -1)
        self._dirty = dict.fromkeys(self.nodes, False)
        self._pool_lock = threading.Lock()
        self._pool = None
        self._pending = {n: mkdir(self.ready / fingerprint(n)) for n in self.nodes}

    @contextmanager
    def room(self, length):
        # Reserve concurrently admitted bytes before reading. No file or
        # database transaction spans a socket read.
        with self._guard:
            if self._reserved + length + self.reserve > shutil.disk_usage(self.root).free:
                raise BlockingIOError("insufficient space for deposit")
            self._reserved += length
        try:
            yield
        finally:
            with self._guard:
                self._reserved -= length

    def _grant(self, actor, body):
        f = self.frontier
        require(actor in self.nodes and body["node_id"] == actor and "discovery" not in body,
                "not a direct producer")
        request, attempt = identifier(body["request_id"]), identifier(body["attempt_id"])
        digest(body["task_id"])
        identifier(body["grant_id"])
        with portal.readonly(f.path) as db:
            registry.lookup(f, db, actor, f.clock())
            row = db.execute("SELECT * FROM attempts WHERE attempt_id=?", (attempt,)).fetchone()
            require(row and row["node_id"] == actor and row["grant_id"] == body["grant_id"]
                    and row["task_id"] == body["task_id"], "foreign deposit")
            if row["reported"] is not None:
                prior = db.execute("SELECT fingerprint FROM direct_reports WHERE attempt_id=?", (attempt,)).fetchone()
                require(prior and prior[0] == fingerprint(body), "changed deposit")
                return True, bool(row["late"])
            require(not db.execute("SELECT 1 FROM operations WHERE actor=? AND request_id=?",
                                   (actor, request)).fetchone(), "request_id already used")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone()
            desc = decode(task["description"])
            require(desc["durability"] == "local-durable" and desc["data_kind"] == f.kind,
                    "local receipt cannot satisfy stronger custody")
            f.validate_report(db, actor, body, row, desc)
            return False, bool(task["attempt_id"] != attempt or task["state"] != "LEASED"
                               or f.clock() >= task["lease_until"])

    def receive(self, actor, stream, length):
        """Content length, authenticated attempt and manifests bind each bounded zstd frame."""
        limits = self.frontier.limits
        require(actor in self.nodes and 4 < length <= 4 + limits.rpc + limits.window * limits.compressed,
                "invalid deposit size")
        size = integer(int.from_bytes(_read(stream, 4), "big"), 1, min(length - 4, limits.rpc))
        raw = _read(stream, size)
        body = decode(raw)
        header, expected = envelope(body, limits)
        require(length == expected and raw == header[4:] and len(body["batches"]) <= limits.window,
                "noncanonical or incomplete deposit")
        self._grant(actor, body)
        token = fingerprint(body)
        with self.room(length), tempfile.TemporaryDirectory(dir=self.tmp) as temporary:
            stage = Path(temporary) / "payload"
            stage.mkdir(mode=0o700)
            for m in body["batches"]:
                h = hashlib.sha256()
                with _frame(stage, m).open("xb") as dst:
                    remaining = m["compressed_bytes"]
                    while remaining:
                        block = _read(stream, min(CHUNK, remaining))
                        h.update(block)
                        dst.write(block)
                        remaining -= len(block)
                    require(h.hexdigest() == m["payload_sha256"], "bad evidence digest")
                    sync(dst)
            # save() fsyncs the report and its directory after all the
            # individual evidence files have been flushed.
            save(stage / "report.json", body)
            target = self._pending[actor] / _key(body)
            # Registry, lease and content can change while the client is uploading.
            # Serialize publication, never the stream or any SQLite writer.
            with self._reports[actor]:
                known, late = self._grant(actor, body)
                if not known:
                    if target.exists():
                        require(decode((target / "report.json").read_bytes()) == body, "conflicting deposit")
                        for m in body["batches"]:
                            checked(_frame(target, m), m["compressed_bytes"], m["payload_sha256"])
                    else:
                        stage.rename(target)
                        self._published[actor] += 1
                    sync_dir(target.parent)
                    self._wake.set()
        reply = dict(attempt_id=body["attempt_id"], accepted=[m["batch_id"] for m in body["batches"]],
                     deposit=token, late=late, durability="local-durable")
        if "retain_input" in body and not late:
            reply["keep_input"] = body["retain_input"]
        return reply

    def before_claim(self, actor):
        """Account earlier deposits or block their exact affected services.

        A paid HTTP control, retained input or provider hold can matter even
        when a stream has no unlink confirmations. Concurrent callers may
        share a completed drain, never assume an unfinished one succeeded.
        """
        if actor not in self.nodes:
            return 0
        with self._reports[actor]:
            through = self._published[actor]
            if self._accounted[actor] >= through:
                return 0
        return self.account(actor, through=through)

    def _isolate(self, actor, folders, failure):
        """Only fully authenticated, independently scoped deposits can be isolated."""
        if len(self.frontier.providers) < 2:
            return None
        pending = []
        for folder in folders:
            if not folder.exists():
                continue
            raw = (folder / "report.json").read_bytes()
            body = decode(raw)
            if folder.name != _key(body) or "retain_input" in body or self._grant(actor, body)[0]:
                return None
            pending.append((body, len(raw) + sum(m["compressed_bytes"] for m in body["batches"])))
        if not pending:
            return None
        self.frontier.hold_reports(actor,pending,type(failure).__name__)
        return len(folders)-len(pending)

    def _register(self, actor, folder):
        body = decode((folder / "report.json").read_bytes())
        require(body["node_id"] == actor and folder.name == _key(body), "misfiled report")
        self.frontier.report_batch(actor, body, deposit=fingerprint(body))

    def _register_page(self, actor, folders):
        # Queue independent immutable reports to the existing single writer.
        # Each report keeps its original request identity and savepoint.
        with self._pool_lock:
            jobs = ([self._pool.submit(self._register, actor, f) for f in folders]
                    if self._pool is not None and len(folders) > 1 else [])
        if jobs:
            wait(jobs)
        successful, failure = [], None
        for i, folder in enumerate(folders):
            try:
                if jobs:
                    jobs[i].result()
                else:
                    self._register(actor, folder)
                successful.append(folder)
            except (OSError, sqlite3.Error, KeyError, ValueError, TypeError) as exc:
                failure = failure or exc
        with self._reports[actor]:
            for folder in successful:
                try:
                    folder.rename(self.queue / folder.name)
                    self._dirty[actor] = True
                except OSError as exc:
                    # Already committed. Replay this same report from ready
                    # if its directory cannot move yet.
                    failure = failure or exc
        return failure

    def account(self, actor, *, through=None):
        """Drain a finite snapshot. An explicit call always scans durable state."""
        if actor not in self.nodes:
            return 0
        failure = None
        with self._drains[actor]:
            with self._reports[actor]:
                if through is not None and self._accounted[actor] >= through:
                    return 0
                high = self._published[actor]
                folders = sorted(self._pending[actor].iterdir())
            width = min(self.frontier.limits.connections, self.frontier.limits.window)
            try:
                for start in range(0, len(folders), width):
                    error = self._register_page(actor, folders[start:start+width])
                    failure = failure or error
            finally:
                if self._dirty[actor]:
                    sync_dir(self.queue)
                    sync_dir(self._pending[actor])
                    self._dirty[actor] = False
            # Keep failed reports in ready and retry under their original
            # identities. Never advance the drain watermark for a partial page.
            if failure:
                if through is not None:
                    count = self._isolate(actor, folders, failure)
                    if count is not None:
                        return count
                raise failure
            with self._reports[actor]:
                self._accounted[actor] = high
        return len(folders)

    def blocked(self):
        """Read-only diagnostics. Budget figures are reservations, not confirmed charges."""
        with portal.readonly(self.frontier.path) as db:
            return [dict(row) for row in db.execute("""SELECT h.provider,a.node_id,count(*) AS pending,
                min(h.since) AS oldest,sum(h.staged_bytes) AS staged_bytes,
                sum(a.requests_max) AS reserved_requests,sum(a.bytes_max) AS reserved_bytes
                FROM direct_holds h JOIN attempts a USING(attempt_id)
                GROUP BY h.provider,a.node_id""")]

    def retention(self):
        """Explicit maintenance read. Replaying an old empty claim must never issue a new lease."""
        with portal.readonly(self.frontier.path) as db:
            empty = dict(db.execute("""SELECT count(*) AS count,min(at) AS oldest,
                    coalesce(sum(length(response)),0) AS response_bytes FROM operations
                    WHERE method='claim_batch' AND json_array_length(response,'$.tasks')=0""").fetchone())
            samples = None
            if self.frontier.publisher:
                samples = dict(db.execute("""SELECT count(*) AS count,min(at) AS oldest,
                    coalesce(sum(granted=0),0) AS empty FROM claim_samples""").fetchone())
        return dict(empty_claims=empty,claim_samples=samples,blocked=self.blocked())

    def _reporter(self):
        while not self._stop.is_set():
            triggered = self._wake.wait(1)
            self._wake.clear()
            for actor in self.nodes:
                try:
                    if triggered:
                        self.before_claim(actor)
                    else:
                        self.account(actor)
                except (OSError, sqlite3.Error, KeyError, ValueError, TypeError) as exc:
                    # Keep the authenticated bytes and expose the failure without publishing any URLs.
                    try:
                        save(self.root / ("error-" + fingerprint(actor) + ".json"),
                             {"at": self.frontier.clock(), "error": type(exc).__name__}, replace=True)
                    except OSError as status_error:
                        # A full volume can also reject the diagnostic. Keep
                        # retrying the durable queue when space returns.
                        logging.getLogger(__name__).warning(
                            "D140 registration failed (%s), cannot save status (%s)",
                            type(exc).__name__, type(status_error).__name__)

    @contextmanager
    def running(self):
        width = min(self.frontier.limits.connections, self.frontier.limits.window)
        workers = (ThreadPoolExecutor(max_workers=width, thread_name_prefix="D140-register")
                   if self.frontier.publisher and width > 1 else nullcontext())
        with collector_lock(self.root / "receiver"), workers as pool:
            # Only private, unpublished staging directories can survive a killed receiver here.
            for path in self.tmp.iterdir():
                if path.name.startswith("tmp") and path.is_dir() and not path.is_symlink():
                    shutil.rmtree(path)
            for actor in self.nodes:
                with self._reports[actor]:
                    self._accounted[actor] = -1
            with self._pool_lock:
                self._pool = pool
            self._stop.clear()
            self._wake.set()
            thread = threading.Thread(target=self._reporter, name="D140-reports")
            thread.start()
            try:
                yield
            finally:
                self._stop.set()
                self._wake.set()
                thread.join()
                with self._pool_lock:
                    self._pool = None


def _adopt(db, inbox, folder):
    """Validate an accounted deposit and publish its immutable frames."""
    header = folder / "report.json"
    require(header.stat().st_size <= inbox.limits.rpc, "oversized report")
    body = decode(header.read_bytes())
    require(folder.name == _key(body) and len(body["batches"]) <= inbox.limits.window, "misfiled evidence")
    row = db.execute("""SELECT d.fingerprint,a.reported,a.late,t.description FROM direct_reports d
                       JOIN attempts a USING(attempt_id) JOIN tasks t USING(task_id)
                       WHERE d.attempt_id=?""", (body["attempt_id"],)).fetchone()
    require(row and row["fingerprint"] == fingerprint(body), "unaccounted deposit")
    task = decode(row["description"])
    entries = []
    for m in body["batches"]:
        bid = digest(m["batch_id"])
        entry = dict(task=task, manifest=m, reported_at=row["reported"], late=bool(row["late"]),
                     path="/v1/batches/" + bid)
        inbox._validate(entry)
        path = inbox.file(bid)
        archived = inbox.root / "evidence" / path.name
        if archived.exists() and not path.exists():
            path = archived
        if not path.exists():
            source = checked(_frame(folder, m), m["compressed_bytes"], m["payload_sha256"])
            if _GROUP_LINKS:
                # Keep the durable registered name until the entire page
                # and its receipts have been made durable.
                os.link(source, path)
            else:
                publish(source, path)
        else:
            checked(path, m["compressed_bytes"], m["payload_sha256"])
        entries.append((task_header.Received(entry, path, accounted=True), path != archived))
    return entries


def _receive_page(inbox, page):
    entries = [entry for items in page.values() for entry, live in items if live]
    if _GROUP_LINKS and entries:
        # Also covers a prior interrupted pass that left both names.
        sync_dir(inbox.incoming)
    groups = inbox._select(entries)
    # Receipt fsync, remote durability and readback never run
    # under the shared write transaction. On failure, a retry reuses the
    # exact same files and receipt IDs.
    receipts = [inbox._receipt_file(e, group_local=_GROUP_LINKS) for values in groups.values() for e in values]
    if _GROUP_LINKS and receipts:
        sync_dir(inbox.received)
    inbox._commit_receipts(receipts)
    with portal.readonly(inbox.path) as db:
        for items in page.values():
            for entry, _ in items:
                bid = entry["manifest"]["batch_id"]
                item = db.execute("SELECT entry,state,receipt FROM incoming WHERE batch_id=?", (bid,)).fetchone()
                require(item and item["state"] in ("RECEIVED", "ACKED", "PROCESSED") and item["receipt"]
                        and item["entry"] == wire(entry), "deposit not received")


def _retire(inbox, page, done, errors):
    """Bisect a failing page to isolate bad deposits without blocking its peers."""
    from ..locking import CollectorBusy

    try:
        _receive_page(inbox, page)
    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error, CollectorBusy) as exc:
        if len(page) == 1:
            errors.append({"deposit": next(iter(page)).name, "error": type(exc).__name__})
            return 0
        items = list(page.items())
        mid = len(items)//2
        return (_retire(inbox, dict(items[:mid]), done, errors)
                + _retire(inbox, dict(items[mid:]), done, errors))
    received = 0
    for folder, entries in page.items():
        try:
            if _GROUP_LINKS:
                for entry, _ in entries:
                    _frame(folder, entry["manifest"]).unlink(missing_ok=True)
            folder.rename(done / folder.name)
            received += len(entries)
        except OSError as exc:
            errors.append({"deposit": folder.name, "error": type(exc).__name__})
    return received


def _registered(queue, inbox, limit):
    """Visit the finite tail behind a failed page before retrying the head.

    The cursor is a scheduling hint only. Every deposit remains in registered
    until its ordinary durable receipt is verified. Newer arrivals cannot
    extend a pass indefinitely, even across receiver restarts.
    """
    with portal.readonly(inbox.path) as db:
        row = db.execute("SELECT after_ns,after_name,end_ns,end_name FROM deposit_scan").fetchone()
    after, end = (row[:2], row[2:]) if row else (None, None)
    high = None

    def keys():
        nonlocal high
        with os.scandir(queue) as folders:
            for folder in folders:
                key = folder.stat(follow_symlinks=False).st_mtime_ns, folder.name
                if high is None or key > high:
                    high = key
                yield after is not None and not (after < key <= end), key

    # Retain only one page. If a previous tail vanished, start a new pass
    # immediately without a second enumeration or an empty receiver tick.
    ordered = heapq.nsmallest(integer(limit, 1) + 1, keys())
    if not ordered:
        return [], bool(row), None
    wrap = ordered[0][0]
    page = [key for later, key in ordered if later == wrap]
    next_scan = (*page[limit - 1], *(high if wrap or end is None else end)) if len(page) > limit else None
    return [queue / name for _, name in page[:limit]], bool(row), next_scan


def absorb(frontier, root, inbox, *, limit=64, progress=None):
    """Only run locally, never in a request handler. The worker need not be online."""
    from ..locking import CollectorBusy

    root = Path(root)
    queue, done = mkdir(root / "registered"), mkdir(root / "retiring")
    require(inbox.consumer == frontier.consumer and inbox.kind == frontier.kind
            and queue.stat().st_dev == inbox.incoming.stat().st_dev, "separate delivery filesystem or role")
    received = acked = 0
    errors = []
    with collector_lock(inbox.root / "pull"):
        for path in done.iterdir():
            digest(path.name)
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
        paths, scanning, next_scan = _registered(queue, inbox, limit)
        pending = iter(paths)
        while True:
            page, frames, size = {}, 0, 0
            # Bound memory by both the number of frames and the serialized
            # size of the task descriptions. No raw bodies accumulate here.
            with portal.readonly(frontier.path) as db:
                for folder in pending:
                    try:
                        entries = _adopt(db, inbox, folder)
                    except (ValueError, OSError, TypeError, KeyError, sqlite3.Error, CollectorBusy) as exc:
                        errors.append({"deposit": folder.name, "error": type(exc).__name__})
                        continue
                    page[folder] = entries
                    frames += len(entries)
                    if entries:
                        size += len(wire(entries[0][0])) * len(entries)
                    if max(len(page), frames) >= inbox.limits.window or size >= inbox.limits.rpc:
                        break
            if not page:
                break
            retired = _retire(inbox, page, done, errors)
            sync_dir(done)
            sync_dir(queue)
            received += retired
            if progress is not None:
                progress["frames"] += retired
        # Keep normal FIFO delivery free of extra write transactions.
        if scanning or (errors and next_scan):
            with database(inbox.path, write=True) as db:
                if next_scan:
                    db.execute("INSERT OR REPLACE INTO deposit_scan VALUES(1,?,?,?,?)", next_scan)
                else:
                    db.execute("DELETE FROM deposit_scan")
        while n := inbox._ack(frontier):
            acked += n
            if progress is not None:
                progress["acked"] += n
    return dict(deposits=len(paths), frames=received, acked=acked, errors=errors)
