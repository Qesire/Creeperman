"""Windows pull receiver. Durable delivery and evidence review are separate events."""
from __future__ import annotations

import hashlib
import http.client
import os
import shutil
import sqlite3
import tempfile
import time
from collections import defaultdict
from itertools import chain
from contextlib import ExitStack
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from ..locking import collector_lock
from ..runtime_resources import available_memory
from .task_header import Received
from .common import (
    CHUNK,
    DEFAULT_LIMITS,
    KINDS,
    bind,
    checked,
    database,
    decode,
    digest,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync,
    sync_dir,
    uid,
    wire,
)
from .evidence import records, verify
from . import compact
from .protocol import validate_manifest, validate_task

DDL = """
CREATE TABLE IF NOT EXISTS incoming(
 batch_id TEXT PRIMARY KEY, node_id TEXT, entry BLOB, state TEXT, bytes INTEGER,
 receipt BLOB, received REAL, acked REAL, last_error TEXT, retry_at REAL DEFAULT 0,
 attempts INTEGER DEFAULT 0, transfer_bytes INTEGER DEFAULT 0, processed REAL, result BLOB);
CREATE INDEX IF NOT EXISTS delivery ON incoming(state,retry_at,received);
CREATE INDEX IF NOT EXISTS inbox_received ON incoming(received,batch_id) WHERE state='RECEIVED';
CREATE INDEX IF NOT EXISTS inbox_acked ON incoming(received,batch_id) WHERE state='ACKED';
CREATE INDEX IF NOT EXISTS inbox_capture ON incoming(received,batch_id)
 WHERE state='ACKED' AND json_extract(entry,'$.manifest.record_count')>0
 AND json_extract(entry,'$.task.format') IN ('cdx','cdxj');
CREATE INDEX IF NOT EXISTS inbox_edition ON incoming(json_extract(entry,'$.task.source_url'),received,batch_id)
 WHERE state='ACKED' AND json_extract(entry,'$.manifest.record_count')>0;
CREATE TABLE IF NOT EXISTS review_turn(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),oldest_first INTEGER NOT NULL);
INSERT OR IGNORE INTO review_turn VALUES(1,0);
CREATE TABLE IF NOT EXISTS wire_receipts(
 batch_id TEXT PRIMARY KEY REFERENCES incoming, state TEXT, receipt BLOB);
CREATE INDEX IF NOT EXISTS payload ON incoming(json_extract(entry,'$.manifest.payload_sha256'));
CREATE INDEX IF NOT EXISTS content ON incoming(json_extract(entry,'$.manifest.binding.input.sha256'));
CREATE INDEX IF NOT EXISTS by_attempt ON incoming(json_extract(entry,'$.manifest.attempt_id'));
CREATE TABLE IF NOT EXISTS peer_backoff(node_id TEXT PRIMARY KEY, retry_at REAL);
CREATE TABLE IF NOT EXISTS reviews(
 batch_id TEXT, version TEXT, result BLOB, processed REAL, backup TEXT,
 PRIMARY KEY(batch_id,version));
CREATE INDEX IF NOT EXISTS backup_due ON reviews(processed) WHERE backup IS NULL;
CREATE TABLE IF NOT EXISTS cold_checkpoint(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), version TEXT, request TEXT);
INSERT OR IGNORE INTO cold_checkpoint VALUES(1,NULL,NULL);
CREATE TABLE IF NOT EXISTS settlement_round(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), version TEXT NOT NULL, batches BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS deposit_scan(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), after_ns INTEGER, after_name TEXT,
 end_ns INTEGER, end_name TEXT);
CREATE TABLE IF NOT EXISTS pull(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), cursor TEXT NOT NULL, request BLOB);
INSERT OR IGNORE INTO pull VALUES(1,'',NULL);
"""


def _stage_receipt(path, body):
    """Immutable POSIX receipt. Its caller syncs the directory before DB commit."""
    raw = wire(body) + b"\n"
    fd, staged = tempfile.mkstemp(suffix=".part", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            sync(stream)
        try:
            os.link(staged, path)
        except FileExistsError:
            require(path.read_bytes() == raw, "immutable receipt conflict")
    finally:
        os.unlink(staged)


class Inbox:
    def __init__(self, root, consumer_id, data_kind, *, limits=DEFAULT_LIMITS, disk_reserve,
                 backlog_bytes, memory_reserve=0, vault=None, clock=time.time, allow_compact=False,
                 probe_authority=None):
        require(data_kind in KINDS, "invalid data kind")
        self.root = mkdir(root)
        self.incoming = mkdir(self.root / "incoming")
        self.received = mkdir(self.root / "receipts" / "received")
        self.path = self.root / "inbox.sqlite"
        self.consumer, self.kind = identifier(consumer_id), data_kind
        self.reserve, self.backlog = integer(disk_reserve), integer(backlog_bytes)
        self.memory_reserve = integer(memory_reserve)
        require(type(allow_compact) is bool, "invalid transfer setting")
        self.compact = allow_compact
        self.probe_authority = digest(probe_authority) if probe_authority is not None else None
        require(vault is None or vault.identity["data_kind"] == data_kind, "incorrect vault data kind")
        self.limits, self.vault, self.clock = limits, vault, clock
        self.recovered = False
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "inbox-v1", [consumer_id, data_kind])

    def file(self, bid):
        return self.incoming / (digest(bid) + ".ndjson.zst")

    def receipt_path(self, bid):
        return self.received / (digest(bid) + ".json")

    def _validate(self, entry):
        task, manifest = entry["task"], entry["manifest"]
        validate_task(task)
        require(task["data_kind"] == self.kind, "wrong data kind")
        validate_manifest(manifest, task, self.limits)
        require(entry["path"] == "/v1/batches/" + manifest["batch_id"], "invalid transfer path")

    def _receipt_file(self, entry, *, group_local=False):
        """Recover after either atomic publication without generating a second receipt."""
        m = entry["manifest"]
        bid = m["batch_id"]
        file, path = self.file(bid), self.receipt_path(bid)
        header = None
        if isinstance(entry, Received):
            entry.check(file)
            header = entry.header
        else:
            verify(file, entry["task"], m, self.limits)
        policy = entry["task"]["durability"]
        facts = {"batch_id": bid, "node_id": m["node_id"], "sha256": m["payload_sha256"],
                 "durability": policy}
        if path.exists():
            body = decode(path.read_bytes())
            receipt = body["receipt"]
            require(body["consumer_id"] == self.consumer and body["entry"] == entry
                    and body["file"] == file.relative_to(self.root).as_posix()
                    and all(receipt[k] == v for k, v in facts.items()), "received receipt conflict")
            identifier(receipt["receipt_id"])
        else:
            receipt = {**facts, "receipt_id": uid(), "persisted_at": self.clock()}
            body = {"consumer_id": self.consumer, "entry": entry,
                    "file": file.relative_to(self.root).as_posix(), "receipt": receipt}
            if header:
                body['task_header'] = header
            if group_local and policy == "local-durable":
                _stage_receipt(path, body)
            else:
                save(path, body)
        if policy == "offsite-durable":
            require(self.vault is not None, "cold store is required before ACK")
            self.vault.receive(file, path, m)
        require(decode(path.read_bytes()) == body, "receipt readback mismatch")
        return receipt

    def _commit_receipts(self, receipts):
        """The files and all required offsite acknowledgments are already durable."""
        if not receipts:
            return
        updates = [(wire(item), item["persisted_at"], item["batch_id"]) for item in receipts]
        with database(self.path, write=True) as db:
            changed = db.executemany("""UPDATE incoming SET state='RECEIVED',receipt=?,received=?,
                          last_error=NULL,retry_at=0 WHERE batch_id=? AND state='FETCHING'""", updates)
            require(changed.rowcount == len(updates), "missing receipt reservation")

    def _receipt(self, entry):
        self._commit_receipts([self._receipt_file(entry)])

    def _receive(self, entry, readers):
        manifest = entry["manifest"]
        bid, node = manifest["batch_id"], manifest["node_id"]
        file = self.file(bid)
        part = self.incoming / (bid + ".part")
        size = 0
        try:
            part.unlink(missing_ok=True)
            if not file.exists():
                require(node in readers, "unregistered Outbox")
                # A pending listing is data, never a fetch URL or an open path.
                reader = readers[node]
                negotiate = (self.compact and manifest["schema_version"] == compact.SCHEMA
                             and hasattr(reader, "compact_reader") and compact.enough(manifest, self.limits))
                if negotiate:
                    with database(self.path) as db:
                        negotiate = not db.execute("""SELECT 1 FROM wire_receipts
                                WHERE batch_id=? AND state='fallback'""", (bid,)).fetchone()
                for mode in ([True,False] if negotiate else [False]):
                    method = reader.compact_reader if mode else reader.reader
                    with ExitStack() as stack:
                        try:
                            stream, length = stack.enter_context(method(bid))
                        except (TimeoutError, ConnectionError, http.client.HTTPException):
                            if not mode:
                                raise
                            # The remote probe may time out before the file service sends any headers.
                            # Retain the downgrade even if the direct reader is also temporarily busy.
                            with database(self.path, write=True) as db:
                                db.execute("INSERT OR REPLACE INTO wire_receipts VALUES(?,'fallback',NULL)", (bid,))
                            continue
                        if mode and stream.getheader("D140-Format") == compact.CODEC:
                            try:
                                require(0 < length < manifest["compressed_bytes"], "oversized compact form")
                                blob = stream.read(length)
                                size += len(blob)
                                require(len(blob) == length, "truncated compact form")
                                proof = compact.restore(blob, part, entry["task"], manifest, self.limits,
                                                        authority=self.probe_authority)
                            except compact.ERRORS:
                                part.unlink(missing_ok=True)
                                with database(self.path, write=True) as db:
                                    db.execute("INSERT OR REPLACE INTO wire_receipts VALUES(?,'fallback',NULL)",(bid,))
                                continue
                            with database(self.path, write=True) as db:
                                db.execute("INSERT OR REPLACE INTO wire_receipts VALUES(?,'verified',?)",(bid,wire(proof)))
                            break
                        require(length == manifest["compressed_bytes"], "wrong transfer length")
                        digestor = hashlib.sha256()
                        copied = 0
                        with part.open("xb") as out:
                            while block := stream.read(min(CHUNK, length - copied + 1)):
                                copied += len(block)
                                size += len(block)
                                require(copied <= length, "excess transfer bytes")
                                digestor.update(block)
                                out.write(block)
                            require(length == copied and digestor.hexdigest() == manifest["payload_sha256"],
                                    "truncated or corrupt transfer")
                            sync(out)
                        break
                verify(part, entry["task"], manifest, self.limits)
                publish(part, file)
                entry = Received(entry, file)
            self._receipt(entry)
            return None
        except (OSError, http.client.HTTPException, ValueError, KeyError, sqlite3.OperationalError) as exc:
            reason = type(exc).__name__
            if isinstance(exc, ValueError):
                reason += ": " + str(exc)[:160]
            if getattr(exc, "status", None):
                reason += "_" + str(exc.status)
            wait = max(30, getattr(exc, "retry_after_s", None) or 0)
            # A published file still consumes the backlog while its receipt
            # or cold copy is pending. A failed connection holds no disk.
            state = "FETCHING" if file.exists() else "RETRY"
            retry_at = self.clock() + wait
            status = getattr(exc, "status", 0)
            outage = state == "RETRY" and (isinstance(exc, (ConnectionError, TimeoutError, http.client.HTTPException))
                                          or status in (408, 429) or status >= 500)
            with database(self.path, write=True) as db:
                if outage:
                    db.execute("""INSERT INTO peer_backoff VALUES(?,?) ON CONFLICT(node_id)
                        DO UPDATE SET retry_at=max(retry_at,excluded.retry_at)""", (node, retry_at))
                db.execute("UPDATE incoming SET state=?,last_error=?,retry_at=? WHERE batch_id=? AND state='FETCHING'",
                           (state, reason, retry_at, bid))
            return {"batch_id": bid, "node_id": node, "error": reason,
                    "peer_retry_at": retry_at if outage else None}
        finally:
            part.unlink(missing_ok=True)
            with database(self.path, write=True) as db:
                db.execute("""UPDATE incoming SET attempts=attempts+1,transfer_bytes=transfer_bytes+?
                              WHERE batch_id=?""", (size, bid))

    def _ack(self, frontier):
        # Both callers own the pull lock. Only this owner may transition
        # RECEIVED rows or change pull.request. Keep the review writer free
        # while reading the page, including every empty and replayed poll.
        with database(self.path) as db:
            db.execute("BEGIN")
            saved = db.execute("SELECT request FROM pull").fetchone()[0]
            if saved:
                body = decode(saved)
                ids = [digest(r["batch_id"]) for r in body["receipts"]]
                # Drive lookups from the saved IDs, not the entire backlog.
                rows = db.execute("""SELECT batch_id,entry,receipt FROM json_each(?) AS b
                    CROSS JOIN incoming AS i ON i.batch_id=b.value WHERE i.state='RECEIVED'""",
                    (wire(ids).decode(),)).fetchall()
            else:
                rows = db.execute("""SELECT batch_id,entry,receipt FROM incoming INDEXED BY inbox_received
                    WHERE state='RECEIVED' ORDER BY received,batch_id LIMIT ?""", (self.limits.window,)).fetchall()
                if not rows:
                    return 0
                body = {"consumer_id": self.consumer, "request_id": uid(),
                        "receipts": [decode(row["receipt"]) for row in rows]}
            db.commit()
            deliveries = {row["batch_id"]: row for row in rows}
            require(body["consumer_id"] == self.consumer and len(deliveries) == len(body["receipts"])
                    and len({r["batch_id"] for r in body["receipts"]}) == len(deliveries) > 0,
                    "inbox changed before ACK")
            for receipt in body["receipts"]:
                row = deliveries.get(digest(receipt["batch_id"]))
                require(row and row["receipt"] == wire(receipt), "inbox changed before ACK")
            if not saved:
                saved = wire(body)
                db.execute("BEGIN IMMEDIATE")
                require(db.execute("UPDATE pull SET request=? WHERE request IS NULL", (saved,)).rowcount == 1,
                        "another ACK pending")
        ids = []
        for receipt in body["receipts"]:
            bid = receipt["batch_id"]
            body_on_disk = decode(self.receipt_path(bid).read_bytes())
            require(body_on_disk["receipt"] == receipt and body_on_disk["consumer_id"] == self.consumer
                    and body_on_disk["file"] == self.file(bid).relative_to(self.root).as_posix(),
                    "receipt changed before ACK")
            entry = body_on_disk["entry"]
            self._validate(entry)
            m = entry["manifest"]
            require(wire(entry) == deliveries[bid]["entry"] and m["batch_id"] == bid
                    and m["node_id"] == receipt["node_id"] and m["payload_sha256"] == receipt["sha256"],
                    "batch changed before ACK")
            checked(self.file(bid), m["compressed_bytes"], receipt["sha256"])
            ids.append(bid)
        response = frontier.ack_batch(self.consumer, body)
        require(response["received"] == ids, "incomplete ACK response")
        # A brief local writer conflict after the remote commit must not
        # resend the ACK or repeat all file checks. Retry only this local,
        # fully rolled-back transaction. A lost process reuses saved above.
        updates = [(self.clock(), bid, deliveries[bid]["receipt"], deliveries[bid]["entry"]) for bid in ids]
        for attempt in range(2):
            try:
                with database(self.path, write=True) as db:
                    require(db.execute("UPDATE pull SET request=NULL WHERE request=?", (saved,)).rowcount == 1,
                            "ACK request changed")
                    changed = db.executemany("""UPDATE incoming SET state='ACKED',acked=?
                        WHERE batch_id=? AND state='RECEIVED' AND receipt=? AND entry=?""", updates)
                    require(changed.rowcount == len(ids), "inbox changed during ACK")
                break
            except sqlite3.OperationalError as exc:
                if attempt or (getattr(exc, "sqlite_errorcode", 0) & 255) != sqlite3.SQLITE_BUSY:
                    raise
        return len(ids)

    def _select(self, entries):
        """Reserve the entire page before starting any concurrent transfer."""
        groups = defaultdict(list)
        if not entries:
            return groups
        free = max(0, shutil.disk_usage(self.root).free - self.reserve)
        with database(self.path, write=True) as db:
            # Direct deposits already occupy this volume. Only a genuinely
            # missing transfer requires a backlog scan. The first such scan
            # includes earlier reservations in this same transaction.
            backlog = None
            queued = set()
            cooling = {row[0] for row in db.execute("SELECT node_id FROM peer_backoff WHERE retry_at>?",
                                                     (self.clock(),))}
            for entry in entries:
                # Only _adopt can hand us a Received with an accounted
                # task header. Its task, manifest and path have just been
                # checked. Raw pull entries still require full validation.
                if not isinstance(entry, Received) or entry.header is None:
                    self._validate(entry)
                m = entry["manifest"]
                bid, node, size = m["batch_id"], m["node_id"], m["compressed_bytes"]
                if bid in queued or (node in cooling and not self.file(bid).exists()):
                    continue
                prior = db.execute("SELECT state,retry_at,entry FROM incoming WHERE batch_id=?", (bid,)).fetchone()
                encoded = wire(entry)
                if prior:
                    require(prior["entry"] == encoded, "conflicting pending entry")
                    if prior["state"] not in ("FETCHING", "RETRY") or prior["retry_at"] > self.clock():
                        continue
                # FETCHING is a durable reservation. Charge it exactly once,
                # including across a crash between publication and the receipt.
                additional = 0 if prior and prior["state"] == "FETCHING" else size
                if not self.file(bid).exists():
                    if backlog is None:
                        backlog = db.execute("""SELECT coalesce(sum(bytes),0) FROM incoming
                            WHERE state IN ('FETCHING','RECEIVED','ACKED')""").fetchone()[0]
                    if size > free or backlog + additional > self.backlog:
                        continue
                    free -= size
                if backlog is not None:
                    backlog += additional
                db.execute("""INSERT INTO incoming(batch_id,node_id,entry,state,bytes)
                              VALUES(?,?,?,'FETCHING',?)
                              ON CONFLICT(batch_id) DO UPDATE SET state='FETCHING'""",
                           (bid, node, encoded, size))
                queued.add(bid)
                groups[node].append(entry)
        return groups

    def pull(self, frontier, readers):
        with collector_lock(self.root / "pull"):
            if not self.recovered:
                # A partial file may itself occupy the last free space. Release
                # interrupted writes before calculating this page's reservation.
                for root in (self.incoming, self.received):
                    for part in root.glob("*.part"):
                        part.unlink()
                    sync_dir(root)
                self.recovered = True
            acked = self._ack(frontier)
            if acked:
                # A replay covers exactly its journaled IDs. Other lanes may
                # have persisted receipts while that reply was in flight.
                # Drain at most the previous retry page plus one listing page
                # before _select skips those already-RECEIVED siblings.
                for _ in range(2):
                    count = self._ack(frontier)
                    acked += count
                    if count < self.limits.window:
                        break
            with database(self.path) as db:
                after = db.execute("SELECT cursor FROM pull").fetchone()[0]
                retry = [decode(row[0]) for row in db.execute("""SELECT entry FROM incoming
                    WHERE state IN ('FETCHING','RETRY') AND retry_at<=? ORDER BY retry_at,batch_id LIMIT ?""",
                    (self.clock(), self.limits.window))]
            page = frontier.list_pending(self.consumer, after=after, limit=self.limits.window)
            if after and not page["batches"]:
                # The previous tail can disappear between two calls. Rewind
                # once, so a new lower ID is not delayed a whole idle period.
                page = frontier.list_pending(self.consumer, limit=self.limits.window)
            memory = available_memory()
            lanes = self.limits.connections
            if memory is not None:
                lanes = min(lanes, max(0, (memory - self.memory_reserve) // self.limits.uncompressed))
            if not lanes:
                return {"state": "memory_pressure", "acked": acked}
            groups = self._select(retry + page["batches"])
            if page["next_cursor"] != after:
                with database(self.path, write=True) as db:
                    db.execute("UPDATE pull SET cursor=?", (page["next_cursor"],))

            def receive_group(entries):
                failures, skipped, retry_at = [], [], None
                for entry in entries:
                    bid = entry["manifest"]["batch_id"]
                    if retry_at and not self.file(bid).exists():
                        skipped.append((retry_at, bid))
                        continue
                    if error := self._receive(entry, readers):
                        failures.append(error)
                        retry_at = error.get("peer_retry_at") or retry_at
                if skipped:
                    # A failed connection has no claim on the disk. These
                    # files were never requested and have no transfer cost.
                    with database(self.path, write=True) as db:
                        db.executemany("""UPDATE incoming SET state='RETRY',retry_at=?
                            WHERE batch_id=? AND state='FETCHING'""", skipped)
                return failures

            errors = []
            if groups:
                with ThreadPoolExecutor(max_workers=min(len(groups), lanes)) as pool:
                    pending = [pool.submit(receive_group, entries) for entries in groups.values()]
                    while pending:
                        finished, pending = wait(pending, timeout=1, return_when=FIRST_COMPLETED)
                        for job in finished:
                            errors.extend(job.result())
                        # A slow next file on the same peer must not pin
                        # already durable output. Keep one ACK journal owner.
                        while (count := self._ack(frontier)):
                            acked += count
                            if count < self.limits.window:
                                break
            return {"state": "pull" if groups else "backlog_or_space" if page["batches"] else "idle",
                    "acked": acked, "errors": errors, "next_cursor": page["next_cursor"]}

    def recover_received(self, *, batch=None):
        """Recover ACKed but not yet settled offsite-durable packets after SSD loss.

        Revalidate bytes and allow the ordinary ACK journal to reconcile the
        original receipt. Neither a new receipt nor a new award is fabricated.
        """
        from .vault import _copy
        vault = self.vault
        require(vault is not None, "no cold volume configured")
        vault._check()
        directory = vault.root / "received"
        restored = []
        with collector_lock(self.root / "pull"):
            paths = [directory / (digest(batch) + ".json")] if batch else directory.glob("*.json")
            for path in paths:
                bid = digest(path.stem)
                with database(self.path) as db:
                    prior = db.execute("SELECT state FROM incoming WHERE batch_id=?", (bid,)).fetchone()
                if prior and prior[0] not in ("FETCHING", "RETRY"):
                    continue
                refs = decode(path.read_bytes())
                ref = refs["receipt"]
                obj = checked(vault._object(ref["sha256"]), integer(ref["bytes"], 1, self.limits.rpc),
                              ref["sha256"])
                body = decode(obj.read_bytes())
                entry = body["entry"]
                self._validate(entry)
                m = entry["manifest"]
                require(body["consumer_id"] == self.consumer and bid == m["batch_id"] and
                        entry["task"]["durability"] == "offsite-durable" and refs["payload"] == {
                            "sha256": m["payload_sha256"], "bytes": m["compressed_bytes"]},
                        "wrong offsite receipt")
                if not self._select([entry]):
                    continue
                _copy(vault._object(m["payload_sha256"]), self.file(bid), refs["payload"])
                _copy(obj, self.receipt_path(bid), ref)
                self._receipt(entry)
                restored.append(bid)
                if len(restored) >= self.limits.window:
                    break
        return {"recovered": restored, "state": "awaiting_ack" if restored else "idle"}

    def locate(self, payload, *, line=None):
        """Resolve a reviewed source_ref after relocation, never follow a historical path."""
        with database(self.path) as db:
            found = db.execute("""SELECT entry,receipt FROM incoming WHERE result IS NOT NULL
                AND json_extract(entry,'$.manifest.payload_sha256')=?""", (digest(payload),)).fetchone()
            if found is None:
                # An original may have multiple editions, observations or parser versions.
                candidates = db.execute("""SELECT entry,receipt FROM incoming WHERE result IS NOT NULL
                    AND json_extract(entry,'$.manifest.binding.input.sha256')=?
                    AND (? IS NULL OR ? BETWEEN json_extract(entry,'$.manifest.record_start')
                    AND json_extract(entry,'$.manifest.record_start')+json_extract(entry,'$.manifest.record_count')-1)
                    LIMIT 2""", (payload, line, line)).fetchall()
                require(len(candidates) <= 1, "ambiguous original, specify a packet digest")
                found = candidates[0] if candidates else None
        require(found, "no reviewed evidence for this digest")
        entry = decode(found["entry"])
        self._validate(entry)
        m = entry["manifest"]
        bid = m["batch_id"]
        delivery = decode(self.receipt_path(bid).read_bytes())
        require(delivery["consumer_id"] == self.consumer and delivery["entry"] == entry
                and delivery["receipt"] == decode(found["receipt"]), "custody conflict")
        file = self.root / "evidence" / (bid + ".ndjson.zst")
        result = {"manifest": m, "source": entry["task"], "file": file.relative_to(self.root).as_posix(),
                  "receipt_id": delivery["receipt"]["receipt_id"], "consumer_id": self.consumer}
        first = m.get("record_start", m["coverage"]["start"])
        if line is not None:
            integer(line, first, first + m["record_count"] - 1)
        for ordinal, row in enumerate(records(file, entry["task"], m, self.limits), first):
            if line == ordinal:
                result["record"] = row
        return result

    def needs_consumption(self):
        """Only query the live subsets while a continuous consumer is idle."""
        with database(self.path) as db:
            return bool(db.execute("""SELECT EXISTS(SELECT 1 FROM incoming WHERE state='ACKED')
                OR EXISTS(SELECT 1 FROM settlement_round)
                OR (? AND (EXISTS(SELECT 1 FROM reviews WHERE backup IS NULL)
                    OR EXISTS(SELECT 1 FROM cold_checkpoint WHERE request IS NOT NULL)))""",
                (self.vault is not None,)).fetchone()[0])

    def ready(self, limit):
        with database(self.path) as db:
            return [decode(row[0]) for row in db.execute("""SELECT entry FROM incoming INDEXED BY inbox_acked
                WHERE state='ACKED' ORDER BY received,batch_id LIMIT ?""", (integer(limit, 1),))]

    def has_ready(self):
        """An idle poll does not fetch, sort or decode any packet."""
        with database(self.path) as db:
            return db.execute("SELECT 1 FROM incoming INDEXED BY inbox_acked WHERE state='ACKED' LIMIT 1").fetchone() is not None

    @staticmethod
    def _candidates(db, count, rules):
        """Alternate exact-source/capture candidates and FIFO without rescanning history.

        Only the ordinary reviewer can qualify a row. A front-of-queue hint
        never establishes authorship, a date, a selector or a ledger claim.
        """
        fifo = db.execute("""SELECT batch_id,entry FROM incoming INDEXED BY inbox_acked
            WHERE state='ACKED' ORDER BY received,batch_id LIMIT ?""", (count,))
        if rules is None:
            yield from fifo
            return
        hashes, urls = set(), set()
        for rule in rules:
            if not isinstance(rule, dict):
                continue
            sha = rule.get("input_sha256")
            if isinstance(sha, str) and sha:
                hashes.add(sha)
            else:
                binding = rule.get("edition_binding")
                url = binding.get("source_url") if isinstance(binding, dict) else rule.get("source_url")
                if isinstance(url, str) and url:
                    urls.add(url)
        prefer = []
        if hashes:
            prefer.append(db.execute("""SELECT batch_id,entry FROM incoming INDEXED BY content
                WHERE state='ACKED' AND json_extract(entry,'$.manifest.record_count')>0
                AND json_extract(entry,'$.manifest.binding.input.sha256') IN (SELECT value FROM json_each(?))
                ORDER BY received,batch_id LIMIT ?""", (wire(sorted(hashes)).decode(), count)))
        if urls:
            prefer.append(db.execute("""SELECT batch_id,entry FROM incoming INDEXED BY inbox_edition
                WHERE state='ACKED' AND json_extract(entry,'$.manifest.record_count')>0
                AND json_extract(entry,'$.task.source_url') IN (SELECT value FROM json_each(?))
                ORDER BY received,batch_id LIMIT ?""", (wire(sorted(urls)).decode(), count)))
        prefer.append(db.execute("""SELECT batch_id,entry FROM incoming INDEXED BY inbox_capture
            WHERE state='ACKED' AND json_extract(entry,'$.manifest.record_count')>0
            AND json_extract(entry,'$.task.format') IN ('cdx','cdxj')
            ORDER BY received,batch_id LIMIT ?""", (count,)))
        # Rotate the first turn on successful publication, even for a one-item
        # group or a byte-limited round. Preserve arrival order within a lane.
        first = db.execute("SELECT oldest_first FROM review_turn").fetchone()[0]
        lanes = [chain.from_iterable(prefer), iter(fifo)]
        seen = set()
        while len(seen) < count:
            for index in (first, 1-first):
                entry = next((row for row in lanes[index] if row[0] not in seen), None)
                if entry is not None:
                    seen.add(entry[0])
                    yield entry
                    first = 1-index
                    break
            else:
                break

    def selection(self, limit, *, compact=False, rules=None):
        """A failed publication must resume its original group even if the limit changed."""
        with database(self.path) as db:
            pending = db.execute("SELECT batches FROM settlement_round").fetchone()
            if pending:
                entries = []
                for bid in decode(pending[0])["ids"]:
                    row = db.execute("SELECT entry FROM incoming WHERE batch_id=? AND state='ACKED'",
                                     (digest(bid),)).fetchone()
                    require(row, "missing interrupted round member")
                    entries.append(decode(row[0]))
                return entries
            from .task_header import empty
            # Empty segments take no parser slot in the receipt-only path.
            # Never reorder a saved round or exceed its existing byte bound.
            entries, size, available = [], 0, integer(limit, 1)
            count = max(limit, self.limits.page) if compact else limit
            for _, raw in self._candidates(db, count, rules):
                if compact and entries and size + len(raw) > self.limits.rpc:
                    break
                entry = decode(raw)
                if not compact or not empty(entry):
                    if not available:
                        break
                    available -= 1
                entries.append(entry)
                size += len(raw)
            return entries

    def begin_round(self, entries, version):
        members = wire({"ids": [e["manifest"]["batch_id"] for e in entries]})
        with database(self.path, write=True) as db:
            db.execute("INSERT OR IGNORE INTO settlement_round VALUES(1,?,?)", (version, members))
            require(tuple(db.execute("SELECT version,batches FROM settlement_round").fetchone())
                    == (version, members), "finish the interrupted round with its original policy")

    def finish_round(self, results):
        with database(self.path, write=True) as db:
            active = db.execute("SELECT * FROM settlement_round").fetchone()
            require(active and decode(active["batches"])["ids"] == [r["batch_id"] for r in results],
                    "incomplete publication")
            for result in results:
                bid = result["batch_id"]
                require(result["review_version"] == active["version"], "unexpected review policy")
                receipt = wire({k: v for k, v in result.items() if k != "idempotent"})
                require(db.execute("""UPDATE incoming SET state='PROCESSED',processed=?,result=?
                        WHERE batch_id=? AND state='ACKED'""", (self.clock(), receipt, bid)).rowcount,
                        "unacknowledged evidence cannot be processed")
                db.execute("INSERT OR IGNORE INTO reviews VALUES(?,?,?,?,NULL)",
                           (bid, result["review_version"], receipt, self.clock()))
                require(db.execute("SELECT result FROM reviews WHERE batch_id=? AND version=?",
                                   (bid, result["review_version"])).fetchone()[0] == receipt,
                        "immutable review receipt conflict")
            db.execute("UPDATE review_turn SET oldest_first=1-oldest_first")
            db.execute("DELETE FROM settlement_round")

    def rereview(self, batch_id):
        """Reopen local interpretation only. Preserve all prior decisions and receipts."""
        with collector_lock(self.root / "settlement"), database(self.path, write=True) as db:
            require(db.execute("UPDATE incoming SET state='ACKED' WHERE batch_id=? AND state='PROCESSED'",
                               (digest(batch_id),)).rowcount, "unknown or unprocessed batch")
