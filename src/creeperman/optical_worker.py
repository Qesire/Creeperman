"""Pull leased, retained optical originals from one hub and return their parsed contents."""
import argparse
import base64
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing
from datetime import datetime, timezone
import gzip
import http.client
import ipaddress
import json
import multiprocessing
import os
from pathlib import Path
import random
import re
import sqlite3
import sys
import time
import threading
import uuid
from urllib.parse import urlsplit

from . import optical_hints, optical_pack
from .locking import collector_lock
from .optical_cache import WorkerCache
from .optical_catalog import parse_payload
from .optical_hub import MAX_ENTITY as WIRE_LIMIT, decode_entity, load_token, validate_token
from .source_frontier import digest
from .runtime_resources import parser_capacity

CHUNK_TARGET = 2 * 1024 ** 2
# The 25 MB fleet replay trades 356 KB for 0.145 s of hub CPU between gzip
# and zstd-9. Sample large response bodies, excluding server/RTT time.
DENSE_BELOW_BYTES_PER_SECOND = 2.5 * 1024**2
COMPLETION_WINDOW = 0.025
DISPOSITIONS = ("committed", "replayed", "stale", "conflict", "invalid", "deferred")
WIRE_ITEMS = 32


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


class RetryLater(Exception):
    pass


class SplitBatch(Exception):
    pass


class Hub:
    """One reusable, verified connection. Only the configured hub receives the bearer."""
    def __init__(self, address, token, stats):
        p = urlsplit(address)
        if (not p.hostname or p.path not in ("", "/") or p.username is not None or p.password is not None
                or p.query or p.fragment or p.scheme not in ("https", "http")):
            raise ValueError("expected an HTTP(S) hub origin")
        if p.scheme == "http" and p.hostname != "localhost":
            try:
                loopback = ipaddress.ip_address(p.hostname).is_loopback
            except ValueError:
                loopback = False
            if not loopback:
                raise ValueError("use HTTPS for remote hubs")
        validate_token(token)
        self.lease_seconds = 120
        self.last_read = 0.0
        self.receive_rate = None
        self.origin = f"{p.scheme}://{p.netloc.lower()}"
        cls = http.client.HTTPSConnection if p.scheme == "https" else http.client.HTTPConnection
        self.conn = cls(p.hostname, p.port, timeout=30)
        self.token = token
        self.stats = stats

    def close(self):
        self.conn.close()

    def capabilities(self):
        """Discover claim limits; old hubs retain their 32-item total lease window."""
        try:
            self.conn.request("GET", "/v1/status", headers={"Authorization": "Bearer " + self.token,
                                                          "Accept-Encoding": "gzip"})
            response = self.conn.getresponse()
            raw = response.read(WIRE_LIMIT + 1)
            self.last_read = time.monotonic()
            self.stats["download_bytes"] += len(raw)
            if response.status == 429 or 500 <= response.status < 600:
                raise RetryLater(f"hub returned HTTP {response.status}")
            if response.status != 200:
                raise ValueError(f"hub rejected status with HTTP {response.status}")
            value = decode_entity(raw, response.getheader("Content-Encoding", "identity"))
            limits = value.get("limits", {"max_claim_items": WIRE_ITEMS, "max_claim_bytes": 8 * 1024**2,
                                          "worker_inflight_items": WIRE_ITEMS})
            if (not isinstance(limits, dict) or any(type(limits.get(key)) is not int or limits[key] < 1
                                                   for key in ("max_claim_items", "max_claim_bytes"))
                    or limits.get("worker_inflight_items") is not None
                       and (type(limits["worker_inflight_items"]) is not int or limits["worker_inflight_items"] < 1)):
                raise ValueError("invalid advertised hub capacity")
            return limits
        except (OSError, EOFError, http.client.HTTPException) as exc:
            self.close()
            raise RetryLater(str(exc)) from exc

    def call(self, route, body, compressed=False, *, pack_headers=None):
        headers = {"Content-Type": "application/json", "Accept-Encoding": "gzip",
                   "Authorization": "Bearer " + self.token}
        if pack_headers is not None:
            headers.update(pack_headers)
        if compressed:
            headers["Content-Encoding"] = "gzip"
        try:
            if time.monotonic() - self.last_read >= 1.8:
                self.close()
            self.conn.request("POST", "/v1/" + route, body=body, headers=headers)
            self.stats["upload_bytes"] += len(body)
            resp = self.conn.getresponse()
            started_read = time.monotonic()
            raw = resp.read(WIRE_LIMIT + 1)
            self.stats["download_bytes"] += len(raw)
            self.last_read = time.monotonic()
            if pack_headers is not None and resp.status == 200 and len(raw) >= 64 * 1024:
                rate = len(raw) / max(0.0001, self.last_read - started_read)
                # Smooth seconds per byte. A fast buffered sample cannot erase a
                # slow tailnet measurement from the previous batch.
                self.receive_rate = rate if self.receive_rate is None else 2 / (1 / self.receive_rate + 1 / rate)
            if len(raw) > WIRE_LIMIT:
                raise ValueError("hub response exceeds size limit")
            if resp.status == 413:
                raise SplitBatch()
            if resp.status == 429 or 500 <= resp.status < 600:
                raise RetryLater(f"hub returned HTTP {resp.status}")
            if resp.status != 200:
                raise ValueError(f"hub rejected {route} with HTTP {resp.status}")
            encoding = resp.getheader("Content-Encoding", "identity")
            if pack_headers is not None and resp.headers.get_content_type() == optical_pack.MEDIA_TYPE:
                items, bodies, ttl = optical_pack.decode_pack(raw, encoding)
                if route == "claim":
                    self.lease_seconds = ttl
                return items, bodies
            if route == "bodies":
                raise ValueError("expected a packed repair response")
            data = decode_entity(raw, encoding)
            if route == "claim":
                ttl = data.get("lease_seconds", 120)
                if type(ttl) is not int or not 5 <= ttl <= 3600:
                    raise ValueError("invalid lease duration")
                self.lease_seconds = ttl
            items = data["items"]
            if not isinstance(items, list):
                raise ValueError("hub response must contain an items list")
            return (items, None) if pack_headers is not None else items
        except (OSError, EOFError, http.client.HTTPException) as exc:
            self.close()
            raise RetryLater(str(exc)) from exc


class LeaseKeeper:
    """Renew outstanding parses independently of uploads and window refills."""
    def __init__(self, origin, token, worker, stats):
        self.hub = Hub(origin, token, stats)
        self.worker = worker
        self.changed = threading.Condition()
        self.tokens = {}
        self.closed = False
        self.thread = threading.Thread(target=self._run, daemon=True, name="optical-lease-renewal")
        self.thread.start()

    def set(self, tokens, ttl=120):
        with self.changed:
            now = time.monotonic()
            if not self.tokens:
                self.next_due = now + max(1, ttl / 3)
            # Updating the active window must not postpone older grants' renewal
            # or keep a wedged parser alive indefinitely as other items flow past.
            self.tokens = {t: self.tokens.get(t, now + max(300, ttl * 8)) for t in tokens}
            self.interval = max(1, ttl / 3)
            self.changed.notify()

    def _run(self):
        try:
            while True:
                with self.changed:
                    self.changed.wait_for(lambda: self.closed or self.tokens)
                    if self.closed:
                        return
                    now = time.monotonic()
                    if now < self.next_due:
                        self.changed.wait(self.next_due - now)
                        continue
                    tokens = [t for t, deadline in self.tokens.items() if now < deadline]
                    self.next_due = now + self.interval
                    if not tokens:
                        continue
                try:
                    for offset in range(0, len(tokens), WIRE_ITEMS):
                        self.hub.call("renew", encode({"worker": self.worker, "tokens": tokens[offset:offset + WIRE_ITEMS]}))
                except (RetryLater, ValueError, KeyError) as exc:
                    print(f"Lease renewal unavailable: {exc}", file=sys.stderr, flush=True)
        finally:
            self.hub.close()

    def close(self):
        with self.changed:
            self.closed = True
            self.changed.notify()
        self.thread.join()


def pack_headers(codec, mode):
    available = optical_pack.available_codecs()
    if codec in ("zstd", "zstd-dense") and "zstd" not in available:
        raise ValueError("install Creeperman's transfer extra to enable zstd")
    encodings = "zstd, gzip, identity" if codec in ("zstd", "zstd-dense", "auto") and "zstd" in available else "gzip, identity"
    headers = {"Accept": optical_pack.MEDIA_TYPE, "Accept-Encoding": encodings,
               "X-Creeperman-Body-Mode": mode}
    if codec == "zstd-dense":
        headers["X-Creeperman-Zstd-Level"] = "9"
    return headers


def request_codec(codec, receive_rate):
    if codec != "auto":
        return codec
    if ("zstd" in optical_pack.available_codecs() and receive_rate is not None
            and receive_rate < DENSE_BELOW_BYTES_PER_SECOND):
        return "zstd-dense"
    return "gzip"


def resolve_bodies(hub, worker, items, received, cache, headers, stats):
    """Resolve verified originals per SHA while keeping every URL's independent lease."""
    sizes = {item["sha"]: item["size"] for item in items}
    bodies = received.copy()
    with cache.batch():
        for sha, size in sizes.items():
            if sha in received:
                continue
            local = cache.read(sha, size)
            if local is not None:
                bodies[sha] = local
                stats["local_body_bytes"] += size
    missing = [item for item in items if item["sha"] not in bodies]
    expired = set()
    transferred = dict(received)
    if missing:
        requests = [{k: i[k] for k in ("token", "url", "sha")} for i in missing]
        live, fetched = hub.call("bodies", encode({"worker": worker, "items": requests}),
                                 pack_headers=headers)
        expected = {i["token"]: i for i in missing}
        stable = ("url", "sha", "size", "root", "kind", "content_type", "depth")
        for current in live:
            old = expected.pop(current["token"], None)
            if old is None or any(old[k] != current[k] for k in stable) or current["sha"] not in fetched:
                raise ValueError("repair response differs from the leased original")
        expired = set(expected)
        stats["stale"] += len(expired)
        bodies.update(fetched)
        transferred.update(fetched)
    with cache.batch():
        for sha, body in transferred.items():
            cache.put(sha, body)
            stats["transferred_body_bytes"] += len(body)
    return [{**item, "body": bodies[item["sha"]]} for item in items if item["token"] not in expired]


def parse_item(item):
    body = item["body"] if "body" in item else base64.b64decode(item["body_b64"], validate=True)
    result = parse_payload(item, body)
    return {key: item[key] for key in ("url", "sha", "token")} | {"result": result}


def compressed_groups(worker, reports):
    # Retain each serialized report only once while grouping. A single unusually
    # dense page can be completed locally by the hub using its original bytes.
    prefix = b'{"worker":' + encode(worker) + b',"items":['
    parts, tokens, size = [], [], len(prefix) + 2
    for item in reports:
        part = encode(item)
        if len(part) + len(prefix) + 2 > WIRE_LIMIT - 65536:
            part = encode({**item, "result": None})
        if parts and (len(parts) >= WIRE_ITEMS or size + len(part) + 1 > CHUNK_TARGET):
            yield gzip.compress(prefix + b",".join(parts) + b"]}", compresslevel=1, mtime=0), encode(tokens)
            parts, tokens, size = [], [], len(prefix) + 2
        parts.append(part)
        tokens.append(item["token"])
        size += len(part) + 1
    if parts:
        yield gzip.compress(prefix + b",".join(parts) + b"]}", compresslevel=1, mtime=0), encode(tokens)


def bind_spool(db, origin, worker):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS owner (singleton INTEGER PRIMARY KEY CHECK(singleton=1), hub TEXT, worker TEXT);
        CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, payload BLOB NOT NULL, tokens BLOB NOT NULL);
    """)
    with db:
        db.execute("INSERT OR IGNORE INTO owner VALUES (1,?,?)", (origin, worker))
        if db.execute("SELECT hub,worker FROM owner").fetchone() != (origin, worker):
            raise ValueError("worker state belongs to a different hub or worker id")


def checked_statuses(receipts, tokens, allowed):
    if (len(receipts) != len(tokens) or {r["token"] for r in receipts} != tokens
            or any(r["status"] not in allowed for r in receipts)):
        raise ValueError("hub acknowledgment does not match the submitted batch")
    return {r["token"]: r["status"] for r in receipts}


def reconcile(hub, db, ordinal, payload, tokens, stats):
    """Check receipts before re-uploading a large batch after an interrupted connection."""
    batch = json.loads(gzip.decompress(payload))
    probes = [{k: row[k] for k in ("url", "sha", "token")} |
              {"result_sha": digest(row["result"]) if row["result"] is not None else None}
              for row in batch["items"]]
    reply = hub.call("receipts", encode({"worker": batch["worker"], "items": probes}))
    states = checked_statuses(reply, tokens, ("replayed", "stale", "conflict", "deferred", "pending"))
    if all(state == "pending" for state in states.values()):
        return False
    if "conflict" in states.values():
        raise ValueError("a different result was already committed for a spooled lease")
    pending = [item for item in batch["items"] if states[item["token"]] == "pending"]
    with db:
        db.execute("DELETE FROM outbox WHERE id=?", (ordinal,))
        db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)",
                       compressed_groups(batch["worker"], pending))
    for state in states.values():
        if state != "pending":
            stats[state] += 1
    return True


def send_pending(hub, db, stats, *, recover=False):
    while row := db.execute("SELECT id,payload,tokens FROM outbox ORDER BY id LIMIT 1").fetchone():
        ordinal, payload, expected = row
        tokens = set(json.loads(expected))
        if recover and len(payload) > 16 * 1024 and reconcile(hub, db, ordinal, payload, tokens, stats):
            continue
        try:
            receipts = hub.call("complete", payload, compressed=True)
        except SplitBatch:
            batch = json.loads(gzip.decompress(payload))
            submitted = batch["items"]
            if len(submitted) == 1 and submitted[0]["result"] is None:
                raise ValueError("hub rejected the minimum completion envelope")
            mid = (len(submitted) + 1) // 2
            subsets = [submitted[:mid], submitted[mid:]] if len(submitted) > 1 else [
                [{**submitted[0], "result": None}]]
            with db:
                db.execute("DELETE FROM outbox WHERE id=?", (ordinal,))
                for subset in subsets:
                    db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)",
                                   compressed_groups(batch["worker"], subset))
            continue
        checked_statuses(receipts, tokens, DISPOSITIONS)
        # A failure between the HTTP response and this commit replays identical
        # bytes. The hub's durable receipts recognize the same token and result.
        with db:
            db.execute("DELETE FROM outbox WHERE id=?", (ordinal,))
        for receipt in receipts:
            stats[receipt["status"]] += 1
        if any(r["status"] in ("invalid", "conflict") for r in receipts):
            raise ValueError("hub rejected a parse result; inspect hub status and parser versions")


class Claims:
    """Keep a pull identity across transport failures, including missing-body repairs."""
    def __init__(self, args, hub, keeper, cache, stats):
        self.worker = args.worker_id
        self.hub = hub
        self.keeper = keeper
        self.cache = cache
        self.stats = stats
        self.mode = getattr(args, "body_mode", "auto")
        self.codec = getattr(args, "codec", "auto")
        self.use_pack = cache is not None
        self.offer_hints = True
        self.inline_pulls = 0
        self.pull_id = uuid.uuid4().hex

    def pull(self, count, max_bytes, active=()):
        request = encode({"worker": self.worker, "count": count, "max_bytes": max_bytes, "pull_id": self.pull_id})
        received = None
        if self.use_pack:
            local = self.mode == "manifest" or (self.mode == "auto" and not self.inline_pulls
                                                and self.cache.has_indexed_files())
            headers = pack_headers(request_codec(self.codec, self.hub.receive_rate), "manifest" if local else "missing")
            if self.offer_hints and (hints := self.cache.hints()):
                headers["X-Creeperman-Cache"] = optical_hints.encode_prefixes(hints)
            items, received = self.hub.call("claim", request, pack_headers=headers)
            self.use_pack = received is not None  # Older hubs select the existing JSON representation.
        else:
            items = self.hub.call("claim", request)
        if len(items) > count:
            raise ValueError("hub sent more items than requested")
        if sum(item["size"] if received is not None else item_bytes(item) for item in items) > max_bytes:
            raise ValueError("hub sent more original bytes than requested")
        self.stats["claims"] += 1
        self.stats["claim_items"] += len(items)
        self.offer_hints = bool(items)
        if items:
            self.keeper.set([*active, *(item["token"] for item in items)], self.hub.lease_seconds)
            if received is not None:
                before = self.stats["local_body_bytes"]
                items = resolve_bodies(self.hub, self.worker, items, received, self.cache, headers, self.stats)
                # If the source switched collections, avoid an extra RTT on every
                # batch. Periodically try the complete on-disk index again.
                if self.mode == "auto" and local and self.stats["local_body_bytes"] == before:
                    self.inline_pulls = 4
                elif self.inline_pulls:
                    self.inline_pulls -= 1
        self.pull_id = uuid.uuid4().hex
        return items


def item_bytes(item):
    if "body" in item:
        return len(item["body"])
    value = item["body_b64"]
    return 3 * (len(value) // 4) - int(value.endswith("=")) - int(value.endswith("=="))


def timed_serial_parse(item, stats):
    start = time.thread_time()
    result = parse_item(item)
    stats["serial_parse_cpu_seconds"] += time.thread_time() - start
    return result


class WorkerHeartbeat:
    def __init__(self, path, worker, capacity, stats):
        self.path, self.worker, self.capacity, self.stats = path, worker, capacity, stats
        self.due = 0
        self.completed = 0
        self.last_progress = None

    def __call__(self, state, *, inflight=0, force=False):
        if self.path is None:
            return
        now = time.time()
        completed = sum(self.stats[key] for key in ("committed", "replayed"))
        if completed != self.completed:
            self.completed = completed
            self.last_progress = datetime.fromtimestamp(now, timezone.utc).isoformat()
        if not force and now < self.due:
            return
        self.due = now + 1
        payload = {"schema": "optical-consumer-heartbeat-v1", "pid": os.getpid(), "worker": self.worker,
                   "state": state, "work_active": state == "processing" and inflight > 0,
                   "inflight_items": inflight, "updated_utc": datetime.fromtimestamp(now, timezone.utc).isoformat(),
                   "last_progress_utc": self.last_progress, "capacity": self.capacity, "counters": dict(self.stats)}
        # Status readers can temporarily deny replacement on Windows. Reuse the
        # atomic writer's retry path instead of aborting a live consumer.
        from .optical_watch import publish
        publish(self.path, payload)


def stream_claims(items, executor, slots, args, claims, db, stats, batch_limit):
    """Publish completed leases while slower parses run and reuse the freed capacity."""
    pending = {}
    ready = []
    first_ready = None
    retry = None
    next_pull = time.monotonic()
    window_items = max(slots, batch_limit)
    peer_limit = getattr(args, "_hub_inflight_items", None)
    if peer_limit is not None:
        window_items = min(window_items, peer_limit)
    window_bytes = getattr(args, "max_inflight_bytes", None) or args.max_bytes
    heartbeat = getattr(args, "_heartbeat", lambda *a, **k: None)

    def submit(batch):
        for item in batch:
            if slots == 1:
                future = executor.submit(timed_serial_parse, item, stats)
            else:
                future = executor.submit(parse_item, item)
            pending[future] = item["token"], item_bytes(item)

    submit(items)
    items.clear()
    try:
        while pending:
            can_refill = (retry is None and len(pending) < window_items
                          and sum(size for _, size in pending.values()) < window_bytes
                          and not (args.stop_file and args.stop_file.exists()))
            now = time.monotonic()
            deadlines = []
            if can_refill and not ready:
                deadlines.append(next_pull)
            if ready:
                deadlines.append(first_ready + COMPLETION_WINDOW)
            timeout = min(1, max(0, min(deadlines) - now)) if deadlines else 1
            heartbeat("processing", inflight=len(pending))
            done, _ = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
            for future in done:
                del pending[future]
                ready.append(future.result())
            now = time.monotonic()
            if ready and first_ready is None:
                first_ready = now
            if ready and (not pending or now - first_ready >= COMPLETION_WINDOW):
                with db:
                    db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)",
                                   compressed_groups(args.worker_id, ready))
                ready.clear()
                first_ready = None
                if retry is None:
                    try:
                        send_pending(claims.hub, db, stats)
                    except RetryLater as exc:
                        # Finish and spool the rest of this grant before retrying.
                        retry = exc
                claims.keeper.set((token for token, _ in pending.values()), claims.hub.lease_seconds)
            if can_refill and pending and not ready and retry is None and now >= next_pull:
                remaining = min(args.max_bytes, window_bytes - sum(size for _, size in pending.values()))
                refilled = False
                if remaining > 0:
                    try:
                        incoming = claims.pull(min(batch_limit, window_items - len(pending)), remaining,
                                               (token for token, _ in pending.values()))
                        submit(incoming)
                        refilled = bool(incoming)
                    except RetryLater as exc:
                        retry = exc
                next_pull = time.monotonic() + (0 if refilled else min(args.idle_seconds, 1.0))
        if retry is not None:
            raise retry
    finally:
        for future in pending:
            future.cancel()
        claims.keeper.set(())


def work(args):
    capacity = parser_capacity(args.slots)
    slots = capacity["parser_slots"]
    if args.batch is None:
        args.batch = min(32, max(1, slots))
    if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.worker_id)
            or not 1 <= args.batch <= 32
            or not 1 <= args.max_bytes <= 8 * 1024**2 or not 0.1 <= args.idle_seconds <= 120):
        raise ValueError("invalid worker id, slots, batch, byte limit or idle interval")
    memory = capacity["available_memory_bytes"]
    if getattr(args, "max_inflight_bytes", None) is None:
        args.max_inflight_bytes = max(args.max_bytes, min(args.max_bytes * max(slots, args.batch),
                                    memory // 8 if memory else args.max_bytes * max(slots, args.batch)))
    if type(args.max_inflight_bytes) is not int or args.max_inflight_bytes < args.max_bytes:
        raise ValueError("max_inflight_bytes must hold at least one max-bytes claim")
    use_pack = getattr(args, "wire", "auto") != "legacy"
    cache_mib = getattr(args, "cache_mib", 64)
    if not 0 <= cache_mib <= 1024 * 1024:
        raise ValueError("invalid worker cache size")
    token = load_token(args.token_file)
    stats = dict.fromkeys((*DISPOSITIONS, "claims", "claim_items", "upload_bytes", "download_bytes", "retries",
                           "local_body_bytes", "transferred_body_bytes", "serial_parse_cpu_seconds"), 0)
    capacity.update(claim_items=args.batch, claim_bytes=args.max_bytes, max_inflight_bytes=args.max_inflight_bytes)
    heartbeat = WorkerHeartbeat(getattr(args, "heartbeat", None), args.worker_id, capacity, stats)
    args._heartbeat = heartbeat
    hub = Hub(args.hub, token, stats)
    args.state.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    heartbeat("starting", force=True)
    with ExitStack() as stack:
        stack.callback(hub.close)
        stack.enter_context(collector_lock(args.state / "worker"))
        db = stack.enter_context(closing(sqlite3.connect(args.state / "pending.sqlite")))
        bind_spool(db, hub.origin, args.worker_id)
        cache = stack.enter_context(WorkerCache(args.state, cache_mib * 1024 ** 2)) if use_pack else None
        serial = stack.enter_context(ThreadPoolExecutor(1, thread_name_prefix="optical-parse"))
        pool = None
        keeper = LeaseKeeper(hub.origin, token, args.worker_id, stats)
        stack.callback(keeper.close)
        claims = Claims(args, hub, keeper, cache, stats)
        batch_limit = args.batch
        errors = 0
        recovery = True
        idle_delay = min(0.25, args.idle_seconds)
        while not (args.stop_file and args.stop_file.exists()):
            try:
                heartbeat("connecting")
                if recovery:
                    limits = hub.capabilities()
                    args._hub_inflight_items = limits.get("worker_inflight_items", 32)
                    batch_limit = min(batch_limit, limits.get("max_claim_items", 32))
                    args.batch = min(args.batch, limits.get("max_claim_items", 32))
                    args.max_bytes = min(args.max_bytes, limits.get("max_claim_bytes", 8 * 1024**2))
                    capacity["hub_inflight_items"] = args._hub_inflight_items
                    capacity.update(claim_items=args.batch, claim_bytes=args.max_bytes)
                send_pending(hub, db, stats, recover=recovery)
                recovery = False
                since = time.monotonic()
                prior_count = stats["claim_items"]
                items = claims.pull(batch_limit, args.max_bytes)
                if items:
                    # Spawning several Windows-compatible processes for a short
                    # burst costs more than parsing it. Observe useful parse CPU
                    # (excluding network, SQLite and idle time) before scaling.
                    parallel = slots > 1 and (args.slots is not None or
                               stats["serial_parse_cpu_seconds"] >= 1 and len(items) > 1)
                    if parallel and pool is None:
                        pool = stack.enter_context(ProcessPoolExecutor(slots, mp_context=multiprocessing.get_context("spawn")))
                    stream_claims(items, pool if parallel else serial, slots if parallel else 1,
                                  args, claims, db, stats, batch_limit)
                    elapsed = max(0.001, time.monotonic() - since)
                    count = stats["claim_items"] - prior_count
                    batch_limit = max(1, min(args.batch, int(count * hub.lease_seconds / (2 * elapsed))))
                    errors = 0
                    idle_delay = min(0.25, args.idle_seconds)
                    continue
                if stats["claim_items"] != prior_count:
                    # The hub granted work but all missing-body leases expired
                    # during repair. A fresh pull can still find other work.
                    keeper.set(())
                    continue
                if args.drain:
                    break
                heartbeat("waiting_for_tasks", force=True)
                delay = idle_delay
                idle_delay = min(args.idle_seconds, idle_delay * 2)
                errors = 0
            except RetryLater as exc:
                keeper.set(())
                recovery = True
                errors += 1
                stats["retries"] += 1
                heartbeat("hub_unavailable", force=True)
                if errors == 1:
                    print(f"Hub unavailable; will retry: {exc}", file=sys.stderr, flush=True)
                delay = min(60, 2 ** min(errors - 1, 6))
            deadline = time.monotonic() + random.uniform(0.8, 1.2) * delay
            while (left := deadline - time.monotonic()) > 0:
                if args.stop_file and args.stop_file.exists():
                    break
                heartbeat("hub_unavailable" if recovery else "waiting_for_tasks")
                time.sleep(min(left, 0.5))
    heartbeat("stopped", force=True)
    return {**stats, "worker": args.worker_id, "capacity": capacity, "wall_seconds": time.monotonic() - start}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hub", required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--wire", choices=("auto", "legacy"), default="auto")
    parser.add_argument("--codec", choices=("gzip", "zstd", "zstd-dense", "auto"), default="auto")
    parser.add_argument("--body-mode", choices=("auto", "inline", "manifest"), default="auto",
                        help="auto checks indexed local files and sends missing bodies inline on cold sources")
    parser.add_argument("--cache-mib", type=int, default=64, help="quota for copies; indexed originals stay in place")
    parser.add_argument("--slots", type=int, help="parser processes (default: effective CPU allocation; processes warm up for sustained parsing)")
    parser.add_argument("--batch", type=int, help="items in one HTTP claim, 1..32 (independent of the total parser window)")
    parser.add_argument("--max-bytes", type=int, default=8 * 1024**2)
    parser.add_argument("--max-inflight-bytes", type=int, help="total retained input bytes across concurrent claims (default: CPU window bounded by available memory)")
    parser.add_argument("--idle-seconds", type=float, default=3, help="maximum idle poll interval before jitter")
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--heartbeat", type=Path)
    parser.add_argument("--drain", action="store_true", help="exit after the first empty claim")
    print(json.dumps(work(parser.parse_args(argv))), flush=True)


if __name__ == "__main__":
    main()
