"""Pull leased, retained optical originals from one hub and return their parsed contents."""
import argparse
import base64
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack, closing
import gzip
import http.client
import ipaddress
import json
import multiprocessing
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

CHUNK_TARGET = 2 * 1024 ** 2
DISPOSITIONS = ("committed", "replayed", "stale", "conflict", "invalid", "deferred")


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
        self.origin = f"{p.scheme}://{p.netloc.lower()}"
        cls = http.client.HTTPSConnection if p.scheme == "https" else http.client.HTTPConnection
        self.conn = cls(p.hostname, p.port, timeout=30)
        self.token = token
        self.stats = stats

    def close(self):
        self.conn.close()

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
            raw = resp.read(WIRE_LIMIT + 1)
            self.stats["download_bytes"] += len(raw)
            self.last_read = time.monotonic()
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
    """Renew long-running parses on a separate connection until the first submission attempt."""
    def __init__(self, origin, token, worker, stats):
        self.hub = Hub(origin, token, stats)
        self.worker = worker
        self.changed = threading.Condition()
        self.tokens = ()
        self.closed = False
        self.thread = threading.Thread(target=self._run, daemon=True, name="optical-lease-renewal")
        self.thread.start()

    def set(self, tokens, ttl=120):
        with self.changed:
            self.tokens = tuple(tokens)
            self.interval = max(1, ttl / 3)
            self.next_due = time.monotonic() + self.interval
            # A wedged parser must eventually give another node a turn.
            self.cutoff = time.monotonic() + max(300, ttl * 8)
            self.changed.notify()

    def _run(self):
        try:
            while True:
                with self.changed:
                    self.changed.wait_for(lambda: self.closed or self.tokens)
                    if self.closed:
                        return
                    now = time.monotonic()
                    if now >= self.cutoff:
                        self.tokens = ()
                        continue
                    if now < self.next_due:
                        self.changed.wait(self.next_due - now)
                        continue
                    tokens = self.tokens
                    self.next_due = now + self.interval
                try:
                    self.hub.call("renew", encode({"worker": self.worker, "tokens": tokens}))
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
        if parts and size + len(part) + 1 > CHUNK_TARGET:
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


def work(args):
    if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.worker_id)
            or not 1 <= args.slots <= 32 or not 1 <= args.batch <= 32
            or not 1 <= args.max_bytes <= 8 * 1024**2 or not 0.1 <= args.idle_seconds <= 120):
        raise ValueError("invalid worker id, slots, batch, byte limit or idle interval")
    use_pack = getattr(args, "wire", "auto") != "legacy"
    mode = getattr(args, "body_mode", "inline")
    codec = getattr(args, "codec", "gzip")
    cache_mib = getattr(args, "cache_mib", 64)
    if not 0 <= cache_mib <= 1024 * 1024:
        raise ValueError("invalid worker cache size")
    packed = pack_headers(codec, "manifest" if mode == "manifest" else "missing") if use_pack else None
    token = load_token(args.token_file)
    stats = dict.fromkeys((*DISPOSITIONS, "claims", "claim_items", "upload_bytes", "download_bytes", "retries",
                           "local_body_bytes", "transferred_body_bytes"), 0)
    hub = Hub(args.hub, token, stats)
    args.state.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    with ExitStack() as stack:
        stack.callback(hub.close)
        stack.enter_context(collector_lock(args.state / "worker"))
        db = stack.enter_context(closing(sqlite3.connect(args.state / "pending.sqlite")))
        bind_spool(db, hub.origin, args.worker_id)
        cache = stack.enter_context(WorkerCache(args.state, cache_mib * 1024 ** 2)) if use_pack else None
        offer_hints = True
        pool = None
        if args.slots > 1:
            pool = stack.enter_context(ProcessPoolExecutor(args.slots, mp_context=multiprocessing.get_context("spawn")))
        keeper = LeaseKeeper(hub.origin, token, args.worker_id, stats)
        stack.callback(keeper.close)
        batch_limit = args.batch
        pull_id = uuid.uuid4().hex
        errors = 0
        recovery = True
        while not (args.stop_file and args.stop_file.exists()):
            try:
                send_pending(hub, db, stats, recover=recovery)
                recovery = False
                request = encode({"worker": args.worker_id, "count": batch_limit, "max_bytes": args.max_bytes,
                                  "pull_id": pull_id})
                since = time.monotonic()
                received = None
                if use_pack:
                    # Suppress repeated full inventory headers while an idle fleet polls.
                    # Manifest mode still checks the full local index after an empty poll.
                    headers = dict(packed)
                    if offer_hints and (hints := cache.hints()):
                        headers["X-Creeperman-Cache"] = optical_hints.encode_prefixes(hints)
                    items, received = hub.call("claim", request, pack_headers=headers)
                    use_pack = received is not None  # An older hub selected JSON.
                else:
                    items = hub.call("claim", request)
                offer_hints = bool(items)
                if not items:
                    pull_id = uuid.uuid4().hex
                stats["claims"] += 1
                stats["claim_items"] += len(items)
                if len(items) > batch_limit:
                    raise ValueError("hub sent more items than requested")
                if items:
                    keeper.set((item["token"] for item in items), hub.lease_seconds)
                    try:
                        claimed_count = len(items)
                        if received is not None:
                            items = resolve_bodies(hub, args.worker_id, items, received, cache, packed, stats)
                        # A lost repair response replays the same still-live pull.
                        pull_id = uuid.uuid4().hex
                        if not items:
                            continue
                        reports = pool.map(parse_item, items) if pool and len(items) > 1 else map(parse_item, items)
                        with db:
                            db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)",
                                           compressed_groups(args.worker_id, reports))
                        send_pending(hub, db, stats)
                    finally:
                        keeper.set(())
                    # Let faster nodes pull more often. Slow hardware or a slow link
                    # shrinks its next claim to roughly half a lease worth of work.
                    elapsed = max(0.001, time.monotonic() - since)
                    batch_limit = max(1, min(args.batch, int(claimed_count * hub.lease_seconds / (2 * elapsed))))
                    errors = 0
                    continue
                if args.drain:
                    break
                delay = args.idle_seconds
                errors = 0
            except RetryLater as exc:
                recovery = True
                errors += 1
                stats["retries"] += 1
                if errors == 1:
                    print(f"Hub unavailable; will retry: {exc}", file=sys.stderr, flush=True)
                delay = min(60, 2 ** min(errors - 1, 6))
            deadline = time.monotonic() + random.uniform(0.8, 1.2) * delay
            while (left := deadline - time.monotonic()) > 0:
                if args.stop_file and args.stop_file.exists():
                    break
                time.sleep(min(left, 0.5) if args.stop_file else left)
    return {**stats, "worker": args.worker_id, "wall_seconds": time.monotonic() - start}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hub", required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--wire", choices=("auto", "legacy"), default="auto")
    parser.add_argument("--codec", choices=("gzip", "zstd", "zstd-dense", "auto"), default="gzip")
    parser.add_argument("--body-mode", choices=("inline", "manifest"), default="inline",
                        help="offer recent digests inline, or check every leased original locally before fetching misses")
    parser.add_argument("--cache-mib", type=int, default=64, help="quota for copies; indexed originals stay in place")
    parser.add_argument("--slots", type=int, default=1)
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--max-bytes", type=int, default=8 * 1024**2)
    parser.add_argument("--idle-seconds", type=float, default=3)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--drain", action="store_true", help="exit after the first empty claim")
    print(json.dumps(work(parser.parse_args(argv))), flush=True)


if __name__ == "__main__":
    main()
