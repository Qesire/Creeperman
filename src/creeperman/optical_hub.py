"""Serve bounded leases for retained optical originals through a loopback HTTP listener."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import threading
import time
import zlib

from . import optical_catalog, optical_hints, optical_leases, optical_pack
from .source_frontier import Frontier

MAX_ENTITY = 24 * 1024 * 1024
TOKEN_ENV = "CREEPERMAN_WORKER_TOKEN"
POST_LIMITS = {"claim": 8192, "bodies": 192 * 1024, "renew": 8192,
               "receipts": 192 * 1024, "complete": MAX_ENTITY}


def validate_token(value):
    if not isinstance(value, str) or not 32 <= len(value) <= 256 or any(not 33 <= ord(c) <= 126 for c in value):
        raise ValueError("set a 32 to 256 character printable ASCII bearer token without whitespace")
    return value


def load_token(path=None):
    if path is None:
        return validate_token(os.environ.get(TOKEN_ENV))
    with Path(path).open("rb") as source:
        value = source.read(260)
    return validate_token(value.decode("ascii").rstrip("\r\n") if len(value) < 260 else None)


class EntityTooLarge(ValueError):
    pass


def decode_entity(raw, encoding, *, limit=MAX_ENTITY):
    if len(raw) > limit:
        raise EntityTooLarge("HTTP entity exceeds byte limit")
    if encoding == "gzip":
        try:
            inflater = zlib.decompressobj(zlib.MAX_WBITS | 16)
            raw = inflater.decompress(raw, limit + 1)
        except zlib.error as exc:
            raise ValueError("invalid gzip entity") from exc
        if len(raw) > limit or inflater.unconsumed_tail:
            raise EntityTooLarge("decoded entity exceeds byte limit")
        if not inflater.eof or inflater.unused_data:
            raise ValueError("expected one complete gzip member")
    elif encoding not in ("", "identity"):
        raise ValueError("unsupported content encoding")
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeError, RecursionError) as exc:
        raise ValueError("invalid JSON entity") from exc


def encode_entity(data, compress=False):
    raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(raw) > MAX_ENTITY:
        raise EntityTooLarge("JSON entity exceeds byte limit")
    if compress and len(raw) >= 512:
        packed = gzip.compress(raw, compresslevel=1, mtime=0)
        if len(packed) < len(raw):
            return packed, "gzip"
    return raw, "identity"


def _preferences(header):
    prefs = {}
    for entry in header.lower().split(","):
        token, *params = entry.strip().split(";")
        if not token:
            continue
        quality = 1.0
        for p in params:
            key, sep, value = p.strip().partition("=")
            if sep and key == "q":
                try:
                    quality = float(value)
                except ValueError:
                    quality = 0
        prefs[token.strip()] = quality if 0 <= quality <= 1 else 0
    return prefs


class _Hub(ThreadingHTTPServer):
    # A persistent SQLite connection stays inside its owner thread. Compression,
    # network reads and network writes happen outside the SQLite request queue.
    daemon_threads = False

    def __init__(self, address, db, token, lease_seconds, concurrency, roots, min_bytes, replica_inbox, replica_store):
        self.bearer = ("Bearer " + token).encode("ascii")
        self.lease_seconds = lease_seconds
        self.max_concurrency = concurrency
        self.started = time.time()
        self.roots = roots
        self.min_bytes = min_bytes
        self.replica_store = Path(replica_store) if replica_store else Path(db).parent / "store"
        self.replica_rebuild = threading.BoundedSemaphore(1)
        self.replica_inbox = None if replica_inbox is None else Path(replica_inbox).resolve()
        if self.replica_inbox is not None:
            self.replica_inbox.mkdir(parents=True, exist_ok=True)
        self.connections = threading.BoundedSemaphore(concurrency + 4)
        self.batches = threading.BoundedSemaphore(concurrency)
        self.replica_wake = None
        self.replica_consumer = None
        self.stats_lock = threading.Lock()
        routes = [*POST_LIMITS, "replica_head", "replica_put"] if self.replica_inbox is not None else POST_LIMITS
        self.stats = {route: dict(requests=0, request_bytes=0, response_bytes=0) for route in routes}
        self.address_family = socket.AF_INET6 if ":" in address[0] else socket.AF_INET
        self.database = ThreadPoolExecutor(max_workers=1, thread_name_prefix="optical-sqlite")
        self.frontier = None
        try:
            self.database.submit(self._open_frontier, db).result()
            super().__init__(address, _Handler)
        except BaseException:
            self._close_database()
            raise

    def _open_frontier(self, path):
        self.frontier = Frontier(path)
        optical_catalog.initialize(self.frontier)
        optical_leases.initialize(self.frontier)

    def _close_database(self):
        if self.frontier is not None:
            self.database.submit(self.frontier.close).result()
            self.frontier = None
        self.database.shutdown()

    def server_close(self):
        super().server_close()
        self._close_database()

    def process_request(self, request, client_address):
        # Bound slow clients before creating a handler thread or buffering a body.
        request.settimeout(20)
        if not self.connections.acquire(blocking=False):
            try:
                request.settimeout(0.1)
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()

    def query(self, function, *args, **kwargs):
        return self.database.submit(function, self.frontier, *args, **kwargs).result()

    def transport_stats(self):
        with self.stats_lock:
            return {name: dict(counts) for name, counts in self.stats.items()}

    def activity(self):
        def snapshot(frontier):
            return optical_leases.status(frontier), optical_leases.worker_status(frontier)
        queue, workers = self.query(snapshot)
        commits = [row["last_commit_utc"] for row in workers if row["last_commit_utc"] is not None]
        return {**queue, "workers": workers, "scheduler": "optical-sqlite-leases",
                "work_active": queue["leased"] > 0,
                "operational_state": "leased_work" if queue["leased"] else
                    "awaiting_workers" if queue["claimable"] else "queue_empty",
                "last_committed_utc": max(commits) if commits else None,
                "limits": {"max_claim_items": optical_leases.MAX_ITEMS,
                           "max_claim_bytes": optical_leases.MAX_CLAIM_BYTES,
                           "max_entity_bytes": MAX_ENTITY, "worker_inflight_items": None,
                           "concurrent_batches": self.max_concurrency},
                "transport": self.transport_stats()}

    def count(self, route, received, sent):
        with self.stats_lock:
            counts = self.stats[route]
            counts["requests"] += 1
            counts["request_bytes"] += received
            counts["response_bytes"] += sent


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def handle_one_request(self):
        # A pooled connection can carry another microbatch immediately. A worker
        # which goes idle cannot occupy one of the bounded sockets for a full lease.
        self.connection.settimeout(2)
        super().handle_one_request()

    def log_message(self, format, *args):
        # Progress and transport counts are returned by the authenticated status
        # endpoint. Per-poll stderr logging is expensive on Windows nodes.
        pass

    def _send(self, status, value, *, retire=False):
        accepts = self.headers.get("Accept-Encoding", "").lower().replace(" ", "").split(",")
        body, encoding = encode_entity(value, "gzip" in accepts)
        return self._write(status, body, encoding, "application/json; charset=utf-8", retire)

    def _write(self, status, body, encoding, media_type, retire=False):
        self.send_response(status)
        self.send_header("Content-Type", media_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if encoding != "identity":
            self.send_header("Content-Encoding", encoding)
        if status == 503:
            self.send_header("Retry-After", "1")
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        if status >= 400 or retire:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        if self.command == "HEAD":
            return 0
        self.wfile.write(body)
        return len(body)

    def _packed(self):
        media = _preferences(",".join(self.headers.get_all("Accept", [])))
        return media.get(optical_pack.MEDIA_TYPE, 0) > 0

    def _pack_response(self, items, bodies):
        enc = _preferences(",".join(self.headers.get_all("Accept-Encoding", [])))
        def preference(codec):
            return enc.get(codec, enc.get("*", 0))
        codec = max(optical_pack.available_codecs(), key=preference)
        if preference(codec) == 0:
            codec = "identity"
        if codec == "zstd" and self.headers.get_all("X-Creeperman-Zstd-Level", []) == ["9"]:
            codec = "zstd-dense"
        body, encoding = optical_pack.encode_pack(items, bodies, self.server.lease_seconds, codec)
        return self._write(200, body, encoding, optical_pack.MEDIA_TYPE, retire=not items)

    def _cache_hints(self):
        values = self.headers.get_all("X-Creeperman-Have", [])
        if len(values) > 1 or values and len(values[0]) > 64 * 65:
            raise ValueError("cache hint exceeds limit")
        have = [s.strip() for s in values[0].split(",")] if values and values[0] else []
        compact = self.headers.get_all("X-Creeperman-Cache", [])
        if len(compact) > 1 or (values and compact):
            raise ValueError("ambiguous cache hint headers")
        prefixes = optical_hints.decode_prefixes(compact[0]) if compact else ()
        modes = self.headers.get_all("X-Creeperman-Body-Mode", ["missing"])
        if len(modes) != 1 or modes[0] not in ("missing", "manifest"):
            raise ValueError("unknown source body mode")
        return have, prefixes, modes[0] == "manifest"

    def _authorized(self):
        headers = self.headers.get_all("Authorization", [])
        if len(headers) == 1 and secrets.compare_digest(headers[0].encode("latin1"), self.server.bearer):
            return True
        self._send(401, {"error": "bearer credential required"})
        return False

    def do_HEAD(self):
        self._replica_packet()

    def do_PUT(self):
        self._replica_packet()

    def _replica_packet(self):
        if not self._authorized():
            return
        directory = self.server.replica_inbox
        if directory is None:
            self._send(404, {"error": "replica inbox disabled"})
            return
        from . import replica_inbox, replica_reference
        from .store import Store
        route = replica_inbox.ROUTE.fullmatch(self.path)
        if not route:
            self._send(404, {"error": "unknown packet route"})
            return
        reference = self.command == "PUT" and self.headers.get_content_type() == replica_reference.MEDIA_TYPE
        capacity = self.server.replica_rebuild if reference else self.server.batches
        if not capacity.acquire(blocking=False):
            # An occupied reconstruction slot lets the worker send the complete packet.
            self._send(412 if reference else 503, {"error": "hub is processing its maximum number of batches"})
            return
        digest = route[1]
        has_source = False
        try:
            lengths = self.headers.get_all("Content-Length", [])
            if self.headers.get_all("Transfer-Encoding"):
                self._send(400, {"error": "packet requires a fixed length"})
                return
            if self.command == "HEAD":
                if lengths not in ([], ["0"]):
                    self._send(400, {"error": "HEAD accepts no request body"})
                    return
                status = 200 if replica_inbox.retained(directory, digest) else 404
                length = 0
                if status == 404:
                    hint = self.headers.get(replica_reference.SOURCE_HEADER)
                    has_source = replica_reference.has_source(self.server.replica_store, hint)
            else:
                if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                        or len(lengths[0]) > 12):
                    self._send(411, {"error": "supply one decimal packet length"})
                    return
                length = int(lengths[0])
                limit = replica_reference.MAX_RECIPE if reference else replica_inbox.packet_limit()
                if not 1 <= length <= limit:
                    self._send(413, {"error": "invalid packet length"})
                    return
                self.connection.settimeout(30)
                body, size = self.rfile, length
                if reference:
                    recipe = self.rfile.read(length)
                    if len(recipe) != length:
                        raise ValueError("truncated original reference")
                    try:
                        if not (self.server.replica_store / "objects").is_dir():
                            raise ValueError("original store unavailable")
                        body, size = replica_reference.materialize(Store(str(self.server.replica_store)), recipe, digest)
                    except (OSError, ValueError, TypeError, KeyError, RecursionError, sqlite3.Error):
                        self._send(412, {"error": "send the complete packet"})
                        return
                status = 201 if replica_inbox.receive(directory, digest, body, size) else 200
                if status == 201 and self.server.replica_wake is not None:
                    self.server.replica_wake.published(digest)
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.send_header("X-Creeperman-Replica", "1")
            if has_source:
                self.send_header(replica_reference.SOURCE_HEADER, "1")
            if status != 404:
                self.send_header("ETag", '"' + digest + '"')
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.server.count("replica_" + self.command.lower(), length, 0)
        except replica_inbox.CorruptPacket:
            self._send(409, {"error": "retained packet fails verification"})
        except ValueError:
            self._send(422, {"error": "incomplete packet or incorrect digest"})
        except OSError:
            self._send(503, {"error": "unable to retain packet"})
        finally:
            capacity.release()

    def do_GET(self):
        if not self._authorized():
            return
        if self.path != "/v1/status":
            self._send(404, {"error": "unknown route"})
            return
        if self.headers.get("Transfer-Encoding") or self.headers.get("Content-Length", "0") != "0":
            self._send(400, {"error": "status accepts no request body"})
            return
        try:
            current = self.server.activity()
            if self.server.replica_consumer is not None:
                current["replica_consumer"] = self.server.replica_consumer
            self._send(200, current)
        except sqlite3.OperationalError:
            self._send(503, {"error": "optical database unavailable"})

    def do_POST(self):
        if not self._authorized():
            return
        route = self.path.removeprefix("/v1/")
        if not self.path.startswith("/v1/") or route not in POST_LIMITS:
            self._send(404, {"error": "unknown route"})
            return
        if route in ("renew", "receipts"):
            self._post(route)
            return
        if not self.server.batches.acquire(blocking=False):
            self._send(503, {"error": "hub is processing its maximum number of batches"})
            return
        try:
            self._post(route)
        finally:
            self.server.batches.release()

    def _post(self, route):
        self.connection.settimeout(20)
        length_headers = self.headers.get_all("Content-Length", [])
        if (len(length_headers) != 1 or not length_headers[0].isascii() or not length_headers[0].isdecimal()
                or len(length_headers[0]) > 15 or self.headers.get("Transfer-Encoding") is not None):
            self._send(400, {"error": "supply one numeric Content-Length and no Transfer-Encoding"})
            return
        length = int(length_headers[0])
        if length > POST_LIMITS[route]:
            self._send(413, {"error": "request exceeds byte limit"})
            return
        if self.headers.get_content_type() != "application/json":
            self._send(415, {"error": "expected application/json"})
            return
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError("incomplete request")
            data = decode_entity(raw, self.headers.get("Content-Encoding", "identity").lower(),
                                 limit=POST_LIMITS[route])
            if not isinstance(data, dict):
                raise ValueError("expected a JSON object")
            if route == "claim":
                if set(data) - {"pull_id"} != {"worker", "count", "max_bytes"}:
                    raise ValueError("expected worker, count, max_bytes and optional pull_id")
                options = dict(limit=data["count"], max_bytes=data["max_bytes"],
                               lease_seconds=self.server.lease_seconds, roots=self.server.roots,
                               pull_id=data.get("pull_id"), min_bytes=self.server.min_bytes)
                if self._packed():
                    have, prefixes, manifest_only = self._cache_hints()
                    items, bodies = self.server.query(optical_leases.packed_claim, data["worker"],
                                                      have=have, prefixes=prefixes, manifest_only=manifest_only, **options)
                    sent = self._pack_response(items, bodies)
                    self.server.count(route, length, sent)
                    return
                claimed = self.server.query(optical_leases.claim, data["worker"], **options)
                for item in claimed:
                    item["body_b64"] = base64.b64encode(item.pop("body")).decode("ascii")
                response = {"items": claimed, "lease_seconds": self.server.lease_seconds}
            elif route == "bodies":
                if not self._packed():
                    self._send(406, {"error": "request the optical pack media type"})
                    return
                if set(data) != {"worker", "items"}:
                    raise ValueError("expected worker and items")
                items, bodies = self.server.query(optical_leases.missing_bodies, data["worker"], data["items"],
                                                  roots=self.server.roots)
                sent = self._pack_response(items, bodies)
                self.server.count(route, length, sent)
                return
            elif route == "renew":
                if set(data) != {"worker", "tokens"}:
                    raise ValueError("expected worker and tokens")
                rows = self.server.query(optical_leases.renew, data["worker"], data["tokens"],
                                         lease_seconds=self.server.lease_seconds)
                response = {"items": rows, "lease_seconds": self.server.lease_seconds}
            else:
                if set(data) != {"worker", "items"}:
                    raise ValueError("expected worker and items")
                fn = optical_leases.lookup_receipts if route == "receipts" else optical_leases.complete
                items = self.server.query(fn, data["worker"], data["items"])
                response = {"items": items}
            # Waiting workers and low-frequency heartbeats free their socket now.
            retire = route == "renew" or route == "claim" and not response["items"]
            sent = self._send(200, response, retire=retire)
            self.server.count(route, length, sent)
        except EntityTooLarge:
            self._send(413, {"error": "decoded entity exceeds byte limit"})
        except (ValueError, TypeError, KeyError, RecursionError):
            self._send(400, {"error": "invalid request fields or encoding"})
        except sqlite3.OperationalError:
            self._send(503, {"error": "optical database unavailable"})


def open_server(db, token, *, host="127.0.0.1", port=8787, lease_seconds=120, concurrency=None, roots=None, min_bytes=0, replica_inbox=None, replica_store=None):
    if not ipaddress.ip_address(host).is_loopback:
        raise ValueError("bind to loopback and expose the service with Tailscale Serve")
    if concurrency is None:
        from .runtime_resources import available_memory, cpu_capacity
        concurrency = 2 * cpu_capacity()
        memory = available_memory()
        if memory is not None:
            concurrency = min(concurrency, max(1, memory // (4 * MAX_ENTITY)))
    if (type(lease_seconds) is not int or not 5 <= lease_seconds <= 3600
            or type(concurrency) is not int or concurrency < 1):
        raise ValueError("lease_seconds must be 5..3600 and concurrency a positive integer or null")
    if type(min_bytes) is not int or not 0 <= min_bytes <= optical_leases.MAX_CLAIM_BYTES:
        raise ValueError("min_bytes must be 0..8 MiB")
    return _Hub((host, port), db, validate_token(token), lease_seconds, concurrency, roots, min_bytes, replica_inbox, replica_store)


def admission_config(args):
    if (args.replica_config or args.replica_out) and (not args.replica_inbox or args.receive_only):
        raise ValueError("replica configuration and output require an active inbox consumer")
    if args.replica_inbox is None or args.receive_only:
        return None
    path = args.replica_config or args.db.parent / "node.json"
    if not args.replica_config and not path.is_file():
        if args.replica_out:
            raise ValueError("specify --replica-config for this review output")
        return None
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(config, dict) or not {"state", "baseline", "audit", "model", "reviewed_pointer"} <= config.keys():
        raise ValueError(f"incomplete local node configuration: {path}")
    return config


@contextmanager
def consume_inbox(server, config, out=None):
    if config is None:
        yield
        return
    from .replica_stream import InboxWake, hub
    stop, wake = threading.Event(), InboxWake()
    server.replica_wake = wake
    def progress(report):
        server.replica_consumer = {"state": "running", **report}

    def consume():
        delay = 1
        while not stop.is_set():
            server.replica_consumer = {"state": "running"}
            try:
                hub(server.replica_inbox, config, out=out, stop=stop, wake=wake, progress=progress)
                break
            except Exception as exc:
                server.replica_consumer = {"state": "retrying", "error": str(exc), "retry_seconds": delay}
                stop.wait(delay)
                delay = min(60, delay * 2)
    thread = threading.Thread(target=consume, name="replica-inbox-consumer")
    thread.start()
    try:
        yield
    finally:
        stop.set()
        wake.set()
        thread.join()
        server.replica_wake = None


@contextmanager
def lifecycle(server, heartbeat=None, stop_file=None):
    """Report listener readiness separately from useful work and drain on stop."""
    if heartbeat is None and stop_file is None:
        yield
        return
    from .optical_watch import publish, stamp
    done = threading.Event()
    serving = threading.Event()
    def report(state):
        if heartbeat is not None:
            activity = server.activity()
            publish(heartbeat, {"pid": os.getpid(), "state": state, "heartbeat_utc": stamp(),
                                "listening": list(server.server_address[:2]),
                                "work_active": state == "ready" and activity["work_active"],
                                "scheduler": "optical-sqlite-leases", "activity": activity})
    report("ready")
    def monitor():
        serving.wait()
        while not done.wait(1):
            if stop_file is not None and stop_file.exists():
                server.shutdown()
                return
            try:
                report("ready")
            except (OSError, sqlite3.Error):
                # An unreadable heartbeat cannot be treated as continuing work.
                # The next successful write reports the current database state.
                continue
    thread = threading.Thread(target=monitor, name="optical-hub-lifecycle", daemon=True)
    thread.start()
    serving.set()
    try:
        yield
    finally:
        done.set()
        thread.join(timeout=2)
        report("stopped")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--replica-store", type=Path, help="original CDXJ content store (default: store beside the DB)")
    parser.add_argument("--replica-inbox", type=Path, help="retain content-addressed disk residual packets here")
    parser.add_argument("--replica-config", type=Path, help="node configuration for streaming inbox review (default: node.json beside the database)")
    parser.add_argument("--replica-out", type=Path, help="review output directory (default: node state/replica-review)")
    parser.add_argument("--receive-only", action="store_true", help="leave received replica packets for a separate admission process")
    parser.add_argument("--lease-seconds", type=int, default=120)
    parser.add_argument("--concurrency", type=int, help="simultaneous batches; default follows CPU and available memory")
    parser.add_argument("--stop-file", type=Path, help="drain this managed service when the file appears")
    parser.add_argument("--heartbeat", type=Path, help="publish listener and business activity separately")
    parser.add_argument("--config", type=Path, help="only dispatch saved tasks from these optical edition roots")
    parser.add_argument("--research-seeds", type=Path, help="include open optical inventories from the node's research assets")
    args = parser.parse_args(argv)
    admission = admission_config(args)
    roots = None
    min_bytes = 0
    if args.config:
        from .optical_watch import read_config
        config = read_config(args.config, research_seeds=args.research_seeds)
        roots = config["roots"]
        min_bytes = config["remote_min_bytes"] if config["parse_mode"] == "hybrid" else 0
    try:
        with open_server(args.db, load_token(args.token_file), host=args.host, port=args.port,
                         concurrency=args.concurrency, lease_seconds=args.lease_seconds, roots=roots,
                         min_bytes=min_bytes, replica_inbox=args.replica_inbox, replica_store=args.replica_store) as server:
            with consume_inbox(server, admission, args.replica_out):
                with lifecycle(server, args.heartbeat, args.stop_file):
                    print(json.dumps({"listening": list(server.server_address[:2]),
                                      "scheduler": "optical-sqlite-leases",
                                      "replica_consumption": admission is not None}), flush=True)
                    server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
