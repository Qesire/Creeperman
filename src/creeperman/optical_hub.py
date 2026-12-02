"""Serve bounded leases for retained optical originals through a loopback HTTP listener."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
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
import zlib

from . import optical_catalog, optical_leases
from .source_frontier import Frontier

MAX_ENTITY = 24 * 1024 * 1024
TOKEN_ENV = "CREEPERMAN_WORKER_TOKEN"
POST_LIMITS = {"claim": 8192, "renew": 8192, "receipts": 192 * 1024, "complete": MAX_ENTITY}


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


class _Hub(ThreadingHTTPServer):
    # A persistent SQLite connection stays inside its owner thread. Compression,
    # network reads and network writes happen outside the SQLite request queue.
    daemon_threads = False

    def __init__(self, address, db, token, lease_seconds, concurrency, roots, min_bytes):
        self.bearer = ("Bearer " + token).encode("ascii")
        self.lease_seconds = lease_seconds
        self.roots = roots
        self.min_bytes = min_bytes
        self.connections = threading.BoundedSemaphore(concurrency + 4)
        self.batches = threading.BoundedSemaphore(concurrency)
        self.stats_lock = threading.Lock()
        self.stats = {route: dict(requests=0, request_bytes=0, response_bytes=0) for route in POST_LIMITS}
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
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if encoding == "gzip":
            self.send_header("Content-Encoding", encoding)
        if status == 503:
            self.send_header("Retry-After", "1")
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        if status >= 400 or retire:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        return len(body)

    def _authorized(self):
        headers = self.headers.get_all("Authorization", [])
        if len(headers) == 1 and secrets.compare_digest(headers[0].encode("latin1"), self.server.bearer):
            return True
        self._send(401, {"error": "bearer credential required"})
        return False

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
            current = self.server.query(optical_leases.status)
            self._send(200, {**current, "transport": self.server.transport_stats()})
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
                claimed = self.server.query(optical_leases.claim, data["worker"], limit=data["count"],
                                            max_bytes=data["max_bytes"], lease_seconds=self.server.lease_seconds,
                                            roots=self.server.roots, pull_id=data.get("pull_id"),
                                            min_bytes=self.server.min_bytes)
                for item in claimed:
                    item["body_b64"] = base64.b64encode(item.pop("body")).decode("ascii")
                response = {"items": claimed, "lease_seconds": self.server.lease_seconds}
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


def open_server(db, token, *, host="127.0.0.1", port=8787, lease_seconds=120, concurrency=8, roots=None, min_bytes=0):
    if not ipaddress.ip_address(host).is_loopback:
        raise ValueError("bind to loopback and expose the service with Tailscale Serve")
    if not 5 <= lease_seconds <= 3600 or not 1 <= concurrency <= 64:
        raise ValueError("lease_seconds must be 5..3600 and concurrency must be 1..64")
    if type(min_bytes) is not int or not 0 <= min_bytes <= optical_leases.MAX_CLAIM_BYTES:
        raise ValueError("min_bytes must be 0..8 MiB")
    return _Hub((host, port), db, validate_token(token), lease_seconds, concurrency, roots, min_bytes)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--lease-seconds", type=int, default=120)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--config", type=Path, help="only dispatch saved tasks from these optical edition roots")
    args = parser.parse_args(argv)
    roots = None
    min_bytes = 0
    if args.config:
        from .optical_watch import read_config
        config = read_config(args.config)
        roots = config["roots"]
        min_bytes = config["remote_min_bytes"] if config["parse_mode"] == "hybrid" else 0
    try:
        with open_server(args.db, load_token(args.token_file), host=args.host, port=args.port,
                         concurrency=args.concurrency, lease_seconds=args.lease_seconds, roots=roots,
                         min_bytes=min_bytes) as server:
            print(json.dumps({"listening": list(server.server_address[:2])}), flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
