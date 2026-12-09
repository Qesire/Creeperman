"""Deliver immutable disk-residual packets to the hub's private, optional inbox."""
import argparse
from contextlib import contextmanager
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import threading
import time

from .store import CHUNK_SIZE, publish_new_file

ROUTE = re.compile(r"/v1/replica/([0-9a-f]{64})")
PACKET_NAME = re.compile(r"([0-9a-f]{64})\.cdxr\.gz")


def packet_limit():
    from .replica_transfer import MAX_WIRE
    return MAX_WIRE


class CorruptPacket(ValueError):
    pass


def retained(directory, digest):
    """HEAD only acknowledges a regular packet whose bytes still match its name."""
    path = directory / (digest + ".cdxr.gz")
    try:
        attrs = path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(attrs.st_mode) or not 1 <= attrs.st_size <= packet_limit():
        raise CorruptPacket("invalid retained packet")
    with path.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != digest:
            raise CorruptPacket("retained packet fingerprint mismatch")
    return True


def receive(directory, digest, source, length):
    """Publish only complete, verified packets; concurrent creates preserve the first copy."""
    if not 1 <= length <= packet_limit():
        raise ValueError("invalid packet length")
    with tempfile.TemporaryDirectory(dir=directory, prefix=".receiving-") as tmp:
        staged = Path(tmp) / "packet"
        remaining = length
        check = hashlib.sha256()
        with staged.open("xb") as out:
            while remaining:
                chunk = source.read(min(CHUNK_SIZE, remaining))
                if not chunk:
                    raise ValueError("truncated packet")
                out.write(chunk)
                check.update(chunk)
                remaining -= len(chunk)
            if check.hexdigest() != digest:
                raise ValueError("packet fingerprint mismatch")
            out.flush()
            os.fsync(out.fileno())
        try:
            publish_new_file(staged, directory / (digest + ".cdxr.gz"))
        except FileExistsError:
            if not retained(directory, digest):
                raise CorruptPacket("inbox changed while publishing")
            return False
        if os.name == "posix":
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    return True


def serve_packet(handler, *, batches, reject, record=None):
    """Handle a disk result on an already authenticated Hub connection."""
    from . import replica_reference
    from .store import Store

    route = ROUTE.fullmatch(handler.path)
    server = handler.server
    directory = server.replica_inbox
    if not route or directory is None:
        reject(404, "replica inbox disabled" if directory is None else "unknown packet route")
        return
    head = handler.command == "HEAD"
    reference = not head and handler.headers.get_content_type() == replica_reference.MEDIA_TYPE
    capacity = server.replica_rebuild if reference else batches
    if not capacity.acquire(blocking=False):
        reject(412 if reference else 503, "hub is processing its maximum number of batches")
        return
    digest = route[1]
    has_source = False
    try:
        lengths = handler.headers.get_all("Content-Length", [])
        if handler.headers.get_all("Transfer-Encoding"):
            reject(400, "packet requires a fixed length")
            return
        if head:
            if lengths not in ([], ["0"]):
                reject(400, "HEAD accepts no request body")
                return
            status = 200 if retained(directory, digest) else 404
            length = 0
            if status == 404:
                hint = handler.headers.get(replica_reference.SOURCE_HEADER)
                has_source = replica_reference.has_source(server.replica_store, hint)
        else:
            if (len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal()
                    or len(lengths[0]) > 12):
                reject(411, "supply one decimal packet length")
                return
            length = int(lengths[0])
            limit = replica_reference.MAX_RECIPE if reference else packet_limit()
            if not 1 <= length <= limit:
                reject(413, "invalid packet length")
                return
            handler.connection.settimeout(30)
            body, size = handler.rfile, length
            if reference:
                recipe = handler.rfile.read(length)
                if len(recipe) != length:
                    raise ValueError("truncated original reference")
                try:
                    if not (server.replica_store / "objects").is_dir():
                        raise ValueError("original store unavailable")
                    body, size = replica_reference.materialize(Store(str(server.replica_store)), recipe, digest)
                except (OSError, ValueError, TypeError, KeyError, RecursionError, sqlite3.Error):
                    reject(412, "send the complete packet")
                    return
            status = 201 if receive(directory, digest, body, size) else 200
            if status == 201 and server.replica_wake is not None:
                server.replica_wake.published(digest)
        handler.send_response(status)
        handler.send_header("Content-Length", "0")
        handler.send_header("X-Creeperman-Replica", "1")
        if has_source:
            handler.send_header(replica_reference.SOURCE_HEADER, "1")
        if status != 404:
            handler.send_header("ETag", '"' + digest + '"')
        handler.send_header("Cache-Control", "no-store")
        handler.end_headers()
        if record is not None:
            record("replica_" + handler.command.lower(), length, 0)
    except CorruptPacket:
        reject(409, "retained packet fails verification")
    except ValueError:
        reject(422, "incomplete packet or incorrect digest")
    except OSError:
        reject(503, "unable to retain packet")
    finally:
        capacity.release()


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


def _ack(conn, method, digest, *, reference=False):
    from . import replica_reference
    with conn.getresponse() as reply:
        status = reply.status
        etag = reply.getheader("ETag")
        enabled = reply.getheader("X-Creeperman-Replica") == "1"
        has_source = reply.getheader(replica_reference.SOURCE_HEADER) == "1"
        # Proxies can return their own diagnostic page. Never buffer it unboundedly.
        if len(reply.read(4097)) > 4096:
            conn.close()
    if method == "HEAD" and status == 404:
        if not enabled:
            raise ValueError("replica inbox unavailable on the configured hub")
        return "source" if has_source else "missing"
    if reference and status == 412:
        return "missing"
    if status in (408, 429) or 500 <= status < 600:
        raise ConnectionError(f"hub returned HTTP {status}")
    if status not in ((200,) if method == "HEAD" else (200, 201)) or etag != '"' + digest + '"':
        raise ValueError(f"hub rejected {method} or returned an unverified receipt (HTTP {status})")
    return "received"


def _send_body(hub, route, headers, source, length, media_type, stats):
    hub.conn.putrequest("PUT", route)
    for key, value in {**headers, "Content-Type": media_type, "Content-Length": str(length)}.items():
        hub.conn.putheader(key, value)
    hub.conn.endheaders()
    remaining = length
    while remaining:
        chunk = source.read(min(CHUNK_SIZE, remaining))
        if not chunk:
            raise ValueError("local packet truncated during upload")
        hub.conn.send(chunk)
        remaining -= len(chunk)
        stats["body_bytes"] += len(chunk)


def _deliver_one(hub, path, stats, attempts, pause):
    from . import replica_reference
    limit = packet_limit()
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("packet must be a regular file")
    with path.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        if not 1 <= size <= limit:
            raise ValueError("invalid packet size")
        digest = hashlib.file_digest(source, "sha256").hexdigest()
        name = PACKET_NAME.fullmatch(path.name)
        if name and digest != name[1]:
            raise ValueError("local packet filename and SHA-256 differ")
        route = "/v1/replica/" + digest
        headers = {"Authorization": "Bearer " + hub.token}
        head_headers = headers.copy()
        offer = replica_reference.offer(source, size)
        if offer:
            head_headers[replica_reference.SOURCE_HEADER] = offer
        sent = False
        try_reference = bool(offer)
        for attempt in range(attempts):
            try:
                hub.conn.request("HEAD", route, headers=head_headers)
                result = _ack(hub.conn, "HEAD", digest)
                if result == "received":
                    if sent:
                        stats["reconciled"] += 1
                    break
                if result == "source" and try_reference:
                    try_reference = False
                    recipe = replica_reference.make_recipe(source, size)
                    if recipe:
                        sent = True
                        _send_body(hub, route, headers, io.BytesIO(recipe), len(recipe),
                                   replica_reference.MEDIA_TYPE, stats)
                        if _ack(hub.conn, "PUT", digest, reference=True) == "received":
                            stats["from_hub_source"] = stats.get("from_hub_source", 0) + 1
                            break
                        # The source may have disappeared, or the two deflaters may differ.
                        # The sender always has its complete original packet available.
                source.seek(0)
                sent = True
                _send_body(hub, route, headers, source, size, "application/octet-stream", stats)
                _ack(hub.conn, "PUT", digest)
                break
            except (OSError, http.client.HTTPException) as exc:
                hub.close()
                if attempt + 1 == attempts:
                    raise RuntimeError("packet could not be confirmed; rerun delivery against the same inbox") from exc
                stats["retries"] += 1
                time.sleep(pause * 2**attempt)
    stats["uploaded" if sent else "skipped"] += 1


def deliver(address, path, token, *, attempts=3, pause=0.25):
    """Counters cover PUT body bytes passed to the socket, excluding HTTP/TLS/IP framing."""
    from .optical_worker import Hub
    if not 1 <= attempts <= 5:
        raise ValueError("attempts must be 1..5")
    path = Path(path)
    files = sorted(path.glob("*.cdxr.gz")) if path.is_dir() else [path]
    stats = {"uploaded": 0, "skipped": 0, "reconciled": 0, "retries": 0, "body_bytes": 0}
    hub = Hub(address, token, {})
    try:
        for item in files:
            _deliver_one(hub, item, stats, attempts, pause)
    finally:
        hub.close()
    return stats


def main(argv=None):
    from .optical_hub import load_token
    parser = argparse.ArgumentParser(description=__doc__)
    command = parser.add_subparsers(dest="action", required=True).add_parser("deliver")
    command.add_argument("--hub", required=True)
    command.add_argument("--packet", type=Path, required=True)
    command.add_argument("--token-file", type=Path)
    args = parser.parse_args(argv)
    print(json.dumps(deliver(args.hub, args.packet, load_token(args.token_file))))


if __name__ == "__main__":
    main()
