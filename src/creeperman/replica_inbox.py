"""Deliver immutable disk-residual packets to the hub's private, optional inbox."""
import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import stat
import tempfile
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
