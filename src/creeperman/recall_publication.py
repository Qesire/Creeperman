"""Wait for a committed recall batch and its published, checksum-verified snapshot.

Standalone standard library module. No database or report writes.
"""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import math
import sqlite3
import time
import zlib
from contextlib import closing
from pathlib import Path


def _batch(root, digest, expected):
    uri = (root / "recall.sqlite3").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
        row = db.execute("SELECT n,at FROM batches WHERE digest=?", (digest,)).fetchone()
        if row is None:
            return None
        n, at = row
        # The append-only ledger assigns rowids in commit order. This lower
        # bound also catches an older snapshot already containing repeated keys.
        try:
            minimum = db.execute(
                "SELECT count(*) FROM batches WHERE rowid <= "
                "(SELECT rowid FROM batches WHERE digest=?)", (digest,)).fetchone()[0]
        except sqlite3.OperationalError as exc:
            if "no such column: rowid" not in str(exc):
                raise
            minimum = 1
        return n, at, minimum, expected


def _published_keys(root, digest, count, page=512):
    """The batch is immutable. Close each cursor before Python processes its names."""
    uri = (root / "recall.sqlite3").resolve().as_uri() + "?mode=ro"
    result = set()
    pos = 0
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
        while pos < count:
            chunk = db.execute("SELECT seq,y,h FROM sightings WHERE digest=? AND seq>? "
                               "ORDER BY seq LIMIT ?", (digest, pos, page)).fetchall()
            if not chunk or len(chunk) + pos > count:
                raise ValueError("incomplete batch")
            for seq, y, h in chunk:
                if seq != pos + 1:
                    raise ValueError("non-contiguous sightings")
                pos = seq
                if h:
                    result.add((y or 0, h))
    return result


def _report(path):
    report = json.loads(path.read_bytes())
    if not isinstance(report, dict) or not report.get("snapshot"):
        raise ValueError(f"{path.name}: missing snapshot identity")
    return report


def _decode(blob, expected):
    rows = []
    missing = expected.copy()
    with gzip.GzipFile(fileobj=io.BytesIO(blob)) as stream:
        for line in stream:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("invalid snapshot row")
            missing.discard((row["year"] or 0, row["hostname"]))
            rows.append(row)
    return rows, missing


def wait_for_publication(
    root: Path,
    digest: str,
    expected_keys: set[tuple[int, str]] | None = None,
    timeout=900,
    poll=4,
    *,
    decoder=None,
) -> tuple[dict, dict, object]:
    """Wait for this batch under the recall state directory, allowing other batches.

    Supply the expected *published* keys, or None to derive nonempty sightings.
    Year 0 denotes an undated host. A timeout of zero performs one immediate
    check. The timeout diagnostic distinguishes ingestion, report lag, checksum
    failure, and absent keys. Only a complete, matching pair of reports is returned.
    """
    if not math.isfinite(timeout) or timeout < 0 or not math.isfinite(poll) or poll <= 0:
        raise ValueError("timeout must be nonnegative and poll must be positive")
    root = Path(root)
    deadline = time.monotonic() + timeout
    expected = None if expected_keys is None else {(y or 0, h) for y, h in expected_keys}
    batch = checked = rows = None
    latest_id = pace_id = None
    problem = "batch not committed"
    while True:
        try:
            if batch is None:
                batch = _batch(root, digest, expected)
            if batch is None:
                problem = "batch not committed"
            else:
                n, at, minimum, expected = batch
                latest = _report(root / "latest.json")
                latest_id = latest["snapshot"]
                pace = _report(root / "pace.json")
                pace_id = pace["snapshot"]
                if latest_id != pace_id:
                    problem = "latest and pace disagree"
                elif latest.get("payloads", minimum) < minimum:
                    problem = f"snapshot predates batch: payloads={latest['payloads']} minimum={minimum}"
                else:
                    # A scan during membership refresh can block a writer at COMMIT.
                    # Wait for both report pointers first. Never hold the read lock across pages.
                    if expected is None:
                        expected = _published_keys(root, digest, n)
                        batch = (n, at, minimum, expected)
                    path = root / latest["file"]
                    declared = latest["sha256"]
                    stat = path.stat()
                    identity = (path, declared, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
                    if identity != checked:
                        rows = None
                        blob = path.read_bytes()
                        actual = hashlib.sha256(blob).hexdigest()
                        if actual != declared:
                            cached_problem = f"sha256 mismatch: expected={declared} actual={actual}"
                        else:
                            try:
                                decoded, missing = (decoder or _decode)(blob, expected)
                            except (OSError, EOFError, zlib.error, ValueError, KeyError, TypeError) as exc:
                                # Invalid bytes cannot improve until the file or its binding changes.
                                cached_problem = f"snapshot decode failed: {type(exc).__name__}: {exc}"
                            else:
                                if missing:
                                    cached_problem = (f"missing_keys={len(missing)}/{len(expected)} "
                                                      f"example={min(missing)!r}")
                                else:
                                    rows = decoded
                                    cached_problem = ""
                                del decoded, missing
                        del blob
                        checked = identity
                    if rows is None:
                        problem = cached_problem
                    else:
                        # Publication can advance while the large file is decoded.
                        current = _report(root / "latest.json")
                        now_pace = _report(root / "pace.json")
                        if (current["snapshot"] == now_pace["snapshot"] == latest_id
                                and current["file"] == latest["file"] and current["sha256"] == declared):
                            return current, now_pace, rows
                        problem = "publication changed during verification"
        except (sqlite3.OperationalError, OSError, EOFError, zlib.error, ValueError, KeyError, TypeError) as exc:
            problem = f"{type(exc).__name__}: {exc}"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            status = "unseen" if batch is None else f"n={batch[0]},at={batch[1]}"
            raise TimeoutError(f"recall publication timed out after {timeout}s: digest={digest} "
                               f"batch={status} latest={latest_id} pace={pace_id} reason={problem}")
        time.sleep(min(poll, remaining))


def ensure_scan(root, digest, status, start, *, timeout=900, poll=6):
    """Handle the inbox rename race. Never stop a running service or replay a known batch.

    Callbacks are supplied only by the private inbox producer. This module never
    runs a shell or writes to the recall database. At most one scan is requested.
    """
    if (len(digest) != 64 or set(digest) - set("0123456789abcdef") or
            not math.isfinite(timeout) or timeout < 0 or not math.isfinite(poll) or poll <= 0):
        raise ValueError("invalid batch or timeout")
    root = Path(root)
    deadline = time.monotonic() + timeout
    while True:
        state = status()
        try:
            if _batch(root, digest, None) is not None:
                return "committed"
            if state == "inactive":
                blob = root / "inbox" / (digest + ".jsonl.gz")
                if blob.is_symlink() or not blob.is_file():
                    raise ValueError("missing batch")
                hasher = hashlib.sha256()
                with gzip.open(blob, "rb") as fd:
                    for block in iter(lambda: fd.read(1 << 20), b""):
                        hasher.update(block)
                if hasher.hexdigest() != digest:
                    raise ValueError("wrong batch digest")
                if _batch(root, digest, None) is not None:
                    return "committed"
                if status() == "inactive":
                    start()
                    return "requested"
            elif state not in {"active", "activating", "deactivating", "reloading"}:
                raise RuntimeError("inspect recall service: " + state)
        except sqlite3.OperationalError as error:
            if "locked" not in str(error) and "busy" not in str(error):
                raise
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("batch not committed while waiting for idle recall service")
        time.sleep(min(poll, remaining))
