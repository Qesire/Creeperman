"""Sealed review packets, readable on demand without re-running an old parser.

Only immutable processed artifacts move. The evidence, receipts, policy pool,
inbox and accounting databases stay in place. Cold data is append-only.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import shutil
import stat
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager

import zstandard as zstd

from .common import decode, digest, require, sync_dir
from . import portal

NAMES = ("prepared.json", "parser.jsonl", "review.jsonl")
MAX = 128 << 20
DB = "review-packets.sqlite"
SCHEMA = """
CREATE TABLE IF NOT EXISTS packets(
 seq INTEGER PRIMARY KEY, batch TEXT NOT NULL, version TEXT NOT NULL,
 sizes TEXT NOT NULL, sha TEXT NOT NULL, data BLOB NOT NULL,
 UNIQUE(batch,version));
CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY CHECK(id=1), scanned INTEGER NOT NULL);
INSERT OR IGNORE INTO cursor VALUES(1,0);
CREATE TABLE IF NOT EXISTS warm(batch TEXT,version TEXT,at REAL,PRIMARY KEY(batch,version));
CREATE INDEX IF NOT EXISTS last_read ON warm(at);
CREATE TRIGGER IF NOT EXISTS immutable BEFORE UPDATE ON packets BEGIN
 SELECT RAISE(ABORT,'immutable review packet'); END;
CREATE TRIGGER IF NOT EXISTS retained BEFORE DELETE ON packets BEGIN
 SELECT RAISE(ABORT,'immutable review packet'); END;
"""


def _hash(raw):
    return hashlib.sha256(raw).hexdigest()


def _stamp(p):
    s = p.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1, "unexpected review link or type")
    return s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _paths(root, batch, version):
    folder = root/"reviews"/digest(batch)/digest(version)
    for part in (root/"reviews", folder.parent, folder):
        require(not part.is_symlink(), "untrusted review directory")
    return folder, [folder/n for n in NAMES]


def _verify(files, batch, version, review_sha=None):
    packet = decode(files[0])
    require(packet["job"] == batch and packet["version"] == version, "wrong retained identity")
    for raw, key in zip(files[1:], ("parser", "review")):
        result = packet[key]["result"]
        require(result["sha256"] == _hash(raw) and result["bytes"] == len(raw),
                "different review stream")
    if review_sha:
        require(packet["review"]["result"]["sha256"] == review_sha, "different reviewed evidence")


def _decode(row):
    sizes = json.loads(row["sizes"])
    require(len(sizes) == 3 and all(type(n) is int and n >= 0 for n in sizes)
            and 0 < sum(sizes) <= MAX and zstd.frame_content_size(row["data"]) == sum(sizes),
            "invalid stored lengths")
    raw = zstd.ZstdDecompressor().decompress(row["data"], max_output_size=MAX, allow_extra_data=False)
    require(_hash(raw) == row["sha"], "damaged review packet")
    a, b = sizes[:2]
    files = raw[:a], raw[a:a+b], raw[a+b:]
    _verify(files, row["batch"], row["version"])
    return files


def _capture(root, job):
    seq, batch, version, review_sha = job
    folder, paths = _paths(root, batch, version)
    stamps = [_stamp(p) for p in paths]
    if sum(s[1] for s in stamps) > MAX:
        return None
    require({p.name for p in folder.iterdir()} == set(NAMES), "unexpected packet contents")
    files = [p.read_bytes() for p in paths]
    require(stamps == [_stamp(p) for p in paths], "changing packet")
    _verify(files, batch, version, review_sha)
    raw = b"".join(files)
    data = zstd.ZstdCompressor(level=3, write_checksum=True).compress(raw)
    return (seq, batch, version, json.dumps(list(map(len, files))), _hash(raw), data), stamps


@contextmanager
def _db(root):
    file = root / DB
    require(not file.is_symlink(), "invalid cold path")
    with closing(sqlite3.connect(file, timeout=20)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        yield db


def _check_room(root, floor, size=0):
    require(shutil.disk_usage(root).free > floor + size, "review storage reserve")


def ingest(root, *, limit=64, workers=2, floor=2416 << 20, upper=None):
    """Advance a separate cursor only after a durable insert. Never edit inbox."""
    _check_room(root, floor)
    with _db(root) as db:
        require(db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "WAL required")
        db.executescript(SCHEMA)
        start = db.execute("SELECT scanned FROM cursor").fetchone()[0]
        with portal.readonly(root/"inbox.sqlite") as box:
            jobs = box.execute("""SELECT rowid,batch_id,version,result FROM reviews WHERE rowid>?
                                AND rowid<=? ORDER BY rowid LIMIT ?""",
                               (start, upper if upper is not None else 2**63-1, limit)).fetchall()
        if not jobs:
            return None
        todo = []
        for seq, bid, ver, data in jobs:
            result = decode(data)
            require(result["batch_id"] == bid and result["review_version"] == ver, "changed review")
            if "transport" not in result:
                todo.append((seq, bid, ver, result["review_sha256"]))
        stop = jobs[-1][0]
        with ThreadPoolExecutor(workers) as pool:
            packed = [p for p in pool.map(lambda job: _capture(root, job), todo) if p]
        _check_room(root, floor, sum(len(p[0][-1]) for p in packed)*2)
        with db:
            require(db.execute("UPDATE cursor SET scanned=? WHERE scanned=?", (stop, start)).rowcount == 1,
                    "concurrent archive cursor")
            db.executemany("INSERT INTO packets VALUES(?,?,?,?,?,?)", [p[0] for p in packed])
            db.executemany("INSERT OR IGNORE INTO warm VALUES(?,?,?)",
                           [(p[0][1],p[0][2],0) for p in packed])
        return dict(seq=stop, inserted=len(packed), oversized=len(todo)-len(packed))


def _row(db, batch, version):
    return db.execute("SELECT * FROM packets WHERE batch=? AND version=?", (batch, version)).fetchone()


def _restore(root, folder, row):
    files = _decode(row)
    _check_room(root, 2 << 30, sum(map(len, files)))
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".reading-", dir=folder.parent) as tmp:
        stage = Path(tmp)/"item"
        stage.mkdir(mode=0o700)
        for name, data in zip(NAMES, files):
            with (stage/name).open("xb") as fp:
                fp.write(data)
                fp.flush()
                os.fsync(fp.fileno())
        sync_dir(stage)
        require(not folder.exists(), "unexpected live packet during restore")
        stage.rename(folder)
        sync_dir(folder.parent)


def access(path):
    """Open a hot lease before consuming any file; the packer honors it."""
    path = Path(path)
    if len(path.parents) < 4 or path.parents[2].name != "reviews":
        return path
    root = path.parents[3]
    if not (root/DB).is_file():
        return path
    batch, version = path.parents[1].name, path.parent.name
    folder, _ = _paths(root, batch, version)
    with _db(root) as db:
        # The lease and the atomic directory rename share one mutex. A
        # freshly processed item still outside the archive stays hot.
        with db:
            db.execute("BEGIN IMMEDIATE")
            if not folder.is_dir():
                packet = _row(db, batch, version)
                if not packet:
                    return path
                _restore(root, folder, packet)
            elif not path.is_file():
                return path
            db.execute("""INSERT INTO warm VALUES(?,?,?)
                       ON CONFLICT(batch,version) DO UPDATE SET at=excluded.at""",
                       (batch, version, time.time()))
    return path


def sealed(root, batch, version):
    """Use an immutable packet for streaming checkpoints without warming it."""
    if not (root/DB).is_file():
        return None
    _paths(root, batch, version)
    with _db(root) as db:
        row = _row(db, batch, version)
    return _decode(row) if row else None


def _recover(root):
    reclaim = root/"review-reclaim"
    if not reclaim.exists():
        return
    require(not reclaim.is_symlink(), "invalid reclaim directory")
    with _db(root) as db:
        for directory in reclaim.iterdir():
            require(directory.is_dir() and not directory.is_symlink(), "invalid reclaim entry")
            batch, version = directory.name.split(".")
            row = _row(db, digest(batch), digest(version))
            require(row, "missing committed archive")
            _discard(directory, _decode(row))


def _compare(root, row):
    batch, version = row["batch"], row["version"]
    folder, paths = _paths(root, batch, version)
    trash = root/"review-reclaim"/(batch+"."+version)
    require(not trash.is_symlink() and not trash.parent.is_symlink(), "invalid reclaim path")
    files = _decode(row)
    if trash.exists():
        # Previous pass stopped after committing verified cold storage.
        _discard(trash, files)
    if not folder.exists():
        return None
    require({p.name for p in folder.iterdir()} == set(NAMES), "unexpected extra review artifacts")
    before = [_stamp(p) for p in paths]
    require(all(p.read_bytes() == data for p, data in zip(paths, files)), "cold readback mismatch")
    return folder, paths, before, trash


def _discard(directory, files=None):
    for i, name in enumerate(NAMES):
        path = directory/name
        if path.exists():
            _stamp(path)
            if files is not None:
                require(path.read_bytes() == files[i], "reclaim copy mismatch")
            path.unlink()
    directory.rmdir()


def cool(root, *, limit=32, workers=2, ttl=3600, through=2**63-1):
    """Only evict byte-identical, inactive, committed representations."""
    require(ttl >= 300, "insufficient reader lease")
    before = time.time()-ttl
    reclaim = root/"review-reclaim"
    reclaim.mkdir(mode=0o700, exist_ok=True)
    require(not reclaim.is_symlink(), "untrusted reclaim location")
    with _db(root) as db:
        rows = db.execute("""SELECT p.* FROM warm w INDEXED BY last_read CROSS JOIN packets p USING(batch,version)
                          WHERE w.at<? AND p.seq<=? ORDER BY w.at LIMIT ?""",
                          (before, through, limit)).fetchall()
        if not rows:
            return 0
        with ThreadPoolExecutor(workers) as pool:
            matches = list(pool.map(lambda r: _compare(root, r), rows))
        retired = []
        with db:
            db.execute("BEGIN IMMEDIATE")
            for row, match in zip(rows, matches):
                if not db.execute("DELETE FROM warm WHERE batch=? AND version=? AND at<?",
                                  (row["batch"], row["version"], before)).rowcount:
                    continue
                if match is not None:
                    folder, paths, stamps, trash = match
                    if folder.stat().st_mtime > before:
                        db.execute("INSERT INTO warm VALUES(?,?,?)", (row["batch"], row["version"], time.time()))
                        continue
                    require(stamps == [_stamp(p) for p in paths], "live packet changed")
                    require(not trash.exists(), "unexpected retired packet")
                    folder.rename(trash)
                    retired.append(trash)
                    try:
                        folder.parent.rmdir()
                    except OSError:
                        pass  # Another version may be live.
        for trash in retired:
            _discard(trash)
        return len(retired)


def sweep(root, workers, *, rounds=32, through=None):
    from ..locking import collector_lock
    root = Path(root)
    with collector_lock(root/"review-store"):
        _recover(root)
        counts = dict(inserted=0, cooled=0, oversized=0)
        for _ in range(rounds):
            done = None
            if shutil.disk_usage(root).free > 2500 << 20 or not (root/DB).exists():
                done = ingest(root, limit=48, workers=workers, upper=through)
            if done:
                counts["inserted"] += done["inserted"]
                counts["oversized"] += done["oversized"]
            cooled = cool(root, limit=80, workers=workers, through=through if through is not None else 2**63-1)
            counts["cooled"] += cooled
            if not (done or cooled):
                break
        return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=3, choices=range(1, 13))
    parser.add_argument("--rounds", type=int, default=32)
    parser.add_argument("--restore", nargs=2, metavar=("BATCH", "VERSION"))
    args = parser.parse_args()
    if args.restore:
        packet = args.root/"reviews"/digest(args.restore[0])/digest(args.restore[1])/"prepared.json"
        require(access(packet).is_file(), "unknown archive entry")
        return
    print(json.dumps(sweep(args.root, args.workers, rounds=args.rounds)), flush=True)


if __name__ == "__main__":
    main()
