"""Portable, incremental checkpoints of D140 custody, A, sidecars and signed-off work.

Only content from the authority, reviewed packets and explicitly enumerated SQLite
databases may enter this format. No control JSON, credentials, scratch, acquisition
objects, B, or executable files. Restore into a new offline tree, never over A.
"""
from __future__ import annotations

import hashlib
import re
import shutil
import tempfile
import time
from pathlib import Path, PurePosixPath

import zstandard as zstd

from ..core import sha
from ..locking import collector_lock
from . import policies, portal
from .common import (CHUNK, MIB, checked, decode, digest, fingerprint, integer,
                     mkdir, publish, require, save, sync, sync_dir, wire)
from .vault import pin_snapshot, snapshot_sqlite, write_snapshot

SCHEMA = "d140.checkpoint.v1"
BLOCK = 256 * 1024
BACKUP_DB = ("inbox.sqlite", "authority/ledger.sqlite", "authority/source-settlement/prior.sqlite",
             "authority/source-hub/queue.sqlite3")
EXTRA = ("network/frontier.sqlite", "network/annual.sqlite", "network/followup.sqlite")
HEX = r"[0-9a-f]{64}"
ALLOWED = re.compile(rf"(?:review\.json|authority/(?:[\w.-]+/)*[\w.-]+\.(?:json|jsonl|txt)|"
                     rf"(?:policies|receipts/received)/{HEX}\.json|reviews/{HEX}/{HEX}/"
                     rf"(?:prepared\.json|parser\.jsonl|review\.jsonl)|(?:incoming|evidence)/{HEX}\.ndjson\.zst)")


def _safe(name):
    require(isinstance(name, str) and ALLOWED.fullmatch(name) and "\\" not in name
            and all(part not in ("", ".", "..") and not part.endswith(".")
                    for part in name.split("/")) and PurePosixPath(name).as_posix() == name, "unsafe checkpoint name")
    return name


def _read(inp, size):
    data = inp.read(size)
    require(len(data) == size, "incomplete checkpoint")
    return data


def _header(out, value):
    raw = wire(value)
    out.write(len(raw).to_bytes(4, "big"))
    out.write(raw)


def _decode(inp):
    return decode(_read(inp, integer(int.from_bytes(_read(inp, 4), "big"), 2, 16 * MIB)))


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


class _Writer:
    def __init__(self, out):
        self.out, self.names, self.bytes = out, set(), 0
        self.pages = {}

    def data(self, name, raw):
        if name in self.names:
            return
        self.names.add(_safe(name))
        self.bytes += len(raw)
        _header(self.out, dict(path=name, size=len(raw), digest=_sha(raw)))
        self.out.write(raw)

    def file(self, path, name, *, expected=None):
        if name in self.names:
            return
        self.names.add(_safe(name))
        require(path.is_file() and not path.is_symlink(), "missing checkpoint source")
        size = path.stat().st_size
        key = digest(expected) if expected else sha(path)
        _header(self.out, dict(path=name, digest=key, size=size))
        h, left = hashlib.sha256(), size
        with path.open("rb") as inp:
            while left:
                raw = _read(inp, min(CHUNK, left))
                self.out.write(raw)
                h.update(raw)
                left -= len(raw)
            require(not inp.read(1) and h.hexdigest() == key, "changing checkpoint source")
        self.bytes += size

    def database(self, name, path, prior):
        before = prior.get(name, {}).get("hashes", ())
        keys = []
        full = hashlib.sha256()
        with path.open("rb") as inp:
            while raw := inp.read(BLOCK):
                full.update(raw)
                key, index = _sha(raw), len(keys)
                keys.append(key)
                if index < len(before) and before[index] == key:
                    continue
                _header(self.out, dict(database=name, index=index, size=len(raw), digest=key))
                self.out.write(raw)
                self.bytes += len(raw)
        self.pages[name] = dict(hashes=keys, size=path.stat().st_size, digest=full.hexdigest())


def _loose(root, writer, db, last):
    known = None
    for row in db.execute("""SELECT r.rowid,r.batch_id,r.version,r.result,i.entry,i.receipt
            FROM reviews r JOIN incoming i USING(batch_id) WHERE r.rowid>? ORDER BY r.rowid""", (last,)):
        bid, ver = digest(row["batch_id"]), digest(row["version"])
        result = decode(row["result"])
        require(result["review_version"] == ver and result["batch_id"] == bid, "mismatched review identity")
        if "transport" in result:
            from .transport_receipt import validate
            validate(decode(row["entry"]), decode(row["receipt"]), result)
            _delivery(root, writer, bid, row, processed=True)
            continue
        rel = f"reviews/{bid}/{ver}"
        folder = root / rel
        from .review_store import sealed
        cold = sealed(root, bid, ver)
        item, packet, known = policies.archive_packet(folder / "prepared.json", known,
                                                       encoded=cold[0] if cold else None)
        key, raw, _ = known
        require(item["job"] == bid and item["version"] == ver and item["review"]["policy_sha256"] ==
                result["policy_sha256"], "mismatched policy")
        if f"policies/{key}.json" not in writer.names:
            writer.data(f"policies/{key}.json", raw)
        writer.data(rel + "/prepared.json", packet)
        if cold:
            require(_sha(cold[1]) == item["parser"]["result"]["sha256"] and
                    _sha(cold[2]) == result["review_sha256"], "mismatched sealed checkpoint")
            writer.data(rel + "/parser.jsonl", cold[1])
            writer.data(rel + "/review.jsonl", cold[2])
        else:
            writer.file(folder / "parser.jsonl", rel + "/parser.jsonl", expected=item["parser"]["result"]["sha256"])
            writer.file(folder / "review.jsonl", rel + "/review.jsonl", expected=result["review_sha256"])
        _delivery(root, writer, bid, row, processed=True)


def _delivery(root, writer, bid, row, *, processed):
    rel = "receipts/received/" + bid + ".json"
    content = (root / rel).read_bytes()
    packet = decode(content)
    entry, receipt = decode(row["entry"]), decode(row["receipt"])
    require(packet["entry"] == entry and packet["receipt"] == receipt and bid == receipt["batch_id"]
            and entry["manifest"]["payload_sha256"] == receipt["sha256"], "custody changed")
    writer.data(rel, content)
    name = bid + ".ndjson.zst"
    folder = "evidence" if processed or (root / "evidence" / name).is_file() else "incoming"
    writer.file(root / folder / name, folder + "/" + name, expected=receipt["sha256"])


def _anchor(db, end):
    if not end:
        return None
    row = db.execute("SELECT batch_id,version,result FROM reviews WHERE rowid=?", (end,)).fetchone()
    require(row, "review history lost")
    return fingerprint([end, row[0], row[1], _sha(row[2])])


def _state(root, snap, review, previous, extra, locked):
    auth = root / "authority"
    require(set(review) <= {"rule_version", "data_kind", "rules", "tlds"} and "rules" in review,
            "provide only the review policy")
    save(snap / "review.json", review)
    from contextlib import ExitStack
    # Hold the pull/settlement fences just long enough to bind the same
    # committed read views and copy movable packet/authority files. WAL
    # copying, integrity checks and compression can run after both writers
    # have resumed. A rollback-journal database is copied inside the fence.
    with ExitStack() as views:
        sources = {}
        with ExitStack() as locks:
            if not locked:
                for name in ("pull", "settlement"):
                    locks.enter_context(collector_lock(root / name, wait=True))
            # An ACK committed after the pull fence opens must not hide a
            # pending batch whose file and receipt are absent from this Inbox.
            coupled = [name for name in ("network/frontier.sqlite", "network/followup.sqlite") if name in extra]
            for name in (*BACKUP_DB, *coupled):
                path = extra[name] if name in coupled else root / name
                if name.startswith("authority/source-") and not path.exists():
                    continue
                mkdir((snap / name).parent)
                sources[name] = views.enter_context(pin_snapshot(path))
            db = sources["inbox.sqlite"]
            require(not db.execute("SELECT 1 FROM settlement_round").fetchone(), "recover interrupted round first")
            for src in auth.rglob("*"):
                if (not src.is_file() or src.suffix not in (".json", ".jsonl", ".txt")
                        or "policy-cache" in src.parts or "cache" in src.parts):
                    continue
                rel = src.relative_to(root)
                require(not src.is_symlink() and src.resolve().is_relative_to(auth.resolve()), "authority link")
                _safe(rel.as_posix())
                mkdir((snap / rel).parent)
                shutil.copyfile(src, snap / rel)
            head = decode((snap / "authority/current-reviewed.json").read_bytes())
            frozen = decode((snap / "authority/frozen.json").read_bytes())
            require(head["authority"] == frozen["authority"]["id"] and review["data_kind"] == frozen["data_kind"]
                    and review["rule_version"] == frozen["rule_version"] and head["ledger"] ==
                    "reviewed-" + digest(head["sha256"]) + ".jsonl" and
                    sha(snap / "authority" / head["ledger"]) == head["sha256"], "not a consistent authority")
            if previous:
                require(previous["authority"] == head["authority"] and previous["kind"] == review["data_kind"]
                        and previous["revision"] <= head["revision"] and previous["freeze"] == sha(auth / "frozen.json"),
                        "authority discontinuity")
            # Pending committed ACKs must survive even though they have no review yet.
            for row in db.execute("SELECT * FROM incoming WHERE state IN ('ACKED','RECEIVED')"):
                bid = digest(row["batch_id"])
                rel = "receipts/received/" + bid + ".json"
                mkdir((snap / rel).parent)
                shutil.copyfile(root / rel, snap / rel)
                name = bid + ".ndjson.zst"
                which = "evidence" if (root / "evidence" / name).is_file() else "incoming"
                mkdir(snap / which)
                shutil.copyfile(root / which / name, snap / which / name)
            for name, db in sources.items():
                if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                    write_snapshot(db, snap / name)
        # The follow-up cursor shares the review fence. Annual HTTP
        # records are append-only and can be copied afterwards.
        for name, db in sources.items():
            if db.in_transaction:
                write_snapshot(db, snap / name)
    for name, source in extra.items():
        if name in coupled:
            continue
        require(name in EXTRA, "unknown database")
        mkdir((snap / name).parent)
        snapshot_sqlite(source, snap / name)
    return head, frozen


def capture(root, out, review, *, previous=None, extra=None, locked=False):
    """The policy plus the immutable A head are sufficient; never copy a node config."""
    root = Path(root).resolve()
    out = mkdir(out).resolve()
    require(not out.is_relative_to(root), "choose a separate checkpoint path")
    previous = previous or {}
    extra = extra or {}
    last = previous.get("end", 0)
    with collector_lock(out / "capture"), tempfile.TemporaryDirectory(dir=out) as tmp:
        snap = Path(tmp)
        head, frozen = _state(root, snap, review, previous, extra, locked)
        data = snap / "stage.zst"
        with portal.readonly(snap / "inbox.sqlite") as db, data.open("xb") as raw:
            identity = db.execute("SELECT value FROM identity WHERE name='inbox-v1'").fetchone()[0]
            require(previous.get("identity", _sha(identity)) == _sha(identity) and
                    previous.get("anchor") == _anchor(db, last), "wrong review cursor")
            end, total = db.execute("SELECT coalesce(max(rowid),0),count(*) FROM reviews").fetchone()
            before = db.execute("SELECT count(*) FROM reviews WHERE rowid<=?", (last,)).fetchone()[0]
            require(before == previous.get("reviews", 0), "non-append review stream")
            metadata = dict(schema=SCHEMA, kind=frozen["data_kind"], authority=head["authority"], at=time.time(),
                            identity=_sha(identity), freeze=sha(snap / "authority/frozen.json"),
                            revision=head["revision"], reviewed=head["sha256"], host_years=head["host_years"],
                            parent=previous.get("sha256"), start=last, end=end, anchor=_anchor(db, end),
                            reviews=total, added=total-before)
            with zstd.ZstdCompressor(level=4, write_checksum=True).stream_writer(raw, closefd=False) as stream:
                _header(stream, metadata)
                writer = _Writer(stream)
                for name in (*BACKUP_DB, *extra):
                    if (snap / name).is_file():
                        writer.database(name, snap / name, previous.get("pages", {}))
                writer.file(snap / "review.json", "review.json")
                for src in sorted((snap / "authority").rglob("*")):
                    if src.is_file() and src.suffix in (".json", ".jsonl", ".txt"):
                        writer.file(src, src.relative_to(snap).as_posix())
                for row in db.execute("SELECT * FROM incoming WHERE state IN ('ACKED','RECEIVED')"):
                    _delivery(snap, writer, digest(row["batch_id"]), row, processed=False)
                _loose(root, writer, db, last)
                footer = dict(files=len(writer.names), logical_bytes=writer.bytes, pages=writer.pages)
                _header(stream, {"end": footer})
            sync(raw)
        key = sha(data)
        result = dict(**metadata, **footer, sha256=key, size=data.stat().st_size)
        publish(data, out / (key + ".zst"))
        save(out / (key + ".json"), result)
        return result


def _target(root, name):
    path = root / name
    require(path.resolve() == path and path.is_relative_to(root), "unsafe checkpoint destination")
    mkdir(path.parent)
    return path


def apply_offline(path, root, key, *, parent=None):
    """Apply one verified segment in a private, disposable staging area only."""
    root = Path(root).resolve()
    require(root.is_dir() and not (root / "WRITER").exists(), "cannot restore onto a writer")
    require(not Path(path).is_symlink() and sha(path) == digest(key), "bad checkpoint digest")
    if parent:
        require(decode((root / ".checkpoint").read_bytes())["sha256"] == parent, "different predecessor")
    else:
        require(not any(root.iterdir()), "restore into an empty directory")
    count = logical = 0
    seen = set()
    with Path(path).open("rb") as src, zstd.ZstdDecompressor(max_window_size=64*MIB).stream_reader(src) as inp:
        meta = _decode(inp)
        require(meta["schema"] == SCHEMA and meta["parent"] == parent, "broken checkpoint chain")
        while True:
            row = _decode(inp)
            if "end" in row:
                footer = row["end"]
                require(footer["files"] == count and footer["logical_bytes"] == logical and not inp.read(1),
                        "incomplete checkpoint inventory")
                break
            n, expected = integer(row["size"]), digest(row["digest"])
            logical += n
            if "database" in row:
                name = row["database"]
                require(name in (*BACKUP_DB, *EXTRA), "not a checkpoint database")
                index = integer(row["index"], 0, 2**29)
                require((name, index) not in seen, "duplicate page")
                seen.add((name, index))
                target = _target(root, name)
                raw = _read(inp, integer(n, 1, BLOCK))
                require(_sha(raw) == expected, "invalid page")
                with target.open("r+b" if target.exists() else "xb") as out:
                    out.seek(index*BLOCK)
                    out.write(raw)
            else:
                name = _safe(row["path"])
                require(name not in seen, "duplicate file")
                seen.add(name)
                count += 1
                target = _target(root, name)
                h, left = hashlib.sha256(), n
                with target.open("wb") as out:
                    while left:
                        raw = _read(inp, min(CHUNK, left))
                        h.update(raw)
                        out.write(raw)
                        left -= len(raw)
                require(h.hexdigest() == expected, "file digest mismatch")
                if parent and name.startswith("evidence/"):
                    # An earlier checkpoint may have held this packet before
                    # review. Retire only a matching copy in this offline tree.
                    previous = "incoming/" + target.name
                    if (root / previous).exists():
                        checked(_target(root, previous), n, expected).unlink()
    for name, spec in footer["pages"].items():
        require(name in (*BACKUP_DB, *EXTRA), "unknown snapshot")
        target = _target(root, name)
        with target.open("r+b") as out:
            out.truncate(integer(spec["size"], 1))
            sync(out)
        checked(target, spec["size"], digest(spec["digest"]))
        with portal.readonly(target) as db:
            require([r[0] for r in db.execute("PRAGMA quick_check")] == ["ok"], "damaged database")
    progress = dict(**meta, **footer, sha256=key, size=Path(path).stat().st_size)
    verify_head(root, progress)
    save(root / ".checkpoint", progress, replace=True)
    return progress


def verify_head(root, meta):
    with portal.readonly(root / "inbox.sqlite") as db:
        identity = db.execute("SELECT value FROM identity WHERE name='inbox-v1'").fetchone()[0]
        require(_sha(identity) == meta["identity"] and _anchor(db, meta["end"]) == meta["anchor"]
                and db.execute("SELECT count(*) FROM reviews").fetchone()[0] == meta["reviews"],
                "different review chain")
    auth = root / "authority"
    pointer = decode((auth / "current-reviewed.json").read_bytes())
    require(pointer["authority"] == meta["authority"] and pointer["revision"] == meta["revision"]
            and pointer["sha256"] == meta["reviewed"] and pointer["host_years"] == meta["host_years"]
            and pointer["ledger"] == "reviewed-" + digest(meta["reviewed"]) + ".jsonl"
            and sha(auth / "frozen.json") == meta["freeze"] and sha(auth / pointer["ledger"]) == meta["reviewed"],
            "restored publication differs")


def restore(folder, key, destination, *, verify=True):
    from .local import checkpoint_assets
    folder, key = Path(folder), digest(key)
    chain, current = [], key
    while current is not None:
        require(current not in chain, "cyclic checkpoint chain")
        chain.append(current)
        entry = decode((folder / (digest(current) + ".json")).read_bytes())
        require(entry["sha256"] == current and entry["schema"] == SCHEMA, "wrong checkpoint descriptor")
        current = entry["parent"]
    dest = Path(destination).resolve()
    require(not dest.exists() and dest.parent.is_dir(), "destination already occupied")
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        stage = mkdir(Path(tmp) / "verified")
        parent = None
        for current in reversed(chain):
            result = apply_offline(folder / (current + ".zst"), stage, current, parent=parent)
            parent = current
        if verify:
            for _ in checkpoint_assets(stage, result["kind"]):
                pass
        stage.rename(dest)
        sync_dir(dest.parent)
        return result
