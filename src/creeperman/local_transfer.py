"""Index local CDXJ rows once and export only the exact baseline residual."""
from contextlib import ExitStack, closing, nullcontext
import hashlib
import io
from itertools import groupby
from operator import itemgetter
import json
import os
import re
import sqlite3
import tempfile
from pathlib import Path

from . import local_queue
from .core import audit_binding, canonical, sha
from .edge_transfer import MAX_SHARD, captures, configure_residual, select_residual
from .jobs import job_id, validate_job
from .local_batches import MICROBATCH_COUNT, MICROSHARD_BYTES
from .local_metrics import ProjectionWork
from .local_queue import publish_queue
from .locking import collector_lock
from .sources import parse_cdxj_line
from .store import Store


def node_activity(name):
    """Keep the activity registration API when the optional service SDK is installed."""
    try:
        from temporalio.activity import defn
    except ModuleNotFoundError as exc:
        if exc.name != "temporalio":
            raise
        return lambda method: method
    return defn(name=name)


def current_snapshot(config):
    pointer_file = Path(config["reviewed_pointer"])
    pointer = json.loads(pointer_file.read_bytes())
    ledger = pointer_file.parent / pointer["ledger"]
    binding, _ = audit_binding(Path(config["audit"]), Path(config["model"]))
    if pointer["authority"] != binding["id"] or sha(ledger) != pointer["sha256"]:
        raise ValueError("current reviewed ledger differs from its authority or digest")
    return {"authority": binding["id"], "reviewed_sha256": pointer["sha256"]}, ledger


def check_snapshot(config, expected):
    actual, ledger = current_snapshot(config)
    if actual != expected:
        raise ValueError("ledger snapshot changed; submit again with the current ledger")
    return ledger


def local_path(store, ref):
    path = store.path / store.key(ref)
    if path.stat().st_size != ref["bytes"] or sha(path) != ref["sha256"]:
        raise ValueError("local object fingerprint mismatch")
    return path


# Bump the parser identity if the projection or the rejection rules change.
INDEX_FORMAT = "cdxj-line-year-host-v2"


class EdgeActivities:
    def __init__(self, store, *, pack_small_objects=False):
        self.store = store
        self.pack_small_objects = pack_small_objects

    @node_activity("local_index_v2")
    def index(self, envelope: dict) -> dict:
        index, _ = self.index_with_work(envelope)
        return index

    def index_with_work(self, envelope):
        return self.index_group_with_work([envelope])[0]

    def source_ref(self, envelope):
        job = self.store.get_json(envelope["job_ref"])
        validate_job(job, "compute")
        if (envelope["operation"] != "discover" or envelope["job_id"] != job_id(job) or job["format"] != "cdxj"
                or job["gzip"] or job["input"]["bytes"] > MAX_SHARD):
            raise ValueError("expected a bounded plain CDXJ shard")
        return job["input"]

    def cached_projection(self, cache, identity):
        prior = cache.execute("SELECT result FROM indexes WHERE parser=? AND source_sha=?", identity).fetchone()
        if prior is None:
            return None
        result = json.loads(prior[0])
        # A retained index may outlive an evicted object. Rebuild it from the
        # verified source. Corrupt bytes are reported rather than reused.
        try:
            if self.pack_small_objects and result["index"]["bytes"] <= MICROSHARD_BYTES:
                self.store.get_local_bytes(result["index"], limit=MICROSHARD_BYTES)
            else:
                local_path(self.store, result["index"])
            quarantine = result["quarantine"]
            if quarantine and "parts" in quarantine:
                with open(os.devnull, "wb") as sink:
                    local_queue.copy_parts(self.store, quarantine, sink)
            elif quarantine:
                local_path(self.store, quarantine)
        except FileNotFoundError:
            return None
        return result

    def source_groups(self, envelopes):
        # Bound preparation even for a caller that submits an arbitrarily large list.
        for start in range(0, len(envelopes), MICROBATCH_COUNT):
            page = [(start + i, item, self.source_ref(item))
                    for i, item in enumerate(envelopes[start:start + MICROBATCH_COUNT])]
            size = 32
            if len(page) >= 64 and all(ref["bytes"] <= MICROSHARD_BYTES for _, _, ref in page):
                # Cluster adjacent hashes so each stripe is opened by fewer
                # transactions. Each commit covers at most 8 MiB of originals.
                page.sort(key=lambda row: row[2]["sha256"])
                size = 128
                if self.pack_small_objects and sum(ref["bytes"] for _, _, ref in page) <= 8 * 1024**2:
                    # Cap simultaneous stripe handles as well as transaction bytes.
                    size = 256
            for offset in range(0, len(page), size):
                yield page[offset:offset + size]

    def index_group_with_work(self, envelopes):
        measured = [None] * len(envelopes)
        stripe_dir = self.store.path / "edge-index-locks"
        stripe_dir.mkdir(exist_ok=True)
        with closing(sqlite3.connect(self.store.path / "edge-index.sqlite", timeout=30)) as cache:
            cache.execute("""CREATE TABLE IF NOT EXISTS indexes(
                parser TEXT, source_sha TEXT, result TEXT NOT NULL, PRIMARY KEY(parser,source_sha))""")
            for group in self.source_groups(envelopes):
                # Single-source workers acquire the same stripe. All grouped
                # workers acquire in one order before reading the cache, so an
                # overlapping source is parsed once even with different job IDs.
                stripes = {ref["sha256"][:2] for _, _, ref in group}
                completed = {}
                pending = []
                with ExitStack() as locks:
                    for stripe in sorted(stripes):
                        locks.enter_context(collector_lock(stripe_dir / stripe, wait=True, create_parent=False))
                    pack = self.pack_small_objects and all(r["bytes"] <= MICROSHARD_BYTES for _, _, r in group)
                    with self.store.pack_writes(bulk=len(group) >= 64) if pack else nullcontext():
                        for ordinal, envelope, ref in group:
                            identity = (INDEX_FORMAT, ref["sha256"])
                            source = (self.store.get_local_bytes(ref, limit=MICROSHARD_BYTES) if pack
                                      else local_path(self.store, ref))
                            result = completed.get(identity)
                            if result is None:
                                result = self.cached_projection(cache, identity)
                            if result is None:
                                result, rows = self.project(source)
                                work = ProjectionWork(ref["bytes"], rows, result["rejected"])
                                pending.append((*identity, canonical(result).decode()))
                            else:
                                work = ProjectionWork(ref["bytes"], None)
                            completed[identity] = result
                            measured[ordinal] = ({"job_id": envelope["job_id"], **result}, work)
                    # Objects have already been published. Keep SQLite's writer
                    # lock only for the small set of cache rows, not parsing/I/O.
                    if pending:
                        with cache:
                            cache.executemany("INSERT OR IGNORE INTO indexes VALUES(?,?,?)", pending)
                            for parser, digest, record in pending:
                                stored = cache.execute("SELECT result FROM indexes WHERE parser=? AND source_sha=?",
                                                       (parser, digest)).fetchone()[0]
                                if stored != record:
                                    raise ValueError("conflicting local index for the same source and parser")
        return measured

    def project(self, source):
        # With a tiny input the index and its per-line errors have a bounded
        # footprint. Avoid creating two intermediate files for every such shard.
        if isinstance(source, bytes) or source.stat().st_size <= MICROSHARD_BYTES:
            index = io.BytesIO()
            errors = io.BytesIO()
            rows, count = write_projection(source, index, errors)
            indexed = self.store.put_bytes(index.getvalue())
            rejected = None
            if count:
                if errors.tell() <= local_queue.MAX_OBJECT:
                    rejected = self.store.put_bytes(errors.getvalue())
                else:
                    errors.seek(0)
                    with tempfile.TemporaryDirectory() as folder:
                        _, rejected, _ = local_queue.publish_queue(self.store, Path(folder) / "part",
                                                                   iter(lambda: errors.read(1024 * 1024), b""))
            return {"index": indexed, "rejected": count, "quarantine": rejected}, rows

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "index.tsv"
            quarantine = Path(folder) / "rejected.json"
            with path.open("wb") as out, quarantine.open("wb") as errors:
                rows, count = write_projection(source, out, errors)
            ref = None
            if count and quarantine.stat().st_size > local_queue.MAX_OBJECT:
                with quarantine.open("rb") as src:
                    _, ref, _ = local_queue.publish_queue(self.store, Path(folder) / "part",
                                                          iter(lambda: src.read(1024 * 1024), b""))
            elif count:
                ref = self.store.put(quarantine)
            return {"index": self.store.put(path), "rejected": count, "quarantine": ref}, rows


def write_projection(source, out, errors):
    # Byte-for-byte identical to a canonical JSON array without collecting
    # every rejection in a Python list.
    count = 0
    errors.write(b"[")

    def reject(row):
        nonlocal count
        if count:
            errors.write(b",")
        errors.write(canonical(row).rstrip(b"\n"))
        count += 1

    rows = 0
    for line, (year, hostname) in captures(source, on_reject=reject):
        out.write(f"{line}\t{year}\t{hostname}\n".encode("ascii"))
        rows += 1
    errors.write(b"]\n")
    return rows, count


def ensure_delivery(store, job, receipt, *, pack_small_objects=False):
    ref = receipt["delivery"]
    try:
        delivery = store.get_json(ref)
        if delivery["job"] != job:
            raise ValueError("delivery refers to a different job")
        for item in delivery["indexes"]:
            objects = [item["index"]]
            q = item["quarantine"]
            if q:
                objects.extend(local_queue.checked_parts(store, q) if "parts" in q else [q])
            for obj in objects:
                if store.local_size(obj) != obj["bytes"]:
                    raise ValueError("retained projection object has an unexpected size")
    except FileNotFoundError:
        edge = EdgeActivities(store, pack_small_objects=pack_small_objects)
        recovered = edge.index_group_with_work(job["inputs"])
        delivery = {"schema": "local-shared-delivery-v2", "job": job,
                    "indexes": [index for index, _ in recovered]}
        if store.put_json(delivery) != ref:
            raise ValueError("rebuilt delivery differs from its committed identity")
        return [work for _, work in recovered]
    return []


def _query_rows(cursor):
    while batch := cursor.fetchmany(4096):
        yield from batch


def _indexed_rows(store, ref, positions):
    # Both streams are ordered by the original 1-based physical line number.
    # Read only through the last requested line and parse only selected rows.
    store.check_ref(ref)
    if ref["bytes"] <= MICROSHARD_BYTES:
        body = store.get_local_bytes(ref, limit=MICROSHARD_BYTES)
        stream = io.TextIOWrapper(io.BytesIO(body), encoding="utf-8")
    else:
        stream = local_path(store, ref).open(encoding="utf-8")
    with stream as source:
        lines = enumerate(source, 1)
        number = 0
        for _, ordinal, year, hostname in positions:
            if ordinal <= number:
                raise ValueError("duplicate or unordered indexed source line")
            for number, line in lines:
                if number == ordinal:
                    break
            else:
                raise ValueError("missing indexed source lines")
            try:
                row = parse_cdxj_line(line.strip(), ordinal)
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                raise ValueError(f"indexed row {ordinal}: {exc}") from exc
            if (row["observed_year"], row["hostname"]) != (year, hostname):
                raise ValueError(f"indexed row {ordinal}: source year or hostname differs")
            yield ordinal, row


def _pending_lines(store, inputs, selected):
    for i, positions in groupby(selected, itemgetter(0)):
        material = store.get_json(inputs[i]["job_ref"])
        ref = material["input"]
        for ordinal, row in _indexed_rows(store, ref, positions):
            yield canonical({**row, "source_id": material["source_id"], "origin_family": material["origin_family"],
                             "source_ref": ref, "source_sha256": ref["sha256"], "record_line": ordinal,
                             "validation_status": "pending_review"})


_CANONICAL_PROJECTION = re.compile(rb"(?:[0-9]+\t[0-9]+\t[a-z0-9.-]+\n)+")


def _pack_small_indexes(store, groups, destination):
    # The caller bounds the total input. Copy verified bytes before adding an
    # original shard number to each row. Other CSV encodings use DuckDB below.
    with destination.open("wb") as out:
        for (digest, size), positions in groups.items():
            body = store.get_local_bytes({"sha256": digest, "bytes": size}, limit=MICROSHARD_BYTES)
            if not body:
                continue
            if not _CANONICAL_PROJECTION.fullmatch(body):
                return False
            rows = body.splitlines(keepends=True)
            for shard in positions:
                prefix = f"{shard}\t".encode("ascii")
                out.writelines(prefix + row for row in rows)
    return True


def _load_capture_indexes(db, store, inputs, indexes, folder):
    """Load every shard's verified projection and retain its own source position."""
    groups = {}
    shards = []
    digests = []
    total_bytes = 0
    for i, (source, index) in enumerate(zip(inputs, indexes, strict=True)):
        if index["job_id"] != source["job_id"]:
            raise ValueError("index belongs to another shard")
        ref = index["index"]
        store.check_ref(ref)
        identity = ref["sha256"], ref["bytes"]
        groups.setdefault(identity, []).append(i)
        if ref["bytes"]:
            shards.append(i)
            digests.append(ref["sha256"])
            total_bytes += ref["bytes"]

    options = "header=false, auto_detect=false, delim='\t'"
    columns = "'line':'INTEGER','year':'INTEGER','hostname':'VARCHAR'"
    if len(shards) > 8 and total_bytes <= 512 * 1024 and max(size for _, size in groups) <= MICROSHARD_BYTES:
        packed = folder / "captures.tsv"
        if _pack_small_indexes(store, groups, packed):
            db.execute(f"""INSERT INTO captures SELECT * FROM read_csv(?, {options},
                           columns={{'shard':'INTEGER',{columns}}})""", [str(packed)])
            return
    paths = {(digest, size): str(local_path(store, {"sha256": digest, "bytes": size}))
             for digest, size in groups}
    options += f", columns={{{columns}}}"
    if len(shards) <= 8:
        for i in shards:
            ref = indexes[i]["index"]
            db.execute(f"INSERT INTO captures SELECT ?, * FROM read_csv(?, {options})",
                       [i, paths[(ref["sha256"], ref["bytes"])]])
        return
    # DuckDB opens each nonempty object once. An identical projection can
    # describe several original shards: join its CAS filename to every ordinal.
    files = [path for (_, size), path in paths.items() if size]
    db.execute(f"""INSERT INTO captures SELECT m.shard, r.line, r.year, r.hostname
                   FROM read_csv(?, filename=true, {options}) r
                   JOIN (SELECT unnest(?::INTEGER[]) AS shard, unnest(?::VARCHAR[]) AS digest) m
                   ON right(r.filename, 64)=m.digest""", [files, shards, digests])


class HubActivities:
    def __init__(self, config):
        self.config = config
        self.root = Path(config["state"])
        self.store = Store(str(self.root / "store"))

    def open_receipts(self):
        db = sqlite3.connect(self.root / "receipts.sqlite", timeout=30)
        db.execute("""CREATE TABLE IF NOT EXISTS receipts(
            job TEXT PRIMARY KEY, delivery TEXT NOT NULL, receipt TEXT NOT NULL)""")
        return db

    def completed(self, job):
        with closing(self.open_receipts()) as db:
            row = db.execute("SELECT receipt FROM receipts WHERE job=?", (job_id(job),)).fetchone()
            return json.loads(row[0]) if row else None

    @node_activity("local_finish_v2")
    def finish(self, task: dict) -> dict:
        import duckdb

        job = task["job"]
        key = job_id(job)
        with closing(self.open_receipts()) as receipts, receipts:
            query = "SELECT receipt FROM receipts WHERE job=?"
            prior = receipts.execute(query, (key,)).fetchone()
            if prior:
                return json.loads(prior[0])
            ledger = check_snapshot(self.config, job["snapshot"])
            with tempfile.TemporaryDirectory(dir=self.root) as folder, duckdb.connect() as db:
                configure_residual(db, folder)
                db.execute("CREATE TEMP TABLE captures(shard INTEGER, line INTEGER, year INTEGER, hostname VARCHAR)")
                _load_capture_indexes(db, self.store, job["inputs"], task["indexes"], Path(folder))
                db.execute("CREATE TEMP TABLE targets AS SELECT DISTINCT year,hostname FROM captures")
                snapshot = select_residual(db, Path(self.config["baseline"]), Path(self.config["audit"]),
                                           Path(self.config["model"]), ledger,
                                           baseline_index=self.root / "baseline-index", configured=True)
                if snapshot != job["snapshot"]:
                    raise ValueError("ledger snapshot changed during selection")
                keys = db.execute("SELECT * FROM residual ORDER BY year,hostname")
                key_count = 0
                key_digest = hashlib.sha256()
                for key_row in _query_rows(keys):
                    key_count += 1
                    key_digest.update(canonical(key_row))
                selected = db.execute("""SELECT shard,line,year,hostname FROM captures JOIN residual
                      USING(year,hostname) ORDER BY shard,line""")
                lines = _pending_lines(self.store, job["inputs"], _query_rows(selected))
                schema, queue, rows = publish_queue(self.store, Path(folder) / "pending.part", lines)
                receipt = {"schema": schema, "job": key, "snapshot": snapshot,
                           "delivery": self.store.put_json({"schema": "local-shared-delivery-v2", **task}),
                           "pending_queue": queue, "requested_keys": key_count,
                           "requested_keys_sha256": key_digest.hexdigest(),
                           "original_rows": rows, "quarantined_rows": sum(x["rejected"] for x in task["indexes"]),
                           "qualified_new_eed": None}
            receipts.execute("BEGIN IMMEDIATE")
            check_snapshot(self.config, snapshot)
            receipts.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?)", (key, job_id(task), canonical(receipt).decode()))
            saved = json.loads(receipts.execute(query, (key,)).fetchone()[0])
            if saved != receipt:
                raise ValueError("conflicting receipt for the same job")
        return receipt
