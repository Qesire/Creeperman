"""Index local CDXJ rows once and export only the exact baseline residual."""
from contextlib import closing
import hashlib
from itertools import groupby
from operator import itemgetter
import json
import os
import sqlite3
import tempfile
from pathlib import Path

from . import local_queue
from .core import audit_binding, canonical, sha
from .edge_transfer import MAX_SHARD, captures, select_residual
from .jobs import job_id, validate_job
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
    def __init__(self, store):
        self.store = store

    @node_activity("local_index_v2")
    def index(self, envelope: dict) -> dict:
        job = self.store.get_json(envelope["job_ref"])
        validate_job(job, "compute")
        if (envelope["operation"] != "discover" or envelope["job_id"] != job_id(job) or job["format"] != "cdxj"
                or job["gzip"] or job["input"]["bytes"] > MAX_SHARD):
            raise ValueError("expected a bounded plain CDXJ shard")
        source = local_path(self.store, job["input"])
        # Concurrent batches can refer to identical bytes under different source
        # identities. Share the projection; keep lock files bounded by 256.
        stripe = self.store.path / "edge-index-locks" / job["input"]["sha256"][:2]
        with collector_lock(stripe, wait=True), closing(sqlite3.connect(
                self.store.path / "edge-index.sqlite", timeout=30)) as cache:
            cache.execute("""CREATE TABLE IF NOT EXISTS indexes(
                parser TEXT, source_sha TEXT, result TEXT NOT NULL, PRIMARY KEY(parser,source_sha))""")
            identity = (INDEX_FORMAT, job["input"]["sha256"])
            prior = cache.execute("SELECT result FROM indexes WHERE parser=? AND source_sha=?", identity).fetchone()
            if prior is not None:
                result = json.loads(prior[0])
                # A retained index may outlive an evicted object. Rebuild it from
                # the verified source. Corrupt bytes are reported by local_path.
                try:
                    local_path(self.store, result["index"])
                    quarantine = result["quarantine"]
                    if quarantine and "parts" in quarantine:
                        with open(os.devnull, "wb") as sink:
                            local_queue.copy_parts(self.store, quarantine, sink)
                    elif quarantine:
                        local_path(self.store, quarantine)
                except FileNotFoundError:
                    pass
                else:
                    return {"job_id": envelope["job_id"], **result}
            result = self.project(source)
            encoded = canonical(result).decode()
            with cache:
                cache.execute("INSERT OR IGNORE INTO indexes VALUES(?,?,?)", (*identity, encoded))
                stored = cache.execute("SELECT result FROM indexes WHERE parser=? AND source_sha=?", identity).fetchone()[0]
                if stored != encoded:
                    raise ValueError("conflicting local index for the same source and parser")
        return {"job_id": envelope["job_id"], **result}

    def project(self, source):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "index.tsv"
            quarantine = Path(folder) / "rejected.json"
            count = 0
            with path.open("w", encoding="ascii", newline="\n") as out, quarantine.open("wb") as errors:
                # Retain the previous canonical JSON array byte-for-byte without
                # accumulating one Python dict per rejected line.
                errors.write(b"[")

                def reject(row):
                    nonlocal count
                    if count:
                        errors.write(b",")
                    errors.write(canonical(row).rstrip(b"\n"))
                    count += 1

                for line, (year, hostname) in captures(source, on_reject=reject):
                    out.write(f"{line}\t{year}\t{hostname}\n")
                errors.write(b"]\n")
            ref = None
            if count and quarantine.stat().st_size > local_queue.MAX_OBJECT:
                with quarantine.open("rb") as src:
                    _, ref, _ = local_queue.publish_queue(self.store, Path(folder) / "part",
                                                          iter(lambda: src.read(1024 * 1024), b""))
            elif count:
                ref = self.store.put(quarantine)
            return {"index": self.store.put(path), "rejected": count, "quarantine": ref}


def ensure_delivery(store, job, receipt):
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
                if (store.path / store.key(obj)).stat().st_size != obj["bytes"]:
                    raise ValueError("retained projection object has an unexpected size")
    except FileNotFoundError:
        edge = EdgeActivities(store)
        delivery = {"schema": "local-shared-delivery-v2", "job": job,
                    "indexes": [edge.index(source) for source in job["inputs"]]}
        if store.put_json(delivery) != ref:
            raise ValueError("rebuilt delivery differs from its committed identity")


def _query_rows(cursor):
    while batch := cursor.fetchmany(4096):
        yield from batch


def _indexed_rows(path, positions):
    # Both streams are ordered by the original 1-based physical line number.
    # Read only through the last requested line and parse only selected rows.
    with path.open(encoding="utf-8") as source:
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
        for ordinal, row in _indexed_rows(local_path(store, ref), positions):
            yield canonical({**row, "source_id": material["source_id"], "origin_family": material["origin_family"],
                             "source_ref": ref, "source_sha256": ref["sha256"], "record_line": ordinal,
                             "validation_status": "pending_review"})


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
            with duckdb.connect() as db, tempfile.TemporaryDirectory() as folder:
                db.execute("CREATE TEMP TABLE captures(shard INTEGER, line INTEGER, year INTEGER, hostname VARCHAR)")
                for i, (source, index) in enumerate(zip(job["inputs"], task["indexes"], strict=True)):
                    if index["job_id"] != source["job_id"]:
                        raise ValueError("index belongs to another shard")
                    path = local_path(self.store, index["index"])
                    if index["index"]["bytes"]:
                        db.execute("""INSERT INTO captures SELECT ?, * FROM read_csv(?, header=false,
                            auto_detect=false, delim='\t', columns={'line':'INTEGER','year':'INTEGER','hostname':'VARCHAR'})""",
                                   [i, str(path)])
                db.execute("CREATE TEMP TABLE targets AS SELECT DISTINCT year,hostname FROM captures")
                snapshot = select_residual(db, Path(self.config["baseline"]), Path(self.config["audit"]),
                                           Path(self.config["model"]), ledger,
                                           baseline_index=self.root / "baseline-index")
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
