"""Index local CDXJ rows once and export only the exact baseline residual."""
import hashlib
import json
import sqlite3
import tempfile
from pathlib import Path

from temporalio import activity

from .core import audit_binding, canonical, sha
from .edge_transfer import MAX_SHARD, captures, select_residual
from .jobs import job_id, validate_job
from .sources import records
from .store import Store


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


class EdgeActivities:
    def __init__(self, store):
        self.store = store

    @activity.defn(name="local_index_v2")
    def index(self, envelope: dict) -> dict:
        job = self.store.get_json(envelope["job_ref"])
        validate_job(job, "compute")
        if (envelope["operation"] != "discover" or envelope["job_id"] != job_id(job) or job["format"] != "cdxj"
                or job["gzip"] or job["input"]["bytes"] > MAX_SHARD):
            raise ValueError("expected a bounded plain CDXJ shard")
        source = local_path(self.store, job["input"])
        rejected = []
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "index.tsv"
            with path.open("w", encoding="ascii", newline="\n") as out:
                for line, (year, hostname) in captures(source, rejected=rejected):
                    out.write(f"{line}\t{year}\t{hostname}\n")
            return {"job_id": envelope["job_id"], "index": self.store.put(path), "rejected": len(rejected),
                    "quarantine": self.store.put_json(rejected) if rejected else None}


class HubActivities:
    def __init__(self, config):
        self.config = config
        self.root = Path(config["state"])
        self.store = Store(str(self.root / "store"))

    @activity.defn(name="local_finish_v2")
    def finish(self, task: dict) -> dict:
        import duckdb

        job = task["job"]
        key = job_id(job)
        with sqlite3.connect(self.root / "receipts.sqlite", timeout=30) as receipts:
            receipts.execute("""CREATE TABLE IF NOT EXISTS receipts(
                job TEXT PRIMARY KEY, delivery TEXT NOT NULL, receipt TEXT NOT NULL)""")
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
                                           Path(self.config["model"]), ledger)
                if snapshot != job["snapshot"]:
                    raise ValueError("ledger snapshot changed during selection")
                keys = db.execute("SELECT * FROM residual ORDER BY year,hostname").fetchall()
                queue = Path(folder) / "pending.jsonl"
                rows = 0
                with queue.open("wb") as out:
                    for i, source in enumerate(job["inputs"]):
                        lines = {n for n, in db.execute("""SELECT line FROM captures JOIN residual
                                  USING(year,hostname) WHERE shard=?""", [i]).fetchall()}
                        if not lines:
                            continue
                        material = self.store.get_json(source["job_ref"])
                        ref = material["input"]
                        parsed = records(local_path(self.store, ref), "cdxj", cdxj_lines=lines)
                        for ordinal, row, error in parsed:
                            if error:
                                raise ValueError(f"indexed row {ordinal}: {error}")
                            out.write(canonical({**row, "source_id": material["source_id"],
                                      "origin_family": material["origin_family"], "source_ref": ref,
                                      "source_sha256": ref["sha256"], "record_line": ordinal,
                                      "validation_status": "pending_review"}))
                            lines.remove(ordinal)
                            rows += 1
                        if lines:
                            raise ValueError("missing indexed source lines")
                receipt = {"schema": "local-transfer-ack-v1", "job": key, "snapshot": snapshot,
                           "delivery": self.store.put_json({"schema": "local-shared-delivery-v2", **task}),
                           "pending_queue": self.store.put(queue), "requested_keys": len(keys),
                           "requested_keys_sha256": hashlib.sha256(b"".join(canonical(k) for k in keys)).hexdigest(),
                           "original_rows": rows, "quarantined_rows": sum(x["rejected"] for x in task["indexes"]),
                           "qualified_new_eed": None}
            receipts.execute("BEGIN IMMEDIATE")
            check_snapshot(self.config, snapshot)
            receipts.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?)", (key, job_id(task), canonical(receipt).decode()))
            saved = json.loads(receipts.execute(query, (key,)).fetchone()[0])
            if saved != receipt:
                raise ValueError("conflicting receipt for the same job")
        return receipt
