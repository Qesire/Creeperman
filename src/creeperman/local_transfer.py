"""Local deployment of an exact CDXJ transfer using immutable Store objects."""
import gzip
import hashlib
import json
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from temporalio import activity

from .core import YEARS, audit_binding, canonical, sha
from .edge_transfer import MAX_SHARD, captures, hub_select, key_message, read_keys, requested_rows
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


def source_object(store, envelope, tmp):
    job = store.get_json(envelope["job_ref"])
    validate_job(job, "compute")
    if (envelope["operation"] != "discover" or envelope["job_id"] != job_id(job) or job["format"] != "cdxj"
            or job["gzip"] or job["input"]["bytes"] > MAX_SHARD):
        raise ValueError("expected a bound plain CDXJ discovery shard of at most 16 MiB")
    return job, store.materialize(job["input"], tmp / "source.cdxj")


def put_bytes(store, tmp, name, data):
    path = tmp / name
    path.write_bytes(data)
    return store.put(path)


def object_bytes(store, tmp, name, ref):
    return store.materialize(ref, tmp / name).read_bytes()


def verify_rows(source, packet, wanted, output, material):
    """Check the decoded packet against the retained carrier while writing the review queue."""
    offered, rejected = set(), []
    count = 0
    with (closing(records(source, "cdxj")) as parsed, source.open(encoding="utf-8", newline="") as original,
          gzip.open(packet, "rb") as incoming):
        current = next(parsed, None)
        for ordinal, line in enumerate(original, 1):
            if current is None or ordinal != current[0]:
                continue
            _, row, error = current
            current = next(parsed, None)
            if error or row["observed_year"] not in YEARS:
                rejected.append({"line": ordinal, "reason": error or "outside the core years"})
                continue
            key = (row["observed_year"], row["hostname"])
            offered.add(key)
            if key in wanted:
                expected = f"{ordinal}\t{line}".encode("utf-8")
                if incoming.read(len(expected)) != expected:
                    raise ValueError("selected rows differ from the retained original")
                output.write(canonical({**row, "source_id": material["source_id"],
                                        "origin_family": material["origin_family"], "source_ref": material["input"],
                                        "source_sha256": material["input"]["sha256"], "record_line": ordinal,
                                        "validation_status": "pending_review"}))
                count += 1
        if current is not None or incoming.read(1) or not wanted <= offered:
            raise ValueError("unexpected trailing rows or uncovered request")
    return count, offered, rejected


class EdgeActivities:
    def __init__(self, store):
        self.store = store

    @activity.defn(name="local_offer_v1")
    def offer(self, envelope: dict) -> dict:
        with tempfile.TemporaryDirectory() as folder:
            tmp = Path(folder)
            _, src = source_object(self.store, envelope, tmp)
            rejected = []
            keys = {key for _, key in captures(src, rejected=rejected)}
            return {"keys": put_bytes(self.store, tmp, "keys", key_message(keys)),
                    "quarantine": put_bytes(self.store, tmp, "quarantine", canonical(rejected))}

    @activity.defn(name="local_pack_v1")
    def pack(self, request: dict) -> dict:
        with tempfile.TemporaryDirectory() as folder:
            tmp = Path(folder)
            _, src = source_object(self.store, request["input"], tmp)
            wanted = read_keys(object_bytes(self.store, tmp, "requested", request["wanted"]))
            rejected = []
            packed, count = requested_rows(src, wanted, rejected=rejected)
            if canonical(rejected) != object_bytes(self.store, tmp, "quarantine", request["offer"]["quarantine"]):
                raise ValueError("source quarantine differs from offer")
            return {"request_sha256": job_id(request), "rows": count,
                    "body": put_bytes(self.store, tmp, "rows", packed)}


class HubActivities:
    def __init__(self, config):
        self.config = config
        self.root = Path(config["state"])
        self.store = Store(str(self.root / "store"))

    @activity.defn(name="local_select_v1")
    def select(self, task: dict) -> list:
        job = task["job"]
        ledger = check_snapshot(self.config, job["snapshot"])
        with tempfile.TemporaryDirectory() as folder:
            tmp = Path(folder)
            offers = [object_bytes(self.store, tmp, f"offer-{i}", offer["keys"]) for i, offer in enumerate(task["offers"])]
            wanted, snapshot = hub_select(offers, Path(self.config["baseline"]), Path(self.config["audit"]),
                                          Path(self.config["model"]), ledger)
            if snapshot != job["snapshot"]:
                raise ValueError("ledger changed during selection")
            requests = []
            for i, (source, ref, offer) in enumerate(zip(job["inputs"], task["offers"], offers, strict=True)):
                keys = read_keys(offer) & wanted
                requests.append({"input": source, "offer": ref, "snapshot": snapshot,
                                 "wanted": put_bytes(self.store, tmp, f"want-{i}", key_message(keys))})
            return requests

    @activity.defn(name="local_accept_v1")
    def accept(self, task: dict) -> dict:
        job = task["job"]
        run_key = job_id(job)
        # A retried delivery can recover a COMMITTED acknowledgement even if A
        # has advanced since then. Never reuse it for another snapshot or result.
        delivery = job_id(task)
        with sqlite3.connect(self.root / "receipts.sqlite", timeout=30) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS receipts(
                job TEXT PRIMARY KEY, delivery TEXT NOT NULL, receipt TEXT NOT NULL)""")
            prior = db.execute("SELECT delivery,receipt FROM receipts WHERE job=?", (run_key,)).fetchone()
            if prior:
                if prior[0] != delivery:
                    raise ValueError("conflicting delivery for the same job")
                return json.loads(prior[1])

            check_snapshot(self.config, job["snapshot"])
            with tempfile.TemporaryDirectory() as folder:
                queue = Path(folder) / "pending.jsonl"
                all_keys = set()
                rows = 0
                quarantined = 0
                with queue.open("wb") as output:
                    for i, (source, request, packet) in enumerate(zip(job["inputs"], task["requests"], task["packets"], strict=True)):
                        tmp = Path(folder) / str(i)
                        tmp.mkdir()
                        if (request["input"] != source or request["snapshot"] != job["snapshot"]
                                or packet["request_sha256"] != job_id(request)):
                            raise ValueError("result does not match request")
                        material, src = source_object(self.store, source, tmp)
                        wanted = read_keys(object_bytes(self.store, tmp, "wanted", request["wanted"]))
                        offer = read_keys(object_bytes(self.store, tmp, "offer", request["offer"]["keys"]))
                        packed = self.store.materialize(packet["body"], tmp / "packed")
                        count, checked, rejected = verify_rows(src, packed, wanted, output, material)
                        if checked != offer or count != packet["rows"]:
                            raise ValueError("source offer or packet row count mismatch")
                        if canonical(rejected) != object_bytes(self.store, tmp, "quarantine", request["offer"]["quarantine"]):
                            raise ValueError("source quarantine does not match the retained original")
                        quarantined += len(rejected)
                        all_keys.update(wanted)
                        rows += count
                manifest = self.store.put_json({"schema": "local-transfer-delivery-v1", **task})
                key_hash = hashlib.sha256(b"".join(canonical([y, h]) for y, h in sorted(all_keys))).hexdigest()
                receipt = {"schema": "local-transfer-ack-v1", "job": run_key, "snapshot": job["snapshot"],
                           "delivery": manifest, "pending_queue": self.store.put(queue), "requested_keys": len(all_keys),
                           "requested_keys_sha256": key_hash, "original_rows": rows, "quarantined_rows": quarantined,
                           "qualified_new_eed": None}
            db.execute("BEGIN IMMEDIATE")
            check_snapshot(self.config, job["snapshot"])
            db.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?)", (run_key, delivery, canonical(receipt).decode()))
            saved = db.execute("SELECT delivery,receipt FROM receipts WHERE job=?", (run_key,)).fetchone()
            if saved[0] != delivery or json.loads(saved[1]) != receipt:
                raise ValueError("conflicting receipt at commit")
            db.commit()
        return receipt
