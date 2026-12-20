"""Private transfer of verified original parser results with real discovery links."""
from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

from ..core import canonical, sha
from ..locking import collector_lock
from . import native, transported
from .common import (
    checked,
    database,
    decode,
    digest,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync,
    uid,
)
from .evidence import records


def reassemble(inbox, attempt, directory):
    """Recheck every received byte and the full original parser digest, in native order."""
    identifier(attempt)
    with database(inbox.path) as db:
        rows = db.execute("""SELECT entry,receipt,state FROM incoming
            WHERE json_extract(entry,'$.manifest.attempt_id')=?
            ORDER BY json_extract(entry,'$.manifest.subbatch_index')""", (attempt,)).fetchall()
    entries = [decode(r["entry"]) for r in rows]
    manifests = [e["manifest"] for e in entries]
    require(entries and native.is_native(entries[0]["task"]), "no document for this attempt")
    binding = native.validate_sequence(manifests)
    original, node = entries[0]["task"], manifests[0]["node_id"]
    result = binding["result"]
    folder = mkdir(directory)
    dest = folder / (digest(result["sha256"]) + ".jsonl")
    temp = folder / (uid() + ".part")
    proof, receipts = {}, []
    try:
        hasher = hashlib.sha256()
        with temp.open("xb") as out:
            for row, entry, m in zip(rows, entries, manifests, strict=True):
                inbox._validate(entry)
                require(row["state"] == "PROCESSED" and entry["task"] == original, "unconfirmed document frame")
                delivery = decode(inbox.receipt_path(m["batch_id"]).read_bytes())
                receipt = decode(row["receipt"])
                require(delivery["consumer_id"] == inbox.consumer and delivery["entry"] == entry
                        and delivery["receipt"] == receipt and receipt["sha256"] == m["payload_sha256"]
                        and receipt["batch_id"] == m["batch_id"] and receipt["node_id"] == node,
                        "unbound document receipt")
                receipts.append({"batch_id": m["batch_id"], "receipt_id": identifier(receipt["receipt_id"])})
                file = inbox.root / "evidence" / (m["batch_id"] + ".ndjson.zst")
                for record in records(file, original, m, inbox.limits, proof=proof):
                    data = canonical(record)
                    hasher.update(data)
                    out.write(data)
            require(hasher.hexdigest() == result["sha256"] and out.tell() == result["bytes"],
                    "whole parser result mismatch")
            sync(out)
        if dest.exists():
            checked(dest, result["bytes"], result["sha256"])
        else:
            publish(temp, dest)
    finally:
        temp.unlink(missing_ok=True)
    task = native.execution_task(original, binding["input"], binding["url"])
    return {"data_kind": inbox.kind, "job": attempt, "worker": node, "task": task, "manifest": proof["parser"],
            "receipts": receipts, "task_id": original["task_id"], "raw_cache": transported.location(node, task["input"])}


def export(inbox, directory, *, limit=32):
    """Incremental, content-addressed private handoff. A rescan never mutates evidence."""
    root = mkdir(directory)
    journal = root / "exports.sqlite"
    with (collector_lock(inbox.root / "settlement"), collector_lock(root / "export"),
          closing(sqlite3.connect(journal.resolve().as_uri(), uri=True)) as db):
        db.execute("CREATE TABLE IF NOT EXISTS sent(attempt TEXT PRIMARY KEY,receipt TEXT)")
        db.execute("ATTACH DATABASE ? AS pc", (inbox.path.resolve().as_uri() + "?mode=ro",))
        # Wait for the first and last and every intermediate packet. A
        # recovery attempt with its own complete sequence remains eligible.
        rows = db.execute("""SELECT json_extract(entry,'$.manifest.attempt_id') attempt
            FROM pc.incoming WHERE json_extract(entry,'$.manifest.binding') IS NOT NULL
            AND NOT EXISTS(SELECT 1 FROM sent WHERE sent.attempt=json_extract(entry,'$.manifest.attempt_id'))
            GROUP BY 1 HAVING min(state='PROCESSED') AND sum(json_extract(result,'$.source_links'))>0
                AND max(json_extract(entry,'$.manifest.next_cursor'))=2
                AND max(json_extract(entry,'$.manifest.subbatch_index'))+1=count(*)
            ORDER BY min(received),1 LIMIT ?""", (integer(limit, 1, 1000),)).fetchall()
        emitted = []
        for attempt, in rows:
            item = reassemble(inbox, attempt, root / "results")
            require(item["manifest"]["stats"]["source_links"] > 0, "missing discovery link")
            receipt = root / (attempt + ".receipt.json")
            save(receipt, {"schema": "d140.links.v1", "consumer": inbox.consumer, "item": item})
            checksum = sha(receipt)
            with db:
                db.execute("INSERT INTO sent VALUES(?,?)", (attempt, checksum))
            emitted.append({"attempt": attempt, "sha256": checksum})
    return {"emitted": emitted, "data_kind": inbox.kind}


def receive(producer, receipt, checksum, *, max_records=1024):
    """The trusted digest and parser references are independent of any submitted path."""
    receipt = Path(receipt)
    require(not receipt.is_symlink() and receipt.stat().st_size < 4 * 1024 * 1024, "bad handoff receipt")
    data = receipt.read_bytes()
    require(hashlib.sha256(data).hexdigest() == digest(checksum), "untrusted handoff receipt")
    body = decode(data)
    item = body["item"]
    require(body["schema"] == "d140.links.v1" and item["data_kind"] == producer.kind and item["receipts"],
            "wrong link transfer")
    digest(item["task_id"])
    identifier(item["job"])
    ref = item["manifest"]["result"]
    submitted = receipt.parent / "results" / (digest(ref["sha256"]) + ".jsonl")
    # Discovery metadata may continue referring to this parser result after
    # the transfer directory is unmounted. Store one verified private copy.
    from .vault import _copy
    dest = mkdir(producer.state / "links") / submitted.name
    if not dest.exists():
        _copy(submitted, dest, ref)
    checked(dest, ref["bytes"], ref["sha256"])
    item["result_path"] = dest
    try:
        while True:
            result = producer.handoff(item, max_records=max_records)
            if result["complete"]:
                return result
    finally:
        producer.close()
