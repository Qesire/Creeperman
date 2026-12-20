"""Publish local settlement facts without exporting evidence, exact keys or B/A.

The trusted operator transports the digest independently of the file. There
is no remote write or reward RPC on the collection control plane.
"""
from __future__ import annotations

import hashlib
import math
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

from ..competition_cycle import eed_units
from ..core import sha
from ..locking import collector_lock
from .common import (
    decode,
    digest,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync,
    uid,
    wire,
)


def _rows(db, authority):
    # Attribute each net exact key to its first settlement only. Superseded
    # interpretations may own that award, but never supply a second vote.
    db.executescript("""
        CREATE TABLE outcomes AS SELECT batch_id,version,result,
            json_extract(result,'$.settlement_id') settlement FROM pc.reviews;
        CREATE UNIQUE INDEX settlement_owner ON outcomes(settlement) WHERE settlement IS NOT NULL;
        CREATE INDEX reviews_by_batch ON outcomes(batch_id);
        CREATE TABLE credits AS SELECT o.batch_id,s.weight,count(*) n FROM ledger.discovery_seen s
            JOIN outcomes o ON o.settlement=s.first_batch WHERE s.prior=0 GROUP BY o.batch_id,s.weight;
        CREATE INDEX credits_by_batch ON credits(batch_id);
    """)
    query = """SELECT i.batch_id,i.entry,i.receipt,i.result,i.state FROM pc.incoming i
        WHERE EXISTS(SELECT 1 FROM outcomes o WHERE o.batch_id=i.batch_id) ORDER BY i.batch_id"""
    for bid, entry, receipt, current, state in db.execute(query):
        require(state == "PROCESSED", "finish pending re-review before exporting learning feedback")
        result = decode(current)
        version = digest(result["review_version"])
        require(db.execute("SELECT 1 FROM outcomes WHERE batch_id=? AND version=? AND result=?",
                           (bid, version, current)).fetchone(), "missing current review")
        task = decode(entry)["task"]
        versions = millis = keys = units = 0
        for raw, in db.execute("SELECT result FROM outcomes WHERE batch_id=?", (bid,)):
            past = decode(raw)
            require(past["authority"] == authority and past["batch_id"] == bid, "wrong learning authority")
            versions += 1
            millis += integer(math.ceil(past["review_s"] * 1000))
        for weight, n in db.execute("SELECT weight,n FROM credits WHERE batch_id=?", (bid,)):
            keys += n
            units += eed_units(weight) * n
        if result["rejected"]:
            status = "parser_rejection"
        elif result["gaps"] or result["undated"] or result["pending_keys"]:
            status = "evidence_gap"
        elif result["state"] == "no_observations" and not result["observations"] and not keys:
            status = "no_observations"
        elif result["state"] != "settled" or not result.get("settlement_id"):
            status = "awaiting_review"
        else:
            status = "settled"
        row = {"batch_id": bid, "task_id": task["task_id"], "receipt_id": decode(receipt)["receipt_id"],
               "version": version, "reviews": versions, "review_ms": millis, "status": status,
               "net_keys": keys, "units": units}
        if "source_links" in result:
            row["native"] = {k: result[k] for k in ("observations", "dated_keys", "qualified_keys", "source_links")}
            row["native"]["latest_review_ms"] = math.ceil(result["review_s"] * 1000)
        yield row


def export(inbox, output):
    from .local import checkpoint_assets
    from .trial import _authority
    root, dest = inbox.root, Path(output)
    receipt = Path(str(dest) + ".receipt.json")
    require(not dest.exists() and not receipt.exists(), "use a new feedback path")
    stage = mkdir(dest.parent) / (uid() + ".part")
    totals, counts, checksum = Counter(), Counter(), hashlib.sha256()
    try:
        with (collector_lock(root / "settlement"), closing(sqlite3.connect("", uri=True)) as db,
              stage.open("xb") as stream):
            db.execute("ATTACH DATABASE ? AS pc", (inbox.path.resolve().as_uri() + "?mode=ro",))
            ledger = root / "authority" / "ledger.sqlite"
            db.execute("ATTACH DATABASE ? AS ledger", (ledger.resolve().as_uri() + "?mode=ro",))
            require(not db.execute("SELECT 1 FROM pc.settlement_round").fetchone(), "unfinished settlement")
            if inbox.kind == "recorded":
                require(inbox.vault and not db.execute("SELECT 1 FROM pc.reviews WHERE backup IS NULL").fetchone(),
                        "finish cold backup before exporting recorded feedback")
            for _ in checkpoint_assets(root, inbox.kind):
                pass
            authority = _authority(db, root)
            schema = "d140.feedback.v1"
            for row in _rows(db, authority["authority"]):
                if "native" in row:
                    schema = "d140.feedback.v2"
                data = wire(row) + b"\n"
                stream.write(data)
                checksum.update(data)
                counts[row["status"]] += 1
                for key in ("reviews", "net_keys", "units"):
                    totals[key] += row[key]
            require(counts and totals["net_keys"] == authority["net_keys"]
                    and totals["units"] == eed_units(authority["net_eed"]), "missing or unaccounted learning receipts")
            sync(stream)
            header = {"schema": schema, "consumer": inbox.consumer, "data_kind": inbox.kind,
                      "authority": authority["authority"], "revision": authority["revision"],
                      "version": db.execute("SELECT version FROM pc.reviews ORDER BY rowid DESC LIMIT 1").fetchone()[0],
                      "freeze": sha(root / "authority/frozen.json"), "reviewed": authority["reviewed_sha256"],
                      "sha256": checksum.hexdigest(), "bytes": stream.tell(), "batches": sum(counts.values()),
                      "status": dict(counts), **totals}
        publish(stage, dest)
        save(receipt, header)
        return {**header, "receipt_sha256": sha(receipt)}
    finally:
        stage.unlink(missing_ok=True)
