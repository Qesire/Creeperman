"""Read published A and original EED without task state. No restore, award or write.

Use --cold only for an immutable Windows daily pull. The two fingerprints
compare like revisions. They cannot certify provenance or current usability.
"""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from creeperman.d140 import windows_ledger as ledger
from creeperman.d140.windows_ledger import check


def reconcile(db, pointer):
    """One pinned read. Include carried keys in A, never in new earnings."""
    check(ledger.matches(db, pointer), "not a completed publication")
    revision = pointer["revision"]
    members, first = sha256(), sha256()
    counts, values = Counter(), defaultdict(Decimal)
    prior = earned = 0
    rows = db.execute("""
        SELECT s.hostname,s.year,s.first_batch,s.prior,s.weight,p.revision,u.created,b.node_id,b.prior
        FROM discovery_seen s JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch
        LEFT JOIN source_reviewed_publications u ON u.revision=p.revision
        LEFT JOIN discovery_batches b ON b.id=s.first_batch
        WHERE p.revision<=? ORDER BY s.hostname,s.year""", (revision,))
    for name, year, batch, old, weight, rev, at, owner, original in rows:
        check(old in (0, 1) and original == old and at is not None, "missing or different first batch")
        members.update(ledger.canonical([name, year]))
        first.update(ledger.canonical([name, year, batch, old, weight, rev, at, owner]))
        if old:
            prior += 1
        else:
            counts[batch] += 1
            values[batch] += Decimal(weight)
            earned += 1
    check(prior + earned == pointer["host_years"] and members.hexdigest() == pointer["membership_sha256"],
          "first keys do not reproduce published membership")
    total, batches = Decimal(0), 0
    for batch, value, count in db.execute("""
            SELECT b.id,b.net_eed,b.new_count FROM discovery_batches b
            JOIN source_reviewed_publication_batches p ON p.batch_id=b.id WHERE p.revision<=?""", (revision,)):
        amount = Decimal(value)
        check(count == counts.pop(batch, 0) and amount == values.pop(batch, Decimal(0)),
              "first credits differ from original batch")
        total += amount
        batches += 1
    check(not counts and not values, "missing batch totals")
    seen = db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0]
    return dict(revision=revision, published=prior+earned, prior=prior, first_credits=earned,
                original_eed=str(total), first_batches=batches, unpublished_keys=seen-prior-earned,
                membership_sha256=members.hexdigest(), first_sha256=first.hexdigest())


def inspect(root, *, cold=False):
    root = root.resolve()
    pointer = ledger.parse(root/"current-reviewed.json")
    frozen = ledger.parse(root/"frozen.json")
    check(frozen["data_kind"] == "recorded", "wrong data kind")
    names = ledger.members(pointer, frozen["authority"]["id"])
    uri = (root/"ledger.sqlite").as_uri() + "?mode=ro"
    if cold:
        check(not (root/"ledger.sqlite-wal").exists(), "expected a sealed daily pull")
        receipt = ledger.parse(root/"verified.json")
        check(receipt["schema"] == ledger.FORMAT and receipt["day"] == root.name
              and receipt["proof"] == ledger.verify(root, pointer["authority"]), "invalid daily pull")
        uri += "&immutable=1"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        report = reconcile(db, pointer)
    if not cold:
        check(ledger.digest(root/pointer["ledger"]) == pointer["sha256"] and
              ledger.digest(root/names[-1]) == pointer["delta_sha256"], "publication bytes differ")
    check(ledger.parse(root/names[0]) == pointer, "publication moved, retry against one revision")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("authority", type=Path)
    parser.add_argument("--cold", action="store_true", help="sealed daily pull only")
    args = parser.parse_args()
    print(json.dumps(inspect(args.authority, cold=args.cold), sort_keys=True))
