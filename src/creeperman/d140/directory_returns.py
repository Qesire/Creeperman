"""Feed published marginal pairs back to the directory ranker on the private host.

Only the existing growth journal can change. Never write to the ledger, the
processed inbox, the Frontier or either approval queue.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from . import directory_watch, portal, proposal_overlap
from .common import database, decode, digest, fingerprint, integer, require, sha, wire
from .directory_growth import SCHEMA


def published(root, after):
    """Bind positive first credits to the exact source, batch and reviewed row."""
    authority = root / "authority"
    freeze = sha(authority / "frozen.json")
    with portal.readonly(authority / "ledger.sqlite") as ledger:
        rows = ledger.execute("""
            SELECT c.approval, c.batch_id, p.revision, s.year, s.hostname, s.weight
            FROM d140_edition_credit c
            JOIN source_reviewed_publication_batches j USING(batch_id)
            JOIN source_reviewed_publications p ON j.revision=p.revision
            JOIN discovery_seen s ON s.first_batch=c.batch_id
            WHERE p.revision>? AND s.prior=0 ORDER BY p.revision, c.approval, s.year, s.hostname
        """, (integer(after),)).fetchall()
    grouped = defaultdict(list)
    for approval, settlement, revision, year, host, weight in rows:
        grouped[approval, settlement, revision].append((year, host, Decimal(weight)))
    for (approval, settlement, revision), credits in grouped.items():
        folder = authority / "edition-reviews" / digest(approval)
        result = decode((folder / "settled.json").read_bytes())
        plan = decode((folder / "approved.json").read_bytes())
        require(approval == fingerprint(plan) == result["approval"] and plan["batch"] == result["batch"]
                and result["settlement"] == settlement and result["new_count"] == len(credits)
                and Decimal(result["net_eed"]) == sum(w for _, _, w in credits), "unverified publication")
        if not all("original_verification" in e["witness"] for e in plan["entries"]):
            continue
        require(plan["freeze"] == freeze and plan["kind"] == "recorded", "different review authority")
        for year, host, weight in credits:
            if weight <= 0:
                continue
            matches = [e for e in plan["entries"] if e["selector"]["hostname"] == host]
            require(len(matches) == 1 and plan["spec"]["edition_year"] == year, "ambiguous award")
            entry = matches[0]
            proposal = dict(year=year, selector=entry["selector"], witness=entry["witness"])
            (_, url, pin), _, pair = proposal_overlap._entry(proposal)
            proof = entry["witness"]["original_verification"]
            require((url, pin) == (proof["url"], proof["sha256"]) and pair == (year, host),
                    "different directory proof")
            yield plan["batch"], proof["provider"], proposal


def update(db, frontier, root, credits):
    """Reuse the acknowledged segment and debit checks. A replay adds no pairs."""
    require(db.in_transaction and db.execute("SELECT value FROM identity WHERE name='growth'").fetchone()[0]
            == wire([SCHEMA, "recorded"]), "expected recorded growth transaction")
    by_attempt = defaultdict(list)
    with portal.readonly(frontier) as hub:
        for batch, provider, entry in credits:
            row = hub.execute("SELECT attempt_id FROM batches WHERE batch_id=?", (batch,)).fetchone()
            require(row, "missing published batch")
            aid = row[0]
            debit = db.execute("SELECT provider,original FROM debits WHERE aid=?", (aid,)).fetchone()
            require(debit and tuple(debit) == (provider, fingerprint(entry["witness"]["source_url"])),
                    "publication outside the paid history")
            by_attempt[aid].append(entry)
        hub.commit()
        changed = 0
        for aid, entries in by_attempt.items():
            # Send a complete set of reviews per original, independent of plan order.
            entries.sort(key=fingerprint)
            changed += directory_watch._attempt(db, hub, aid, root / "evidence", entries)
            require(db.execute("SELECT reviewed FROM debits WHERE aid=?", (aid,)).fetchone()[0]
                    == fingerprint(entries), "unconfirmed directory review")
        return dict(originals=len(by_attempt), updated=changed, pairs=sum(map(len, by_attempt.values())))


def prepare(growth, frontier, root, credits):
    """Do the expensive evidence replay off the live growth write lock."""
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(":memory:")) as copy:
        copy.row_factory = sqlite3.Row
        with portal.readonly(growth) as live:
            live.backup(copy)
        before = {r[0]: tuple(r[1:]) for r in copy.execute(
            "SELECT aid,signature,reviewed FROM debits WHERE objects=1")}
        copy.execute("BEGIN IMMEDIATE")
        counts = update(copy, frontier, root, credits)
        changes = [(aid, sig, token) for aid, sig, token in copy.execute(
            "SELECT aid,signature,reviewed FROM debits WHERE reviewed IS NOT NULL")
            if before[aid] == (sig, None)]
        require(len(changes) == counts["updated"], "conflicting return history")
        pairs = []
        for _, provider, entry in credits:
            pair = fingerprint(proposal_overlap._entry(entry)[2])
            seen = copy.execute("SELECT first_seen FROM pairs WHERE provider=? AND pair=?",
                                (provider, pair)).fetchone()
            require(seen, "missing verified return")
            pairs.append((provider, pair, seen[0]))
        return counts, changes, pairs


def apply(growth, prepared):
    counts, changes, pairs = prepared
    with database(growth, write=True) as db:
        for aid, sig, token in changes:
            require(db.execute("""UPDATE debits SET reviewed=? WHERE aid=? AND signature=?
                                  AND objects=1 AND reviewed IS NULL""", (token, aid, sig)).rowcount == 1,
                    "concurrent growth change")
        db.executemany("""INSERT INTO pairs VALUES(?,?,?) ON CONFLICT(provider,pair)
                          DO UPDATE SET first_seen=min(first_seen,excluded.first_seen)""", pairs)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inbox", type=Path, required=True)
    parser.add_argument("--frontier", type=Path, required=True)
    parser.add_argument("--growth", type=Path, required=True)
    parser.add_argument("--after-revision", type=int, required=True)
    args = parser.parse_args()
    require(args.growth.is_file(), "expected existing growth database")
    credits = list(published(args.inbox, args.after_revision))
    prepared = prepare(args.growth, args.frontier, args.inbox, credits)
    result = apply(args.growth, prepared)
    print(wire(result).decode())


if __name__ == "__main__":
    main()
