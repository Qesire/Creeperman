"""Read-only reconciliation of an original annual ID range against published first credits.

Only aggregates go to stdout. A local caller can stream the classification of
individual queue IDs with emit. Origin timestamps date the review receipt, not
the insert into origins. A matching publication year is a review lead only.
"""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime
from decimal import Decimal
from functools import lru_cache
from hashlib import sha256
from itertools import groupby
import json
from pathlib import Path
import re
import sqlite3
import sys
import time

from creeperman.d140.annual_fair import _source_year


TARGETS = """
SELECT t.id,t.hostname,t.year,t.state,t.created,t.first_seen,t.due,t.attempts,
       s.first_batch,s.weight,s.prior,p.revision,
       CASE WHEN p.revision<=? THEN EXISTS(
           SELECT 1 FROM book.discovery_covered k WHERE k.hostname=t.hostname AND k.year=t.year)
       ELSE 0 END AS covered,
       EXISTS(SELECT 1 FROM net.attempts a INDEXED BY annual_origin
              WHERE a.hostname=t.hostname AND a.year=t.year) AS reserved
FROM targets t LEFT JOIN book.discovery_seen s ON s.hostname=t.hostname AND s.year=t.year
LEFT JOIN book.source_reviewed_publication_batches p ON p.batch_id=s.first_batch
WHERE t.id BETWEEN ? AND ? ORDER BY t.id"""
ORIGINS = """SELECT target,batch,version,line,literal,sha256 FROM origins
             WHERE target BETWEEN ? AND ? ORDER BY target"""
HEX = re.compile("[0-9a-f]{64}")
PERIODS = ("available_at_creation", "later_by_first_anchor", "between_anchors", "after_second_anchor")


def _time(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("missing observation timezone")
    return stamp.timestamp()


def _receipt(db, authority, batch, version):
    row = db.execute("""SELECT r.rowid,r.processed,r.result,i.receipt,i.node_id,i.entry,
              i.state='PROCESSED' AND i.result=r.result AND i.acked IS NOT NULL AS active
        FROM box.reviews r JOIN box.incoming i USING(batch_id)
        WHERE r.batch_id=? AND r.version=?""", (batch, version)).fetchone()
    if not row:
        return None
    try:
        result, receipt, entry = map(json.loads, (row["result"], row["receipt"], row["entry"]))
        manifest = entry["manifest"]
        if not (result["authority"] == authority and result["review_version"] == version
                and result["batch_id"] == receipt["batch_id"] == manifest["batch_id"] == batch
                and receipt["node_id"] == manifest["node_id"] == row["node_id"]
                and receipt["receipt_id"] and receipt["sha256"] == manifest["payload_sha256"]
                and row["processed"] is not None and all(HEX.fullmatch(v) for v in
                    (batch, version, receipt["sha256"]))):
            return None
        original = ((manifest.get("binding") or {}).get("input") or {}).get("sha256")
        task = entry["task"]
        return (row["rowid"], row["processed"], bool(row["active"]), task.get("origin_family"), _source_year(task),
                original if HEX.fullmatch(original or "") else None)
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def _first_proof(db, row):
    """First receipt only. A later repair cannot reattribute historical revenue."""
    if row["prior"]:
        return "prior", None
    raw = db.execute("""SELECT min(record) FROM book.discovery_reviewed_records
        WHERE batch_id=? AND hostname=? AND year=?""",
        (row["first_batch"], row["hostname"], row["year"])).fetchone()[0]
    if not raw:
        return "unlinked", None
    record = json.loads(raw)
    if (record.get("hostname"),record.get("year")) != (row["hostname"],row["year"]):
        return "unlinked", None
    if record.get("reviewer") == "d140-exact-archive-v2":
        return "annual", None
    review, locator = record.get("edition_review"), record.get("record_locator")
    if isinstance(review, dict) and isinstance(locator, dict):
        return "edition", (review.get("batch"),review.get("review"),locator.get("line"),record.get("source_sha256"))
    return "other", None


def _sources(target, rows, receipt, start, end, stats, unique, originals, proof, cutoff):
    flags, count = set(), 0
    initial, at_end, baseline, current = set(), set(), set(), set()
    for _, batch, version, line, literal, digest in rows:
        count += 1
        item = receipt(batch, version)
        if not item or type(line) is not int or line < 1 or not HEX.fullmatch(digest or ""):
            stats["unbound"] += 1
            flags.add("unbound_origin")
            continue
        seq, processed, active, family, year, original = item
        # first_seen is the upper cursor of the projection which created the target.
        early = seq <= target["first_seen"] and processed <= target["created"]
        period = ("available_at_creation" if early else "after_second_anchor" if processed > end else
                  "between_anchors" if processed > start else "later_by_first_anchor")
        stats[period] += 1
        flags.add(period)
        unique[period].add((batch, version))
        if original:
            originals[period].add(original)
            if proof == (batch, version, line, original):
                flags.add("first_edition_from_same_origin")
                if early:
                    flags.add("first_edition_from_initial_receipt")
        else:
            flags.add("missing_original_digest")
        same = year == target["year"]
        dated = "unknown_year" if year is None else "same_year" if same else "other_year"
        tag = (family, dated)
        if early:
            initial.add(tag)
        if seq <= cutoff["last_seen"] and processed <= cutoff["last_created"]:
            at_end.add(tag)
        if processed <= start:
            baseline.add(tag)
        if active:
            current.add(tag)
            flags.add(dated)
            if same and literal:
                flags.add("dated_literal_lead")
            if same and not early:
                flags.add("later_same_year_lead")
        else:
            flags.add("superseded_origin")
    stats["rows"] += count
    if not count:
        flags.add("no_origin")
    if not current:
        flags.add("no_active_receipt")
    if "unbound_origin" not in flags:
        for prefix, tags in (("initial",initial), ("last_projection",at_end),
                             ("baseline",baseline), ("current",current)):
            if tags and all(family == "adminet" for family, _ in tags):
                flags.add(prefix+"_only_adminet")
                if tags == {("adminet", "other_year")}:
                    flags.add(prefix+"_only_other_adminet")
    return flags


def _increments(groups):
    # One receipt can already be available when a later target is created.
    # Count it once, in its earliest observed group across the whole range.
    previous, changes = set(), {}
    for period in PERIODS:
        changes[period] = len(groups[period] - previous)
        previous.update(groups[period])
    return changes


def _network(db, row, flags):
    if not row["reserved"]:
        flags.add("no_reservation")
        return
    flags.add("reserved")
    for reported, requests, meta in db.execute("""SELECT a.reported,u.requests,u.meta
        FROM net.attempts a INDEXED BY annual_origin JOIN net.annual_attempt u ON u.id=a.ref
        WHERE a.hostname=? AND a.year=?""", (row["hostname"], row["year"])):
        if reported is not None and requests:
            flags.add("charged")
        if any(h.get("endpoint") == "cdx" for h in json.loads(meta or "{}").get("hops", [])):
            flags.add("cdx_hop")


def _primary(row, flags):
    if row["covered"]:
        return "effective_coverage"
    if "no_active_receipt" in flags:
        return "source_unresolved"
    if "dated_literal_lead" in flags:
        return "check_dated_web_reference"
    if "same_year" not in flags:
        return "review_year_unknown" if "unknown_year" in flags else "other_issue_year"
    if row["state"] != "pending":
        return "existing_disposition"
    if "no_reservation" in flags:
        return "never_reserved"
    return "verification_pending"


def _bind(db, head):
    def identity(table, name):
        row = db.execute(f"SELECT value FROM {table}.identity WHERE name=?", (name,)).fetchone()
        if not row:
            raise ValueError("missing identity")
        return json.loads(row[0])
    kind, authority, scope, years = identity("main", "annual-sources-v1")
    network = identity("net", "annual-network-v1")
    if ((kind, authority["id"], scope) != (network[0], network[1], network[3])
            or kind != identity("box", "inbox-v1")[1] or head["authority"] != authority["id"]):
        raise ValueError("different annual authority")
    rev = db.execute("""SELECT value FROM book.discovery_policy_meta
        WHERE key='source_settlement:published_revision'""").fetchone()
    if not rev or int(rev[0]) != head["revision"] or not db.execute("""
            SELECT 1 FROM book.source_reviewed_publications
            WHERE revision=? AND sha256=? AND ledger=? AND host_years=?""",
            (head["revision"], head["sha256"], head["ledger"], head["host_years"])).fetchone():
        raise ValueError("publication changed or unbound")
    return years


def report(state, metadata, *, emit=None, now=None):
    root = Path(state).resolve()
    book = root / "consumer/authority"
    baseline, cohort = metadata["metadata"]["baseline"], metadata["metadata"]["cohort"]
    lo, hi = cohort["ids"]
    start, end = _time(baseline["at"]), _time(metadata["as_of"])
    first, second = baseline["revision"], metadata["revision"]
    head = json.loads((book / "current-reviewed.json").read_bytes())
    now = time.time() if now is None else now
    if not (1 <= lo <= hi and hi-lo+1 == cohort["size"] and start <= end and
            0 <= first < second <= head["revision"]):
        raise ValueError("invalid cohort or revision bounds")
    statuses, reasons, primary, sources, totals = (Counter() for _ in range(5))
    hosts, channels = set(), Counter()
    receipts, originals = ({k:set() for k in PERIODS} for _ in range(2))
    keys, gain = sha256(), Decimal(0)
    uri = lambda path: path.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri(root/"annual/followup.sqlite"), uri=True, timeout=3)) as db:
        db.row_factory = sqlite3.Row
        for alias, path in (("box", root/"consumer/inbox.sqlite"), ("book", book/"ledger.sqlite"),
                            ("net", root/"annual/annual.sqlite")):
            db.execute(f"ATTACH DATABASE ? AS {alias}", (uri(path),))
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        years = _bind(db, head)
        for rev, count in ((first, baseline["host_years"]), (second, metadata["ledger_host_years"])):
            if not db.execute("SELECT 1 FROM book.source_reviewed_publications WHERE revision=? AND host_years=?",
                              (rev, count)).fetchone():
                raise ValueError("unknown historical publication")
        @lru_cache(maxsize=8192)
        def receipt(batch, version):
            return _receipt(db, head["authority"], batch, version)
        cutoff = dict(db.execute("""SELECT min(created) AS first_created,max(created) AS last_created,
            min(first_seen) AS first_seen,max(first_seen) AS last_seen FROM targets
            WHERE id BETWEEN ? AND ?""", (lo, hi)).fetchone())
        groups = groupby(db.execute(ORIGINS, (lo, hi)), key=lambda r: r[0])
        target, rows = next(groups, (None, ()))
        for row in db.execute(TARGETS, (head["revision"], lo, hi)):
            i, name, year = row["id"], row["hostname"], row["year"]
            if year not in years or target is not None and target < i:
                raise ValueError("foreign year or orphaned origin")
            rev = row["revision"]
            proof = None
            if rev is not None and rev <= head["revision"]:
                channel, proof = _first_proof(db, row)
                channels[channel] += 1
            flags = _sources(row, rows if target == i else (), receipt, start, end, sources,
                             receipts, originals, proof, cutoff)
            if target == i:
                target, rows = next(groups, (None, ()))
            hosts.add(name)
            keys.update(json.dumps([i,name,year], separators=(",", ":")).encode()+b"\n")
            if rev is not None and rev <= head["revision"]:
                flags.add("published")
                flags.add("effective_coverage" if row["covered"] else "published_but_held")
                totals["first_anchor"] += rev <= first
                totals["second_anchor"] += rev <= second
                if first < rev <= second and not row["prior"]:
                    gain += Decimal(row["weight"])
            elif row["first_batch"]:
                flags.add("awaiting_publication")
            if row["created"] > start:
                flags.add("created_after_baseline")
            if row["attempts"]:
                flags.add("scheduler_attempted")
            if row["state"] == "pending":
                flags.add("due" if row["due"] <= now else "deferred")
            _network(db, row, flags)
            if row["state"] == "pending" and not row["reserved"] and not row["covered"]:
                flags.add("open_pending_never_reserved")
            if row["state"] == "covered" and not row["covered"]:
                flags.add("stale_coverage")
            if row["state"] == "directory_wait" and "same_year" in flags:
                flags.add("dated_but_waiting")
            cause = _primary(row, flags)
            statuses[row["state"]] += 1
            reasons.update(flags)
            primary[cause] += 1
            if emit:
                emit(dict(id=i, year=year, first_revision=rev, state=row["state"], primary=cause,
                          flags=sorted(flags)))
        if target is not None:
            raise ValueError("orphaned origin")
    count = sum(statuses.values())
    anchors = [dict(revision=rev, expected=expected, observed=totals[key]) for rev, expected, key in
               ((first, cohort["covered_at_baseline"], "first_anchor"),
                (second, metadata["queue"]["covered"], "second_anchor"))]
    expected = metadata["original_cohort_additions"]
    matched = (count == cohort["size"] and not reasons["created_after_baseline"] and
               all(a["expected"] == a["observed"] for a in anchors) and
               totals["second_anchor"]-totals["first_anchor"] == expected["host_years"] and
               gain == Decimal(expected["net_eed"]))
    receipt_changes, original_changes = _increments(receipts), _increments(originals)
    return dict(ids=[lo, hi], expected=cohort["size"], located=count, missing=cohort["size"]-count, cutoff=cutoff,
                hosts=len(hosts), keys_sha256=keys.hexdigest(), anchors=anchors, anchors_match=matched,
                interval_eed=str(gain), revision=head["revision"], states=dict(statuses),
                sources=dict(sources, receipts=sum(receipt_changes.values()), originals=sum(original_changes.values())),
                receipt_increments=receipt_changes, original_increments=original_changes, first_channels=dict(channels),
                primary=dict(primary), overlap=dict(reasons))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", default="state")
    parser.add_argument("--metadata", required=True, help="D140-auto.json, or - for stdin")
    args = parser.parse_args()
    data = json.load(sys.stdin) if args.metadata == "-" else json.loads(Path(args.metadata).read_bytes())
    print(json.dumps(report(args.state, data), sort_keys=True))
