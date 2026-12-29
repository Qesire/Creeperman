"""Scheduling hints never replace either an edition decision or a CDX witness."""
import re

from ..core import YEARS
from .common import database, decode


def prepare_retries(path):
    """A small index shared by workers with either queue implementation."""
    with database(path) as db:
        db.execute("""CREATE INDEX IF NOT EXISTS trusted_retry ON targets(due,id)
                      WHERE state='pending' AND explicit=0 AND priority>=8 AND attempts>0""")


def directory_year(task):
    if task.get("origin_family") == "adminet" and task.get("contract") == "directory-adminet-v1":
        match = re.fullmatch(r"https://admi\.net/new/new(9[6-9]|0[01])(?:0[1-9]|1[0-2])\.html",
                             task.get("source_url") or "")
        if match:
            return 1900 + int(match[1]) if match[1].startswith("9") else 2000 + int(match[1])


def _source_year(task):
    # annual_frame already bound each selected review to this incoming task.
    # Never take a year from a file name, the current clock or another source.
    if task.get("format") == "periodical":
        edition = task.get("edition")
        year = edition.get("year") if isinstance(edition, dict) else None
        return year if type(year) is int and year in YEARS else None
    return directory_year(task)


def narrow(box, versions, refs):
    """Limit new work per origin. Old locators still replay the full projection."""
    dates = {bid: _source_year(decode(box.execute(
        "SELECT entry FROM incoming WHERE batch_id=?", (bid,)).fetchone()[0])["task"]) for bid in versions}
    chosen, same = [], set()
    for ref in refs:
        year = ref["year"]
        kept = []
        for loc in ref["origins"]:
            date = dates.get(loc["batch"])
            if date is None or date == year:
                kept.append(loc)
            if date == year:
                same.add((ref["hostname"], year))
        if not kept:
            continue
        if len(kept) != len(ref["origins"]):
            # A different issue's literal URL must not make a surviving
            # lookup-only origin explicit or remain its leading pointer.
            ref = dict(ref, origins=kept)
            if "source_locator" in ref:
                ref["source_locator"] = "d140:{batch}:{review}:line-{line}".format(**kept[0])
        chosen.append(ref)
    return chosen, same


def ready(queue, db, limit, *, active=()):
    """One slot in four for trusted hypotheses, rotating in overdue retries.

    Count offered slots, not calls or currently leased requests. Two of every
    three trusted slots prefer a first attempt. Lend unused slots either way.
    """
    now = queue.clock()
    turn = getattr(queue, "_fresh_turn", 0)
    offset = getattr(queue, "_trusted_turn", 0)
    trusted_turn = getattr(queue, "_trusted_round", 0)
    active = tuple(active)
    exclude = f"AND id NOT IN ({','.join('?' for _ in active)})" if active else ""
    lanes = [
        ("", "explicit DESC,priority DESC,due,id"),
        ("AND explicit=1 AND attempts=0 AND priority BETWEEN 3 AND 5", "priority DESC,id DESC"),
        ("AND explicit=1 AND attempts=0 AND priority>0", "priority DESC,due,id"),
    ]
    def rows(where, rank):
        return db.execute(f"""SELECT * FROM targets WHERE state='pending' AND due<=?
                           {exclude} {where} ORDER BY {rank} LIMIT ?""", (now, *active, limit))
    # Base priority is at most five. Only the reversible corroboration
    # boost sets higher bits. Reuse ranked_targets with explicit fixed.
    trusted = {}
    cursors, selected = {}, {}
    while len(selected) < limit:
        if (offset + len(selected)) % 4 == 3:
            prefer_retry = trusted_turn == 2
            for retry in (prefer_retry, not prefer_retry):
                if retry not in trusted:
                    trusted[retry] = (rows("AND explicit=0 AND priority>=8 AND attempts>0", "due,id")
                                      if retry else
                                      rows("AND explicit=0 AND priority>=8 AND attempts=0", "priority DESC,due,id"))
                row = next((r for r in trusted[retry] if r["id"] not in selected), None)
                if row is not None:
                    break
            if row is not None:
                trusted_turn = (trusted_turn + 1) % 3
                selected[row["id"]] = dict(row)
                continue
        lane = turn % len(lanes)
        turn += 1
        if lane not in cursors:
            cursors[lane] = rows(*lanes[lane])
        row = next((r for r in cursors[lane] if r["id"] not in selected), None)
        if row is not None:
            selected[row["id"]] = dict(row)
        elif lane == 0:
            break
    # A full inventory read with capacity to spare cannot starve a lane.
    # Keep ordering stable when replaying such a read.
    if len(selected) == limit:
        queue._fresh_turn = (getattr(queue, "_fresh_turn", 0) + 1) % len(lanes)
        queue._trusted_turn = (offset + len(selected)) % 4
        queue._trusted_round = trusted_turn
    return list(selected.values())


def reconcile_ledger(root, path):
    """Recognize accepted host-years via the annual service's exact A predicate."""
    from . import portal
    with portal.readonly(root / "authority/ledger.sqlite") as ledger:
        if not ledger.in_transaction:
            ledger.execute("BEGIN")
        rev = ledger.execute("SELECT max(revision) FROM source_reviewed_publications").fetchone()[0]
        if rev is None:
            return 0
        with database(path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS coverage_cursor(id INTEGER PRIMARY KEY, revision INTEGER)")
            prior = db.execute("SELECT revision FROM coverage_cursor WHERE id=1").fetchone()
            if prior and prior[0] == rev:
                return 0
        if prior and prior[0] > rev:
            raise ValueError("publication history moved backwards")
        hits = list(ledger.execute("""SELECT s.hostname,s.year FROM discovery_seen s
                   JOIN source_reviewed_publication_batches j ON j.batch_id=s.first_batch
                   WHERE j.revision>? AND j.revision<=?""", (prior[0] if prior else -1, rev)))
    changed = 0
    for offset in range(0, len(hits), 256):
        with database(path, write=True) as db:
            changed += db.executemany("""UPDATE targets SET state='covered',due=0
                        WHERE hostname=? AND year=? AND state IN ('pending','directory_wait')""",
                                      hits[offset:offset+256]).rowcount
    with database(path, write=True) as db:
        db.execute("""INSERT INTO coverage_cursor VALUES(1,?) ON CONFLICT(id)
                   DO UPDATE SET revision=max(revision,excluded.revision)""", (rev,))
    return changed
