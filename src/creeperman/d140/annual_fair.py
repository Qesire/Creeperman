"""Scheduling hints never replace either an edition decision or a CDX witness."""
import hashlib
import re
import sqlite3
from itertools import groupby

from ..core import YEARS
from .common import database, decode, digest, fingerprint, require


def prepare_retries(path):
    """A small index shared by workers with either queue implementation."""
    with database(path) as db:
        db.execute("""CREATE INDEX IF NOT EXISTS trusted_retry ON targets(due,id)
                      WHERE state='pending' AND explicit=0 AND priority>=8 AND attempts>0""")
        db.execute("""CREATE INDEX IF NOT EXISTS trusted_first ON targets(id)
                      WHERE state='pending' AND explicit=0 AND priority>=8 AND attempts=0""")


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
        if year and edition.get("date") and str(year) != str(edition["date"])[:4]:
            return None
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
    three trusted slots prefer a first attempt, by strength then by age.
    Lend unused slots either way.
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
    def rows(where, rank, index=None):
        # On a newly installed index SQLite can otherwise sort every due
        # non-explicit row. Planning-only readers can still use the old schema.
        hint = ""
        if index and db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name=?", (index,)).fetchone():
            hint = "INDEXED BY " + index
        return db.execute(f"""SELECT * FROM targets {hint} WHERE state='pending' AND due<=?
                           {exclude} {where} ORDER BY {rank} LIMIT ?""", (now, *active, limit))
    # Base priority is at most five. Only the reversible corroboration
    # boost sets higher bits. Reuse ranked_targets with explicit fixed.
    trusted = {}
    cursors, selected = {}, {}
    while len(selected) < limit:
        if (offset + len(selected)) % 4 == 3:
            for slot in (trusted_turn, 0 if trusted_turn == 2 else 2):
                if slot not in trusted:
                    where = "AND explicit=0 AND priority>=8 AND attempts"
                    trusted[slot] = rows(where + (">0" if slot == 2 else "=0"),
                                         ("priority DESC,due,id", "id", "due,id")[slot],
                                         (None, "trusted_first", "trusted_retry")[slot])
                row = next((r for r in trusted[slot] if r["id"] not in selected), None)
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


def _printed_origin(queue, row, home, recipe):
    """A scheduling hint for this exact key. Only the edition writer can award it."""
    from . import portal
    with portal.readonly(queue.path) as q, portal.readonly(queue.root / "inbox.sqlite") as box, \
            portal.readonly(home / "flow.sqlite") as flow:
        origins = q.execute("SELECT batch,version,line FROM origins WHERE target=? ORDER BY batch,version,line",
                            (row["id"],))
        for (batch, version), lines in groupby(origins, lambda r: (r[0], r[1])):
            item = box.execute("""SELECT entry FROM incoming WHERE batch_id=? AND state='PROCESSED'
                              AND json_extract(result,'$.review_version')=?""", (batch, version)).fetchone()
            if not item:
                continue
            entry = decode(item[0])
            if entry["task"].get("format") != "periodical" or _source_year(entry["task"]) != row["year"]:
                continue
            action = flow.execute("""SELECT status,approval,pending FROM printed
                                  WHERE batch=? AND version=? AND recipe=?""", (batch, version, recipe)).fetchone()
            if action and action[0] == "submitted":
                key = digest(action[1])
                if (queue.root / "authority/edition-reviews" / key / "settled.json").exists():
                    continue
                request = home.parent / "edition-approved" / (key + ".json")
                if not action[2] and not request.is_file():
                    continue
                plan = decode(action[2] or request.read_bytes())
                if (fingerprint(plan) == key and plan["batch"] == batch and plan["version"] == version
                        and plan["authority"] == queue.authority["id"] and plan["spec"]["edition_year"] == row["year"]
                        and any(e["selector"]["hostname"] == row["hostname"] for e in plan["entries"])):
                    return key
                continue
            if action and action[0] not in ("queued", "fresh", "awaiting_approval"):
                continue
            # Before the next edition turn, give only the original printed
            # Web field a short head start. An unrelated URL in the same
            # issue, an email or a repaired token cannot delay this target.
            path = queue.root / "reviews" / digest(batch) / digest(version) / "parser.jsonl"
            if path.is_file() and not path.is_symlink():
                raw = path.read_bytes()
            else:
                from . import review_store
                files = review_store.sealed(queue.root, batch, version)
                if not files:
                    continue
                raw = files[1]
            if hashlib.sha256(raw).hexdigest() != entry["manifest"]["segment"]["sha256"]:
                continue
            records = raw.splitlines()
            for _, _, line in lines:
                if not 1 <= line <= len(records):
                    continue
                record = decode(records[line-1]).get("record") or {}
                ocr = record.get("ocr") or {}
                if (record.get("kind") == "periodical_reference" and record.get("hostname") == row["hostname"]
                        and record.get("publication_year") == ocr.get("year") == row["year"]
                        and ocr.get("role") == "literal_web_address" and not ocr.get("repair")):
                    return version


def printed_turn(queue, row, now):
    """One grace interval per turn, including across worker restarts."""
    home = getattr(queue, "printed_home", None)
    if home is None or not (home / "printed-status.json").is_file():
        return None
    try:
        live = decode((home / "printed-status.json").read_bytes())
        if live["recipe"] != "printed-site-v1" or not 0 <= now-live["at"] <= 180:
            return None
        prior = decode(row["result"]) if row["result"] else {}
        candidate = _printed_origin(queue, row, home, live["recipe"])
        return candidate if candidate != prior.get("direct_review") else None
    except (ImportError, OSError, KeyError, AttributeError, TypeError, ValueError, sqlite3.Error):
        # An optional timer or legacy journal cannot disable the original
        # verifier. It still checks its own exact origin, B, A and allowance.
        return None


def reconcile_ledger(root, path, *, authority=None):
    """Recognize accepted host-years via the annual service's exact A predicate."""
    from . import portal
    pointer = root / "authority/current-reviewed.json"
    head = decode(pointer.read_bytes()) if pointer.exists() else None
    with portal.readonly(root / "authority/ledger.sqlite") as ledger:
        if head is not None:
            rev = head.get("revision")
            if rev is None:
                return 0  # initialized, no publication by this writer yet
            require((authority is None or head["authority"] == authority) and ledger.execute(
                "SELECT 1 FROM source_reviewed_publications WHERE revision=? AND sha256=?",
                (rev, head["sha256"])).fetchone(), "different annual publication")
        elif authority is not None:
            return 0
        else:
            rev = ledger.execute("SELECT max(revision) FROM source_reviewed_publications").fetchone()[0]
        if rev is None:
            return 0
        with database(path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS coverage_cursor(id INTEGER PRIMARY KEY, revision INTEGER)")
            # v1 checked only pending and directory_wait. Revisit earlier
            # publications once to include completed negatives and holds.
            prior = db.execute("SELECT revision FROM coverage_cursor WHERE id=2").fetchone()
            if prior and prior[0] == rev:
                return 0
        if prior and prior[0] > rev:
            raise ValueError("publication history moved backwards")
        if prior and ledger.execute("SELECT 1 FROM sqlite_master WHERE name='discovery_batch_keys'").fetchone():
            hits = list(ledger.execute("""SELECT s.hostname,s.year FROM source_reviewed_publication_batches j
                CROSS JOIN discovery_batch_keys k ON k.batch_id=j.batch_id
                CROSS JOIN discovery_seen s ON s.hostname=k.hostname AND s.year=k.year AND s.first_batch=j.batch_id
                WHERE j.revision>? AND j.revision<=?""", (prior[0], rev)))
        else:
            hits = list(ledger.execute("""SELECT s.hostname,s.year FROM discovery_seen s
                       JOIN source_reviewed_publication_batches j ON j.batch_id=s.first_batch
                       WHERE j.revision>? AND j.revision<=?""", (prior[0] if prior else -1, rev)))
    changed = 0
    for offset in range(0, len(hits), 256):
        with database(path, write=True) as db:
            changed += db.executemany("""UPDATE targets SET state='covered',due=0
                        WHERE hostname=? AND year=? AND state IN ('pending','directory_wait','empty',
                            'origin_review','query_review','superseded','manual')""",
                                      hits[offset:offset+256]).rowcount
    with database(path, write=True) as db:
        db.execute("""INSERT INTO coverage_cursor VALUES(2,?) ON CONFLICT(id)
                   DO UPDATE SET revision=max(revision,excluded.revision)""", (rev,))
    return changed
