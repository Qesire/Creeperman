"""Scheduling hints never replace either an edition decision or a CDX witness."""
import hashlib
import json
import re
import sqlite3
from itertools import groupby

from ..core import YEARS, bit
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


def coverage_source(ledger, *, attached=False):
    """The writer selects usable evidence. Pre-upgrade ledgers only expose first credits."""
    prefix = "book." if attached else ""
    exists = ledger.execute(f"""SELECT 1 FROM {prefix}sqlite_master
                            WHERE type='view' AND name='discovery_covered'""").fetchone()
    return prefix + ("discovery_covered" if exists else "discovery_seen")


def covered_masks(ledger, names):
    source = coverage_source(ledger)
    keys = sorted(set(names))
    masks = dict.fromkeys(keys, 0)
    for start in range(0, len(keys), 400):
        chunk = keys[start:start+400]
        placeholders = ",".join("?" for _ in chunk)
        for name, year in ledger.execute(f"SELECT hostname,year FROM {source} WHERE hostname IN ({placeholders})",
                                         chunk):
            masks[name] |= bit(year)
    return masks


def historical_holds(db, revision):
    """Resolve only quarantined keys at an older publication in the attached ledger."""
    holds = {(h, y, sha): (batch, eid) for h, y, sha, batch, eid in db.execute("""
        SELECT hostname,year,record_sha256,batch_id,evidence_id FROM book.discovery_evidence_holds
        WHERE revision<=?""", (revision,))}
    if db.execute("SELECT 1 FROM book.sqlite_master WHERE name='discovery_evidence_changes'").fetchone():
        # A currently released proof can have been held at the displayed revision.
        for h, y, sha, reasons in db.execute("""SELECT hostname,year,record_sha256,reasons
                FROM book.discovery_evidence_changes WHERE revision<=? ORDER BY generation""", (revision,)):
            if json.loads(reasons):
                holds.setdefault((h, y, sha), None)
            else:
                holds.pop((h, y, sha), None)
    blocked = set()
    for (name, year, sha), proof in holds.items():
        selected = db.execute("""SELECT coalesce(e.batch_id,s.first_batch),e.evidence_id
            FROM book.discovery_seen s LEFT JOIN book.discovery_evidence_events e
            ON e.hostname=s.hostname AND e.year=s.year AND e.revision<=?
            WHERE s.hostname=? AND s.year=? ORDER BY e.revision DESC LIMIT 1""",
            (revision, name, year)).fetchone()
        if not selected:
            continue
        batch, evidence = selected
        if proof is not None:
            if batch == proof[0] and (evidence is None or evidence == proof[1]):
                blocked.add((name, year))
            continue
        # The changes log binds releases to record bytes, not the current selection.
        raw = db.execute("""SELECT min(record) FROM book.discovery_reviewed_records
            WHERE batch_id=? AND hostname=? AND year=? AND (? IS NULL OR evidence_id=?)""",
            (batch, name, year, evidence, evidence)).fetchone()[0]
        if not raw or hashlib.sha256(raw.encode()).hexdigest() == sha:
            blocked.add((name, year))
    return blocked


COVERAGE_PRIOR = """CREATE TABLE IF NOT EXISTS coverage_prior(
    hostname TEXT,year INTEGER,state TEXT,PRIMARY KEY(hostname,year)) WITHOUT ROWID"""


def requires_review(reason):
    return (reason.startswith(("invalid_response", "truncated_response", "oversized_response",
                               "redirect_outside_grant", "ambiguous_http_metadata", "invalid_robots_redirect"))
            or reason in ("http_error_400", "http_error_404", "http_error_410", "http_error_422"))


def cover_targets(db, batch):
    """Remember each original disposition without touching its query history."""
    db.execute(COVERAGE_PRIOR)
    states = """state IN ('pending','directory_wait','empty','origin_review','query_review',
                           'superseded','manual')"""
    db.executemany(f"""INSERT OR IGNORE INTO coverage_prior SELECT hostname,year,state FROM targets
                   WHERE hostname=? AND year=? AND {states}""", batch)
    return db.executemany(f"""UPDATE targets SET state='covered'
                          WHERE hostname=? AND year=? AND {states}""", batch).rowcount


def restore_uncovered(db, key):
    """Restore only the old target, never infer another year or invalidate paid results."""
    row = db.execute("""SELECT * FROM targets WHERE hostname=? AND year=? AND state='covered'""", key).fetchone()
    if not row:
        return 0
    db.execute(COVERAGE_PRIOR)
    saved = db.execute("SELECT state FROM coverage_prior WHERE hostname=? AND year=?", key).fetchone()
    if saved:
        state = saved[0]
    else:
        # Older workers overwrote state. A retained completed traversal
        # must not cause another search, including after a later quarantine.
        state = "pending"
        if row["result"]:
            try:
                outcome = decode(row["result"])
            except (TypeError, ValueError):
                outcome = None
            if not isinstance(outcome, dict) or outcome.get("first_witness"):
                state = "manual"
            elif outcome.get("query_scope_complete"):
                state = "empty"
            elif requires_review(str(outcome.get("reason", ""))):
                state = "query_review"
    db.execute("DELETE FROM coverage_prior WHERE hostname=? AND year=?", key)
    return db.execute("UPDATE targets SET state=? WHERE hostname=? AND year=? AND state='covered'",
                      (state, *key)).rowcount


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
        source = coverage_source(ledger)
        tables = {r[0] for r in ledger.execute("""SELECT name FROM sqlite_master WHERE type='table'
                                                AND name LIKE 'discovery_%'""")}
        meta = {}
        if "discovery_policy_meta" in tables:
            meta = dict(ledger.execute("""SELECT key,value FROM discovery_policy_meta
                WHERE key IN ('source_settlement:published_revision','evidence_generation')"""))
            if int(meta.get("source_settlement:published_revision", rev)) != rev:
                return 0  # pointer turnover, retry using one consistent publication
        generation = int(meta.get("evidence_generation", 0))
        log = "discovery_evidence_changes" in tables and "evidence_generation" in meta
        with database(path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS coverage_cursor(id INTEGER PRIMARY KEY, revision INTEGER)")
            # v1 checked only pending and directory_wait. Revisit earlier
            # publications once to include completed negatives and holds.
            prior = db.execute("SELECT revision FROM coverage_cursor WHERE id=2").fetchone()
            previous = db.execute("SELECT revision FROM coverage_cursor WHERE id=3").fetchone()
            if prior and prior[0] == rev and (source == "discovery_seen" or
                    previous and previous[0] == generation and log):
                return 0
        if prior and prior[0] > rev:
            raise ValueError("publication history moved backwards")
        if previous and previous[0] > generation:
            raise ValueError("evidence history moved backwards")
        if prior and prior[0] == rev:
            hits = []
        elif prior and "discovery_batch_keys" in tables:
            hits = list(ledger.execute("""SELECT s.hostname,s.year FROM source_reviewed_publication_batches j
                CROSS JOIN discovery_batch_keys k ON k.batch_id=j.batch_id
                CROSS JOIN discovery_seen s ON s.hostname=k.hostname AND s.year=k.year AND s.first_batch=j.batch_id
                WHERE j.revision>? AND j.revision<=?""", (prior[0], rev)))
        else:
            hits = list(ledger.execute("""SELECT s.hostname,s.year FROM discovery_seen s
                       JOIN source_reviewed_publication_batches j ON j.batch_id=s.first_batch
                       WHERE j.revision>? AND j.revision<=?""", (prior[0] if prior else -1, rev)))
        affected = set()
        # A quarantine or release need not publish a new first credit.
        # On upgrade visit the small hold set once, then only its changes.
        if log:
            affected.update(map(tuple, ledger.execute("""SELECT hostname,year FROM discovery_evidence_changes
                WHERE generation>? AND generation<=?""", (previous[0] if previous else 0, generation))))
        if (not log or not previous) and "discovery_evidence_holds" in tables:
            affected.update(map(tuple, ledger.execute("SELECT hostname,year FROM discovery_evidence_holds")))
        if "discovery_evidence_events" in tables:
            start = prior[0] if prior and previous else -1
            if start < rev:
                affected.update(map(tuple, ledger.execute("""SELECT hostname,year FROM discovery_evidence_events
                    WHERE revision>? AND revision<=?""", (start, rev))))
        if source == "discovery_covered":
            # First credits may already be held by the time a worker catches up.
            affected.update(map(tuple,hits))
            hits, reopen = [], []
            masks = covered_masks(ledger, (key[0] for key in affected))
            for key in affected:
                (hits if masks[key[0]] & bit(key[1]) else reopen).append(key)
        else:
            reopen = []
    changed = 0
    for offset in range(0, len(hits), 256):
        with database(path, write=True) as db:
            changed += cover_targets(db, hits[offset:offset+256])
    for offset in range(0, len(reopen), 256):
        with database(path, write=True) as db:
            changed += sum(restore_uncovered(db, key) for key in reopen[offset:offset+256])
    with database(path, write=True) as db:
        db.execute("""INSERT INTO coverage_cursor VALUES(2,?) ON CONFLICT(id)
                   DO UPDATE SET revision=max(revision,excluded.revision)""", (rev,))
        if source == "discovery_covered":
            db.execute("""INSERT INTO coverage_cursor VALUES(3,?) ON CONFLICT(id)
                       DO UPDATE SET revision=max(revision,excluded.revision)""", (generation,))
    return changed
