"""Short, atomic publication of unambiguous new D112 rows.

An in-memory plan is a performance hint. The writer still checks every body,
each distinct discovery grant, task identity and exact original reservation.
On any overlap the existing per-line path decides compatibility and receipts.
No HTTP, scheduler, historical or non-native admission uses this path.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from functools import lru_cache

from . import potential, publication_projection as projection, publication_turn
from .common import require


def configure(db):
    """The publisher owns this fresh, short-lived connection exclusively."""
    # A row trigger or savepoint can journal dirty pages a second time. Keep
    # transient SQLite work in memory for the bounded slices. The actual WAL,
    # FULL commits, foreign keys and checkpoint policy are untouched.
    db.execute("PRAGMA temp_store=MEMORY")


@dataclass(frozen=True, slots=True)
class _Plan:
    facts: tuple
    keys: tuple
    identities: tuple
    grants: tuple
    arms: tuple
    demands: tuple
    receipts: tuple
    cursors: tuple


def plan(owner, batch):
    """Coalesce cursor updates and partition by exact immutable grant before BEGIN."""
    if len(batch) < 2 or any(x.projection is None or x.pending or x.reason or x.quarantine for x in batch):
        return None
    # Respect custom registration/receipt policies, including test fault injectors.
    from .frontier import Frontier
    from .supply import Supply
    if (getattr(owner._commit, "__func__", None) is not Supply._commit
            or getattr(owner.frontier.register, "__func__", None) is not Frontier.register):
        return None
    try:
        facts = tuple(projection._lookup(x.projection, x.prepared) for x in batch)
    except ValueError:
        return None
    keys = tuple(f.span[0] for f in facts)
    identities = tuple(f.identity for f in facts)
    if len(set(keys)) != len(batch) or len(set(identities)) != len(batch):
        return None
    grants, cursors, receipts, demands = {}, {}, [], []
    for seq, (item, fact) in enumerate(zip(batch, facts), 1):
        row = item.row
        name, line, pos = row["name"], row["line"], row["position"]
        if name in cursors:
            stop, previous, state, _, _, first, initial = cursors[name]
            if stop != pos or previous != line or state != "PENDING":
                return None
        else:
            first, initial = pos, line
        state = "DONE" if item.position == row["size"] else "PENDING"
        cursors[name] = (item.position, line+1, state, seq, name, first, initial)
        receipts.append((name, line+1, item.checksum, fact.span[0]))
        if fact.prepared[-1]:
            demands.append((fact.span[0], fact.prepared[-1]))
        if fact.grant:
            grants.setdefault(fact.grant, fact.prepared[0])
    return _Plan(facts, keys, identities, tuple(grants.values()),
                 tuple(dict.fromkeys(f.arm for f in facts)), tuple(demands),
                 tuple(receipts), tuple(cursors.values()))


@lru_cache(maxsize=32)
def _probe(count):
    # Repeat the numbered parameters, not task bodies. Keep the reads in one
    # short autocommit snapshot. Every branch is an indexed point lookup.
    keys = ",".join(f"?{i+1}" for i in range(count))
    identities = ",".join(f"?{i+1+count}" for i in range(count))
    terms = [f"SELECT 1 FROM {table} WHERE {column} IN ({keys})" for table, column in (
        ("tasks", "task_id"), ("source_spans", "task_id"), ("source_spans", "binding"),
        ("source_witnesses", "task_id"), ("published", "task"), ("ready_shape", "task"),
        ("edition_live", "task"), ("source_slots", "task"), ("working_sets", "task_id"))]
    terms.append(f"""SELECT 1 FROM tasks WHERE json_extract(description,'$.evidence_schema')='d140.evidence.v2'
                  AND recovery_of IS NULL AND json_extract(description,'$.object_identity') IN ({identities})""")
    return " UNION ALL ".join(terms) + " LIMIT 1"


def warm(db, page):
    """Read random B-tree leaves before the write lock. Never trust a miss."""
    try:
        hit = db.execute(_probe(len(page.keys)), page.keys+page.identities).fetchone()
    except sqlite3.OperationalError as exc:
        if publication_turn.busy(exc):
            return page
        raise
    return None if hit else page


def _fresh(db, page, marks):
    # The second predicate deliberately includes superseded editions. Any hit
    # falls back to native.reservation, including differing compatible witnesses.
    if db.execute(f"SELECT 1 FROM tasks WHERE task_id IN ({marks}) LIMIT 1", page.keys).fetchone():
        return False
    return not db.execute(f"""SELECT 1 FROM tasks
            WHERE json_extract(description,'$.evidence_schema')='d140.evidence.v2'
            AND recovery_of IS NULL AND json_extract(description,'$.object_identity') IN ({marks})
            LIMIT 1""", page.identities).fetchone()


def _rows(page, clock):
    for fact in page.facts:
        key, _, first, stop = fact.span
        _, _, node, priority, due, requests, limit, output, scratch, _ = fact.prepared
        now = clock()
        yield (key, fact.body, fact.arm[3], node, priority, due, first, stop,
               requests, limit, output, scratch, now, fact.arm[5], max(now, due))


def _install(db, page, marks, clock):
    # Keep the same row order, insert triggers, resource accounting and
    # per-task enqueue time as Frontier.register plus projection._install.
    db.executemany("""INSERT INTO tasks(task_id,description,provider,node,priority,
        not_before,state,cursor,stop,requests_max,bytes_max,output_max,scratch,enqueued,
        parser_version,ready_at) VALUES(?,?,?,?,?,?,'READY',?,?,?,?,?,?,?,?,?)""", _rows(page, clock))
    db.executemany("INSERT INTO source_spans VALUES(?,?,?,?)", (f.span for f in page.facts))
    db.executemany("INSERT OR IGNORE INTO source_witnesses VALUES(?,?,?)", (f.witness for f in page.facts))
    if potential.enabled(db) != "off":
        db.executemany("""INSERT OR IGNORE INTO source_arms
            (id,leaf,tags,provider,shape,version,network,strength,reason,evidence,updated)
            VALUES(?,?,?,?,?,?,?,?,?,?,0)""", page.arms)
        db.executemany("""INSERT INTO source_slots SELECT task_id,?,state,priority,not_before,enqueued,rowid
            FROM tasks WHERE task_id=? AND state='READY' ON CONFLICT(task) DO NOTHING""",
            ((f.arm[0], f.span[0]) for f in page.facts))
        seen = {key: (provider, shape, version, network, arm)
                for key, provider, shape, version, network, arm in db.execute(f"""
                    SELECT p.task,p.provider,p.shape,p.version,p.network,s.arm FROM published p
                    JOIN source_slots s ON s.task=p.task WHERE p.task IN ({marks})""", page.keys)}
        require(all(seen.get(f.span[0]) == (*f.arm[3:7], f.arm[0]) for f in page.facts),
                "different publication signature")
    if page.demands:
        db.executemany("""INSERT INTO working_sets VALUES(?,?) ON CONFLICT(task_id)
                       DO UPDATE SET bytes=max(bytes,excluded.bytes)""", page.demands)


def commit(db, page, batch, clock, check_query):
    """Return False for legacy adjudication. SQLite errors abort the whole turn."""
    require(db.in_transaction, "publication requires a writer")
    marks = ",".join("?" for _ in page.keys)
    try:
        for item, expected in zip(batch, page.facts, strict=True):
            require(projection._resolve(item.projection, item.prepared) is expected,
                    "changed publication plan")
        for task in page.grants:
            check_query(db, task)
    except ValueError:
        return False
    if not _fresh(db, page, marks):
        return False
    db.execute("SAVEPOINT new_editions")
    try:
        _install(db, page, marks, clock)
    except ValueError:
        db.execute("ROLLBACK TO new_editions")
        db.execute("RELEASE new_editions")
        return False
    db.execute("RELEASE new_editions")
    db.executemany("""INSERT INTO supply_receipts VALUES(?,?,?,'ADMITTED',?,1,0,NULL)""", page.receipts)
    base = db.execute("SELECT turn FROM supply_state").fetchone()[0]
    db.execute("UPDATE supply_state SET turn=turn+?", (len(batch),))
    for pos, line, state, seq, name, first, initial in page.cursors:
        cursor = db.execute("""UPDATE supply_files SET position=?,line=?,state=?,error=NULL,turn=?
            WHERE name=? AND position=? AND line=? AND state='PENDING'""",
            (pos, line, state, base+seq, name, first, initial))
        require(cursor.rowcount == 1, "stale supply cursor")
    return True
