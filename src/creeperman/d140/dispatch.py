"""One eligibility predicate for claims, source replenishment and queue inspection."""
from __future__ import annotations

from . import coverage, native
from .common import wire
from .protocol import parser_version

DDL = """
CREATE TABLE IF NOT EXISTS missing_inputs(
 task_id TEXT REFERENCES tasks,node_id TEXT,attempt_id TEXT REFERENCES attempts,
 PRIMARY KEY(task_id,node_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ready_network ON tasks(provider,parser_version,not_before)
 WHERE state='READY' AND requests_max>0;
"""

# Only READY rows are on the serving path. The indexed state changes in
# refresh() expose elapsed deferrals and abandoned leases before selection.
_JOINS = """
    LEFT JOIN network_inputs i ON i.task_id=t.task_id
    LEFT JOIN held_inputs h ON h.original=i.original AND h.until>:now
"""
_PROVIDER = """
    (t.requests_max=0 OR EXISTS(
        SELECT 1 FROM providers p WHERE p.provider=t.provider AND max(p.busy_until,p.next_epoch)<=:now
        AND (p.window<CAST(:now/json_extract(p.policy,'$.window_seconds') AS INTEGER)
        OR (p.window=CAST(:now/json_extract(p.policy,'$.window_seconds') AS INTEGER)
        AND t.requests_max<=json_extract(p.policy,'$.requests')-p.requests
        AND t.bytes_max<=json_extract(p.policy,'$.bytes')-p.bytes))))
"""
_MISSING = "EXISTS(SELECT 1 FROM missing_inputs m WHERE m.task_id=t.task_id AND m.node_id=:node)"
_ELIGIBLE = f"""
    t.state='READY' AND t.not_before<=:now AND t.parser_version IN (SELECT value FROM json_each(:versions))
    AND (t.node IS NULL OR t.node=:node) AND t.output_max<=:capacity AND NOT {_MISSING}
    AND ((h.owner=:node AND t.output_max<=:volume) OR (h.owner IS NULL AND t.scratch<=:scratch
         AND t.output_max<=:volume-t.scratch AND {_PROVIDER}))
"""
_ORDER = "ORDER BY t.priority DESC,t.not_before,t.enqueued,t.rowid"


def refresh(db, now):
    db.execute("""UPDATE tasks SET state='READY',reason='lease_expired',attempt_id=NULL,lease_until=NULL
                  WHERE state='LEASED' AND lease_until<=?""", (now,))
    db.execute("UPDATE tasks SET state='READY' WHERE state='DEFERRED' AND not_before<=?", (now,))
    coverage.hold_conflicts(db)


def candidates(db, now, node, capacity, scratch, volume, held, *, limit=1, versions=None):
    current = [parser_version()] if versions is None else list(versions)
    args = {"now": now, "node": node, "versions": wire(current).decode(), "capacity": capacity,
            "scratch": scratch, "volume": volume, "limit": limit}
    rows = db.execute(f"""SELECT t.*,h.source_attempt reuse FROM tasks t INDEXED BY ready
         {_JOINS} WHERE {_ELIGIBLE} {_ORDER} LIMIT :limit""", args).fetchall()
    if not rows:
        return []
    if held:
        # Prefer reusing the original at equal explicit priority, even when its
        # next range is outside the lookahead. Do not sort the entire queue.
        cached = db.execute(f"""SELECT t.*,h.source_attempt reuse FROM held_inputs h
            JOIN network_inputs i ON i.original=h.original JOIN tasks t ON t.task_id=i.task_id
            WHERE h.owner=:node AND h.until>:now AND {_ELIGIBLE} {_ORDER} LIMIT 1""", args).fetchone()
        if cached and cached["priority"] == rows[0]["priority"]:
            return [cached]
    return [r for r in rows if r["priority"] == rows[0]["priority"]]


def cooldown(db, now, node, capacity, scratch, volume, versions, idle):
    """Project a short opening only for the last measured owner. This grants nothing."""
    # Another owner, an outstanding request, an uncertain debit or a failed
    # attempt must not wake a fleet of otherwise idle pollers. Probe only
    # ready tasks on this provider with the original eligibility predicate.
    for provider, due in db.execute("""SELECT p.provider,p.next_epoch FROM providers p
            JOIN attempts a ON a.attempt_id=p.active WHERE a.node_id=?
            AND a.late=0 AND a.unknown=0 AND a.outcome IN ('complete','partial')
            AND p.busy_until=0 AND p.next_epoch>? AND p.next_epoch<? ORDER BY p.next_epoch""",
                                   (node, now, now + idle)):
        params = {"now": due, "provider": provider, "node": node, "versions": wire(versions).decode(),
                  "capacity": capacity, "scratch": scratch, "volume": volume}
        if db.execute(f"""SELECT 1 FROM tasks t INDEXED BY ready_network {_JOINS}
            WHERE t.provider=:provider AND t.requests_max>0 AND h.owner IS NULL
            AND {_ELIGIBLE} LIMIT 1""", params).fetchone():
            return due - now
    return None


def _spread(slots, eligible, count, high):
    """Fill the least supplied nodes together, without expanding a queue into individual tasks."""
    while count:
        lowest = min(slots[n] for n in eligible)
        if lowest >= high:
            return
        group = [n for n in eligible if slots[n] == lowest]
        ceiling = min([high, *(slots[n] for n in eligible if slots[n] > lowest)])
        used = min(count, len(group) * (ceiling-lowest))
        each, extra = divmod(used, len(group))
        for i, node in enumerate(group):
            slots[node] += each + (i < extra)
        count -= used


def depth(db, now, nodes, high, workers=None, *, rooms=None):
    """Count compatible work once. Discovery additionally uses live claim limits."""
    slots = {node: 0 for node in nodes}
    free, restricted = 0, {}
    allowed = {n: set(native.versions(workers[n]).values()) if workers else {parser_version()} for n in nodes}
    if rooms is not None:
        for n in nodes:
            allowed[n].intersection_update(rooms[n]["versions"])
    versions = sorted(set().union(*allowed.values()))
    sizes = ",t.output_max,CASE WHEN h.owner IS NULL THEN t.scratch ELSE 0 END" if rooms is not None else ""
    groups = "1,2,3,4,5" if rooms is not None else "1,2,3"
    for node, excluded, version, *limits, count in db.execute(f"""SELECT coalesce(h.owner,t.node),
            (SELECT group_concat(node_id) FROM missing_inputs m WHERE m.task_id=t.task_id),
            t.parser_version{sizes},count(*)
            FROM tasks t {_JOINS} WHERE t.state='READY' AND t.not_before<=:now
            AND t.parser_version IN (SELECT value FROM json_each(:versions)) AND (h.owner IS NOT NULL OR {_PROVIDER})
            GROUP BY {groups}""", {"now": now, "versions": wire(versions).decode()}):
        eligible = {n for n in nodes if version in allowed[n] and node in (None, n)}
        if excluded:
            eligible.difference_update(excluded.split(","))
        if rooms is not None:
            output, scratch = limits
            eligible = {n for n in eligible if rooms[n]["capacity"] >= output and rooms[n]["scratch"] >= scratch
                        and rooms[n]["volume"] >= output+scratch}
        if node in eligible:
            slots[node] += count
        elif len(eligible) == len(nodes):
            free += count
        elif eligible:
            key = tuple(sorted(eligible))
            restricted[key] = restricted.get(key, 0) + count
    for group in sorted(restricted, key=lambda g: (len(g), g)):
        _spread(slots, group, restricted[group], high)
    deficit = sum(max(0, high - n) for n in slots.values()) - free
    return slots, free, max(0, deficit)


def inspect(db, now, workers):
    """Explain pending work at inspection time. Capacity is checked on claim."""
    result = {}
    for node, caps in workers.items():
        if "discovery" in caps:
            continue
        result[node] = dict(db.execute(f"""SELECT CASE
            WHEN t.node IS NOT NULL AND t.node!=:node THEN 'other_node'
            WHEN t.state='LEASED' AND t.lease_until>:now THEN 'leased'
            WHEN t.not_before>:now THEN 'not_due'
            WHEN t.parser_version NOT IN (SELECT value FROM json_each(:versions)) THEN 'capability'
            WHEN {_MISSING} THEN 'original_missing'
            WHEN h.owner IS NOT NULL AND h.owner!=:node THEN 'other_cached_owner'
            WHEN h.owner=:node THEN 'cached'
            WHEN NOT {_PROVIDER} THEN 'provider_wait'
            ELSE 'ready' END AS reason,count(*) FROM tasks t {_JOINS}
            WHERE t.state IN ('READY','DEFERRED','LEASED') GROUP BY 1""",
            {"node": node, "versions": wire(native.versions(caps)).decode(), "now": now}))
    return result
