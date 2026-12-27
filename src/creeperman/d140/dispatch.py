"""One eligibility predicate for claims, source replenishment and queue inspection."""
from __future__ import annotations

from . import coverage, native
from .common import wire
from .protocol import parser_version

DDL = """
CREATE TABLE IF NOT EXISTS provider_rounds(
 provider TEXT PRIMARY KEY, turn INTEGER NOT NULL UNIQUE, grants INTEGER NOT NULL,
 cycle INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS worker_rounds(
 node TEXT, provider TEXT, turn INTEGER NOT NULL, PRIMARY KEY(node,provider)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS missing_inputs(
 task_id TEXT REFERENCES tasks,node_id TEXT,attempt_id TEXT REFERENCES attempts,
 PRIMARY KEY(task_id,node_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ready_network ON tasks(provider,parser_version,not_before)
 WHERE state='READY' AND requests_max>0;
"""

# Only READY rows are on the serving path. The indexed state changes in
# refresh() expose elapsed deferrals and abandoned leases before selection.
_CUSTODY = """
    LEFT JOIN network_inputs i ON i.task_id=t.task_id
    LEFT JOIN held_inputs h ON h.original=i.original AND h.until>:now
"""
_JOINS = _CUSTODY + """
    LEFT JOIN working_sets w ON w.task_id=t.task_id
"""
_PROVIDER = """
    (t.requests_max=0 OR EXISTS(
        SELECT 1 FROM providers p WHERE p.provider=t.provider AND max(p.busy_until,p.next_epoch)<=:now
        AND (p.window<CAST(:now/json_extract(p.policy,'$.window_seconds') AS INTEGER)
        OR (p.window=CAST(:now/json_extract(p.policy,'$.window_seconds') AS INTEGER)
        AND t.requests_max<=coalesce(json_extract(p.policy,'$.requests'),9223372036854775807)-p.requests
        AND t.bytes_max<=coalesce(json_extract(p.policy,'$.bytes'),9223372036854775807)-p.bytes))))
"""
_MISSING = "EXISTS(SELECT 1 FROM missing_inputs m WHERE m.task_id=t.task_id AND m.node_id=:node)"
_FITS = f"""
    t.parser_version IN (SELECT value FROM json_each(:versions))
    AND (t.node IS NULL OR t.node=:node) AND t.output_max<=:capacity AND NOT {_MISSING}
    AND coalesce(w.bytes,:fallback)<=:memory AND t.provider NOT IN (SELECT value FROM json_each(:denied))
    AND ((h.owner=:node AND t.output_max<=:volume) OR (h.owner IS NULL AND t.scratch<=:scratch
         AND t.output_max<=:volume-t.scratch AND {_PROVIDER}))
"""
_ELIGIBLE = "t.state='READY' AND t.not_before<=:now AND " + _FITS
_ORDER = "ORDER BY t.priority DESC,t.not_before,t.enqueued,t.rowid"
# D112 editions and generic Catalog files both carry source-execution-v1.
# Give the existing edition lane its own fair turn without changing any task IDs.
_EDITION_TURN = "@periodical"


def turn_key(task):
    return _EDITION_TURN if task["format"] == "periodical" else task["contract"]


def granted(db, node, provider):
    """One durable turn per budget owner. The empty key represents local work."""
    # A returning provider joins the current round without accumulating
    # missed shares. A lone active provider can start the next round at once.
    db.execute("""INSERT INTO provider_rounds VALUES(
        ?, (SELECT coalesce(max(turn),0)+1 FROM provider_rounds), 1,
        coalesce((SELECT cycle FROM provider_rounds ORDER BY turn DESC LIMIT 1),1))
        ON CONFLICT(provider) DO UPDATE SET turn=excluded.turn,grants=grants+1,
            cycle=excluded.cycle+(cycle=excluded.cycle)""", (provider,))
    db.execute("""INSERT INTO worker_rounds SELECT ?,provider,turn FROM provider_rounds
        WHERE provider=? ON CONFLICT(node,provider) DO UPDATE SET turn=excluded.turn""", (node, provider))



def refresh(db, now):
    db.execute("""UPDATE tasks SET state='READY',reason='lease_expired',attempt_id=NULL,ready_at=lease_until,
                  lease_until=NULL WHERE state='LEASED' AND lease_until<=?""", (now,))
    db.execute("UPDATE tasks SET state='READY',ready_at=not_before WHERE state='DEFERRED' AND not_before<=?", (now,))
    coverage.hold_conflicts(db)
    from .local_baseline import hold
    hold(db)


def refresh_due(db, now, node, pins, capacity, scratch, volume, memory, *, auxiliary, dedicated):
    """Would the writer's refresh expose work for this particular long poll?"""
    return db.execute(f"""SELECT 1 FROM tasks t {_JOINS}
        WHERE ((t.state='DEFERRED' AND t.not_before<=:now)
               OR (t.state='LEASED' AND t.lease_until<=:now))
          AND (NOT :auxiliary OR h.owner IS NULL) AND (NOT :dedicated OR t.node=:node)
          AND {_FITS} LIMIT 1""",
        dict(now=now, node=node, versions=pins, capacity=capacity, scratch=scratch, volume=volume,
             memory=memory, auxiliary=auxiliary, dedicated=dedicated, denied="[]", fallback=0)).fetchone()


def next_transition(db, now, *, through=float("inf")):
    """Earliest change in claim eligibility that needs no database commit.

    Both READY.not_before and DEFERRED.not_before are real deadlines.
    Provider windows, origin pacing and temporary custody can also change
    without an enqueue. An early recheck never confers a grant.
    """
    # A wave of refusals sets a different retry time per task. Until the
    # provider opens, only a reusable local input can bypass that clock.
    # Bound the filtered range to this poll, not the whole deferred backlog.
    return db.execute("""SELECT min(due_at) FROM (
        SELECT min(not_before) due_at FROM tasks WHERE state='READY' AND not_before>:now
        UNION ALL SELECT min(t.not_before) FROM tasks t INDEXED BY due
            WHERE t.state='DEFERRED' AND t.not_before>:now AND t.not_before<=:through
              AND (t.requests_max=0 OR EXISTS (SELECT 1 FROM providers p WHERE p.provider=t.provider
                   AND max(p.busy_until,p.next_epoch)<=t.not_before)
                   OR EXISTS (SELECT 1 FROM network_inputs i JOIN held_inputs h ON h.original=i.original
                      WHERE i.task_id=t.task_id AND h.until>t.not_before))
        UNION ALL SELECT min(lease_until) FROM tasks WHERE state='LEASED' AND lease_until>:now
        UNION ALL SELECT min(until) FROM held_inputs WHERE until>:now
        UNION ALL SELECT min(max(busy_until,next_epoch)) FROM providers WHERE max(busy_until,next_epoch)>:now
        UNION ALL SELECT min((window+1)*json_extract(policy,'$.window_seconds')) FROM providers
                    WHERE (window+1)*json_extract(policy,'$.window_seconds')>:now
        )""", {"now": now, "through": through}).fetchone()[0]


def candidates(db, now, node, capacity, scratch, volume, held, *, limit=1, versions=None, publisher=None, auxiliary=False,
               memory=0, denied=(), fallback=0):
    current = [parser_version()] if versions is None else list(versions)
    args = {"now": now, "node": node, "versions": wire(current).decode(), "capacity": capacity,
            "scratch": scratch, "volume": volume, "limit": limit, "memory": memory, "denied": wire(denied).decode()}
    args["fallback"] = fallback
    if publisher:
        from .publication import claim
        condition = _ELIGIBLE + (" AND h.owner IS NULL" if auxiliary else "")
        return claim(db, args, held, node in publisher["dedicated"], condition, _JOINS, auxiliary=auxiliary)
    rows = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram FROM tasks t INDEXED BY ready
         {_JOINS} WHERE {_ELIGIBLE} {_ORDER} LIMIT :limit""", args).fetchall()
    if not rows:
        return []
    if held:
        # Prefer reusing the original at equal explicit priority, even when its
        # next range is outside the lookahead. Do not sort the entire queue.
        cached = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram FROM held_inputs h
            JOIN network_inputs i ON i.original=h.original JOIN tasks t ON t.task_id=i.task_id
            LEFT JOIN working_sets w ON w.task_id=t.task_id
            WHERE h.owner=:node AND h.until>:now AND {_ELIGIBLE} {_ORDER} LIMIT 1""", args).fetchone()
        if cached and cached["priority"] == rows[0]["priority"]:
            return [cached]
    if rows[0]["requests_max"] and not rows[0]["reuse"]:
        # Older non-publishing hubs lack the ready-lane projection. An
        # independent service can lie entirely outside the global lookahead.
        args["leader"] = rows[0]["provider"]
        for provider, in db.execute("""SELECT p.provider FROM providers p
                LEFT JOIN provider_rounds r USING(provider)
                LEFT JOIN worker_rounds l ON l.provider=p.provider AND l.node=:node
                WHERE max(p.busy_until,p.next_epoch)<=:now
                AND p.provider NOT IN (SELECT value FROM json_each(:denied))
                ORDER BY coalesce(r.cycle,0),coalesce(l.turn,0),coalesce(r.turn,0),
                         p.provider<>:leader,p.provider""", args):
            if provider == args["leader"]:
                break
            args["provider"] = provider
            head = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram
                FROM tasks t INDEXED BY ready_network {_JOINS}
                WHERE t.provider=:provider AND t.requests_max>0 AND h.owner IS NULL AND {_ELIGIBLE}
                {_ORDER} LIMIT :limit""", args).fetchall()
            if head:
                rows = head
                break
    if rows[0]["requests_max"] and not rows[0]["reuse"] and db.execute(
            "SELECT 1 FROM provider_feedback WHERE provider=?", (rows[0]["provider"],)).fetchone():
        # Within the selected provider preserve priorities, but rotate
        # among ready contracts. A stream of text cannot starve OCR or members.
        args["provider"] = rows[0]["provider"]
        rotated = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(c.turn,0) served,coalesce(w.bytes,:fallback) ram
            FROM tasks t INDEXED BY ready_network {_JOINS}
            LEFT JOIN contract_turns c ON c.provider=t.provider
                AND c.contract=CASE WHEN json_extract(t.description,'$.format')='periodical'
                     THEN '{_EDITION_TURN}' ELSE json_extract(t.description,'$.contract') END
            WHERE t.provider=:provider AND t.requests_max>0 AND h.owner IS NULL AND {_ELIGIBLE}
            ORDER BY served,t.priority DESC,t.not_before,t.enqueued,t.rowid LIMIT :limit""", args).fetchall()
        if rotated:
            rows = [r for r in rotated if r["served"] == rotated[0]["served"]]
    return [r for r in rows if r["priority"] == rows[0]["priority"]]


def _opening(db, params, dedicated, checked):
    """Test one projected opening at most once in this claim transaction."""
    key = params["provider"], params["now"]
    if checked is not None and key in checked:
        return checked[key]
    if dedicated is not None:
        from .queue_shapes import ROOM
        # Both primary and auxiliary forecasts require h.owner IS NULL.
        # No reuse is possible in this probe, so even a primary needs the
        # download scratch space. A shape match alone never grants work.
        possible = db.execute(f"""SELECT 1 FROM shape_counts
            WHERE provider=:provider AND network=1
            AND version IN (SELECT value FROM json_each(:versions))
            AND provider NOT IN (SELECT value FROM json_each(:denied))
            AND {ROOM} LIMIT 1""", dict(params, dedicated=int(dedicated), auxiliary=1)).fetchone()
    else:
        possible = True
    match = bool(possible and db.execute(f"""SELECT 1 FROM tasks t INDEXED BY ready_network {_JOINS}
        WHERE t.provider=:provider AND t.requests_max>0 AND h.owner IS NULL
        AND (NOT :dedicated OR t.node=:node) AND {_ELIGIBLE} LIMIT 1""",
        dict(params, dedicated=int(bool(dedicated)))).fetchone())
    if checked is not None:
        checked[key] = match
    return match


def stream_delay(db, now, delay, node, capacity, scratch, volume, versions, *, dedicated,
                 memory, denied, fallback):
    """Short polls should not sleep through a known, compatible service opening."""
    params = dict(node=node, versions=wire(versions).decode(), capacity=capacity, scratch=scratch,
                  volume=volume, memory=memory, denied=wire(denied).decode(), fallback=fallback,
                  dedicated=dedicated, after=now)
    for provider, due in db.execute("""SELECT provider,max(next_epoch,busy_until) FROM providers
            WHERE max(next_epoch,busy_until)>? AND max(next_epoch,busy_until)<? ORDER BY 2""",
            (now, now+delay)):
        params.update(provider=provider, now=due)
        if _opening(db, params, dedicated, None) or db.execute(f"""
                SELECT 1 FROM tasks t INDEXED BY due {_JOINS}
                WHERE t.state='DEFERRED' AND t.not_before>:after AND t.not_before<=:now
                  AND t.provider=:provider AND t.requests_max>0 AND h.owner IS NULL
                  AND (NOT :dedicated OR t.node=:node) AND {_FITS} LIMIT 1""", params).fetchone():
            return max(.1, due-now)
    return delay


def wake_hint(db, now, node, capacity, scratch, volume, versions, idle, *, publisher=None, **fit):
    """Forecast and cooldown share only exact same-provider, same-time tests."""
    dedicated = node in publisher["dedicated"] if publisher else None
    checked = {}
    for reason, predict in (("provider_forecast", forecast), ("provider_cooldown", cooldown)):
        wait = predict(db, now, node, capacity, scratch, volume, versions, idle,
                       _dedicated=dedicated, _checked=checked, **fit)
        if wait is not None:
            return reason, wait
    return None


def cooldown(db, now, node, capacity, scratch, volume, versions, idle, *, memory=0, denied=(),
             fallback=0, _dedicated=None, _checked=None):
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
                  "capacity": capacity, "scratch": scratch, "volume": volume,
                  "memory": memory, "denied": wire(denied).decode(), "fallback": fallback}
        if _opening(db, params, _dedicated, _checked):
            return due - now
    return None


def forecast(db, now, node, capacity, scratch, volume, versions, idle, *, memory=0, denied=(),
             fallback=0, _dedicated=None, _checked=None):
    """A wake hint from recent service time. It never makes a busy provider eligible."""
    args = {"now": now, "node": node, "versions": wire(versions).decode(),
            "capacity": capacity, "scratch": scratch, "volume": volume,
            "memory": memory, "denied": wire(denied).decode(), "fallback": fallback}
    delays = []
    for provider, due, busy, delay, duration, issued, width in db.execute("""
          SELECT p.provider,p.next_epoch,p.busy_until,f.delay,f.duration,a.issued,
                 CASE WHEN max(p.interval,f.header_rate,f.robots)>0 THEN 1 ELSE coalesce(w.width,1) END
          FROM provider_feedback f JOIN providers p USING(provider)
          LEFT JOIN origin_windows w USING(provider)
          LEFT JOIN attempts a ON a.attempt_id=p.active AND a.reported IS NULL
          WHERE p.next_epoch<? AND (p.next_epoch>? OR p.busy_until>?)""", (now+idle, now, now)):
        if busy > now and (duration is None or (width == 1 and issued is None)):
            continue
        args.update(provider=provider, now=max(due, busy, now))
        if not _opening(db, args, _dedicated, _checked):
            continue
        if busy > now and width > 1:
            # p.active points at just the last grant, which may even be a
            # catalog request. Any outstanding grant can free the next slot.
            live = db.execute("SELECT count(*) FROM origin_grants WHERE provider=? AND deadline>?",
                              (provider, now)).fetchone()[0]
            completions = max(1, live-width+1)
            delays.append(max(due-now, duration*completions / max(width, live)))
        elif busy > now:
            delays.append(max(due-now, issued+duration+delay-now, duration/2))
        else:
            delays.append(due-now)
    return min(delays) if delays and 0 < min(delays) < idle else None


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


def depth(db, now, nodes, high, workers=None, *, rooms=None, published=None):
    """Count compatible work once. Discovery additionally uses live claim limits."""
    slots = {node: 0 for node in nodes}
    free, restricted = 0, {}
    allowed = {n: set(native.versions(workers[n]).values()) if workers else {parser_version()} for n in nodes}
    if rooms is not None:
        for n in nodes:
            allowed[n].intersection_update(rooms[n]["versions"])
    versions = sorted(set().union(*allowed.values()))
    sizes = ",t.output_max,CASE WHEN h.owner IS NULL THEN t.scratch ELSE 0 END" if rooms is not None else ""
    if rooms is not None:
        sizes += ",coalesce(w.bytes,0),t.provider"
    groups = "1,2,3,4,5,6,7" if rooms is not None else "1,2,3"
    params = {"now": now, "versions": wire(versions).decode()}
    stock = f"(h.owner IS NOT NULL OR {_PROVIDER})"
    grouped = None
    if published:
        from .queue_shapes import stock as shape_stock
        caps, provider = published
        params.update(formats=wire(caps).decode(), source=provider)
        grouped = shape_stock(db, params, now, rooms=rooms)
        stock = """t.task_id IN (SELECT task FROM published WHERE format IN (SELECT value FROM json_each(:formats))
                   AND (:source IS NULL OR provider=:source) AND due<=:now)"""
    if grouped is None:
        grouped = db.execute(f"""SELECT coalesce(h.owner,t.node),
            (SELECT group_concat(node_id) FROM missing_inputs m WHERE m.task_id=t.task_id),
            t.parser_version{sizes},count(*)
            FROM tasks t {_JOINS} WHERE t.state='READY' AND t.not_before<=:now
            AND t.parser_version IN (SELECT value FROM json_each(:versions)) AND {stock}
            GROUP BY {groups}""", params)
    for node, excluded, version, *limits, count in grouped:
        eligible = {n for n in nodes if version in allowed[n] and node in (None, n)}
        if excluded:
            eligible.difference_update(excluded.split(","))
        if rooms is not None:
            output, scratch, ram, provider = limits
            eligible = {n for n in eligible if rooms[n]["capacity"] >= output and rooms[n]["scratch"] >= scratch
                        and rooms[n].get("memory", 0) >= (ram or rooms[n].get("fallback", 0))
                        and provider not in rooms[n].get("denied", ())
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


def inspect(db, now, workers, *, online_s=600):
    """Explain pending work at inspection time. Capacity is checked on claim."""
    from .gate import _advertised
    live = {}
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='worker_room'").fetchone():
        since = now - online_s
        live = {node: _advertised(raw, since).get("versions") for node, raw in
                db.execute("SELECT node,caps FROM worker_room WHERE seen>=?", (since,))}
    result = {}
    for node, caps in workers.items():
        if "discovery" in caps:
            continue
        result[node] = dict(db.execute(f"""SELECT CASE
            WHEN t.node IS NOT NULL AND t.node!=:node THEN 'other_node'
            WHEN t.state='LEASED' AND t.lease_until>:now THEN 'leased'
            WHEN t.not_before>:now THEN 'not_due'
            WHEN t.parser_version NOT IN (SELECT value FROM json_each(:versions)) THEN 'capability'
            WHEN :live IS NOT NULL AND t.parser_version NOT IN (SELECT value FROM json_each(:live))
                THEN 'adapter_unavailable'
            WHEN {_MISSING} THEN 'original_missing'
            WHEN h.owner IS NOT NULL AND h.owner!=:node THEN 'other_cached_owner'
            WHEN h.owner=:node THEN 'cached'
            WHEN NOT {_PROVIDER} THEN 'provider_wait'
            ELSE 'ready' END AS reason,count(*) FROM tasks t {_CUSTODY}
            WHERE t.state IN ('READY','DEFERRED','LEASED') GROUP BY 1""",
            {"node": node, "versions": wire(native.versions(caps)).decode(), "now": now,
             "live": wire(live[node]).decode() if live.get(node) else None}))
    return result
