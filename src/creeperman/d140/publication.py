"""Durable ready-only feature index. Publication, cursor advancement and leasing are atomic.

The rows contain routing metadata only. Neither an idle poll nor a publisher
needs to deserialize the queue. The canonical task remains the sole identity.
"""
from __future__ import annotations

import math
import shutil

from .common import integer, require, wire
from . import queue_shapes, potential


def _fields(r):
    return f"""{r}.task_id,{r}.provider,json_extract({r}.description,'$.format'),
        CASE WHEN json_extract({r}.description,'$.format')='periodical' THEN '@periodical'
             ELSE coalesce(json_extract({r}.description,'$.contract'),'') END,
        {r}.parser_version,{r}.requests_max>0,{r}.priority,{r}.not_before,{r}.enqueued,{r}.rowid"""


DDL = f"""
CREATE INDEX IF NOT EXISTS active_directory_tasks ON tasks(provider,state)
 WHERE state IN ('READY','LEASED','DEFERRED');
CREATE TABLE IF NOT EXISTS published(
 task TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,provider TEXT NOT NULL,
 format TEXT NOT NULL,shape TEXT NOT NULL,version TEXT NOT NULL,network INTEGER NOT NULL,
 priority INTEGER,due REAL,created REAL,sequence INTEGER);
CREATE INDEX IF NOT EXISTS published_lane ON published(
 provider,shape,version,network,priority DESC,due,created,sequence);
CREATE INDEX IF NOT EXISTS published_stock ON published(format,provider,due);
CREATE TABLE IF NOT EXISTS published_counts(
 provider TEXT,shape TEXT,version TEXT,network INTEGER,n INTEGER NOT NULL,
 PRIMARY KEY(provider,shape,version,network)) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS published_inc AFTER INSERT ON published BEGIN
 INSERT INTO published_counts VALUES(NEW.provider,NEW.shape,NEW.version,NEW.network,1)
 ON CONFLICT(provider,shape,version,network) DO UPDATE SET n=n+1;
END;
CREATE TRIGGER IF NOT EXISTS published_dec AFTER DELETE ON published BEGIN
 UPDATE published_counts SET n=n-1 WHERE provider=OLD.provider AND shape=OLD.shape
 AND version=OLD.version AND network=OLD.network;
 DELETE FROM published_counts WHERE n=0 AND provider=OLD.provider AND shape=OLD.shape
 AND version=OLD.version AND network=OLD.network;
END;
CREATE TRIGGER IF NOT EXISTS publish_ready AFTER INSERT ON tasks WHEN NEW.state='READY' BEGIN
 INSERT INTO published SELECT {_fields("NEW")};
END;
CREATE TRIGGER IF NOT EXISTS refresh_ready AFTER UPDATE OF
 state,description,not_before,priority,parser_version,provider,requests_max,enqueued ON tasks
 WHEN OLD.state='READY' OR NEW.state='READY' BEGIN
 DELETE FROM published WHERE task=OLD.task_id;
 INSERT INTO published SELECT {_fields("NEW")} WHERE NEW.state='READY';
END;
CREATE TABLE IF NOT EXISTS publication_runs(
 at REAL,elapsed_ms REAL,rows INTEGER,created INTEGER,commits INTEGER,write_ms REAL);
CREATE INDEX IF NOT EXISTS publication_time ON publication_runs(at);
CREATE TABLE IF NOT EXISTS claim_samples(
 at REAL, node TEXT, granted INTEGER, wait_reason TEXT, elapsed_ms REAL, queue_ms REAL);
CREATE INDEX IF NOT EXISTS sample_time ON claim_samples(at);
CREATE TABLE IF NOT EXISTS edition_buffer(
 lane TEXT PRIMARY KEY, filling INTEGER NOT NULL CHECK (filling IN (0,1)));
""" + queue_shapes.DDL + potential.DDL


def configure(frontier, options):
    if options is None:
        return None
    require(isinstance(options, dict) and set(options) <= {"reserve_bytes", "parallel", "dedicated", "claimants"},
            "invalid publication configuration")
    parallel = options.get("parallel", [])
    require(type(parallel) is list and len(set(parallel)) == len(parallel)
            and all(k in frontier.providers and "adaptive" in frontier.providers[k] for k in parallel),
            "parallel scheduling requires measured feedback")
    dedicated = options.get("dedicated", [])
    require(type(dedicated) is list and set(dedicated) <= set(frontier.workers), "unknown dedicated worker")
    claimants = options.get("claimants")
    require(claimants is None or type(claimants) is list and claimants and set(dedicated) <= set(claimants)
            and all(isinstance(n, str) and n for n in claimants), "empty publication roster")
    return dict(parallel=parallel, dedicated=dedicated, claimants=claimants,
                reserve_bytes=integer(options["reserve_bytes"]))


def initialize(db):
    queue_shapes.initialize(db)
    potential.initialize(db)
    if not db.execute("SELECT 1 FROM identity WHERE name='edition-counts-v1'").fetchone():
        db.execute("DELETE FROM edition_live")
        db.execute("""INSERT INTO edition_live SELECT task_id,json_extract(description,'$.edition.series')
            FROM tasks WHERE state IN ('READY','LEASED') AND json_extract(description,'$.format')='periodical'""")
        db.execute("INSERT INTO identity VALUES('edition-counts-v1',?)", (wire({"schema": 1}),))
    if db.execute("SELECT 1 FROM identity WHERE name='ready-features-v1'").fetchone():
        return
    # Handles existing production rows, even if another connection published
    # in the short gap between DDL setup and the initial fill.
    db.execute("DELETE FROM published")
    db.execute(f"INSERT INTO published SELECT {_fields('t')} FROM tasks t WHERE state='READY'")
    db.execute("INSERT INTO identity VALUES('ready-features-v1',?)", (wire({"version": 1}),))


def room(frontier):
    # This is a disk watermark for source descriptions, not a request quota.
    return max(0, (shutil.disk_usage(frontier.path.parent).free -
                   frontier.publisher["reserve_bytes"]) // frontier.limits.rpc)


def cover(frontier, db, now, nodes, lane):
    """Hold enough stock for an observed replenishment cycle if the other lanes run dry.

    Count real leases, never the number of polling clients. A single machine
    running multiple slots scales up without provisioning fake workers.
    """
    cfg = frontier.discovery
    count = len(nodes)
    period = 2 * frontier.idle_seconds
    granted = db.execute("""SELECT coalesce(sum(granted),0) FROM claim_samples
        WHERE at>=? AND at<=? AND node IN (SELECT value FROM json_each(?))""",
        (now-period, now, wire(sorted(nodes)).decode())).fetchone()[0]
    cost = [max(0, finished-start) for start, finished in db.execute("""SELECT issued,reported
        FROM discovery_attempts WHERE lane=? AND issued>=? AND reported IS NOT NULL AND reported<=?
        ORDER BY issued DESC LIMIT 16""", (lane, now-cfg["online_s"], now))]
    cost.sort()
    acquisition = cost[math.ceil(.95*len(cost))-1] if cost else 0
    emission = db.execute("""SELECT max(elapsed_ms) FROM publication_runs
        WHERE at>=? AND at<=? AND created>0""", (now-cfg["online_s"], now)).fetchone()[0] or 0
    seconds = frontier.idle_seconds + acquisition + emission/1000
    # A busy lane can temporarily become the only producer. Replenish ahead
    # of a full retry cycle and leave one more cycle before asking again.
    units = math.ceil(granted*seconds / period / count)
    # D112's reserve is a fleet-wide number of editions. Split across
    # compatible online claimants, never multiply it by the fleet size.
    reserve = cfg.get("edition_buffer") if lane == "periodical" else None
    if reserve:
        return (max(cfg["low"], units, math.ceil(reserve["low"]/count)),
                max(cfg["high"], 2*units, math.ceil(reserve["high"]/count)))
    return max(cfg["low"], units), max(cfg["high"], 2*units)


def demand(frontier, db, now, caps, nodes, rooms, provider, *, lane="periodical"):
    """One busy source cannot suppress a different format or service.

    Count ready *stock*, not the instantaneous right to start a network
    operation. Never refill six more editions on every occupied provider.
    """
    from . import dispatch
    free = room(frontier)
    if not free:
        return 0, "disk_pressure"
    low, high = cover(frontier, db, now, nodes, lane)
    slots, shared, need = dispatch.depth(db, now, list(nodes), high, nodes, rooms=rooms,
                                        published=(sorted(caps), provider))
    refill = sum(max(0, low-n) for n in slots.values()) > shared
    if lane == "periodical" and frontier.discovery.get("edition_buffer"):
        row = db.execute("SELECT filling FROM edition_buffer WHERE lane=?", (lane,)).fetchone()
        was = bool(row and row[0])
        refill = bool(need and (refill or was))
        if was != refill:
            db.execute("INSERT OR REPLACE INTO edition_buffer VALUES(?,?)", (lane, int(refill)))
    if not refill:
        return 0, "buffered"
    return min(need, free), "needed"


def claim(db, args, held, dedicated, eligibility, joins, *, auxiliary=False):
    """Visit nonempty compatible lanes, then fetch only a bounded priority window."""
    params = dict(args)
    if dedicated:
        eligibility += " AND t.node=:node"
    if held:
        hit = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram
            FROM held_inputs h JOIN network_inputs i ON i.original=h.original
            JOIN tasks t ON t.task_id=i.task_id LEFT JOIN working_sets w ON w.task_id=t.task_id
            WHERE h.owner=:node AND h.until>:now AND {eligibility}
            ORDER BY t.priority DESC,t.not_before,t.enqueued,t.rowid LIMIT 1""", params).fetchone()
        if hit:
            return [hit]
    params.update(dedicated=int(dedicated), auxiliary=int(auxiliary))
    # Empty or cooling lanes cost one indexed lookup, independent of queue size.
    lanes = db.execute(f"""SELECT b.provider,b.shape,b.version,b.network,
        coalesce(r.cycle,0),coalesce(l.turn,0),coalesce(r.turn,0),coalesce(r.grants,0)
        FROM published_counts b
        LEFT JOIN provider_rounds r ON r.provider=CASE WHEN b.network THEN b.provider ELSE '' END
        LEFT JOIN worker_rounds l ON l.provider=r.provider AND l.node=:node
        LEFT JOIN providers p ON p.provider=b.provider LEFT JOIN contract_turns c
        ON c.provider=b.provider AND c.contract=b.shape
        WHERE b.version IN (SELECT value FROM json_each(:versions))
        AND b.provider NOT IN (SELECT value FROM json_each(:denied))
        AND (NOT b.network OR max(p.busy_until,p.next_epoch)<=:now)
        AND {queue_shapes.LANE}
        ORDER BY coalesce(c.turn,0),b.provider,b.shape,b.version,b.network""", params).fetchall()
    # A provider gets one position, however many calendars, contracts or
    # ranked arms it published. Only successful leases move it to the tail.
    # Keep the existing rank/tie order for origins that have never run.
    ranked = potential.enabled(db) == "rank"
    explore = ranked and potential.probing(db, params)
    slow = potential.stragglers(db, params, lanes) if ranked and not explore else set()
    groups = {}
    for provider, shape, version, network, cycle, local, turn, grants in lanes:
        # A fleet-wide probe every N grants alone would revisit the same
        # provider forever when the number of runnable origins divides N.
        probe = explore or bool(network and (grants+1) % potential.EXPLORE_EVERY == 0)
        # Fleet rounds bound starvation. Within one round prefer the
        # worker's least recently served source to break stable node/site pairs.
        key = (bool(network and provider in slow), cycle, local, turn, probe)
        groups.setdefault(key, []).append((provider, shape, version, network))
    for key in sorted(groups):
        group, probe = groups[key], key[-1]
        if ranked:
            if probe:
                # During a rolling activation a priority head can predate its
                # rank slot. Give it a chance even within a busy provider.
                head = _head(db, params, group, eligibility, joins)
                if head and not db.execute("SELECT 1 FROM source_slots WHERE task=?",
                                           (head[0]["task_id"],)).fetchone():
                    return head[:1]
            best = potential.claim(db, params, group, eligibility, joins, explore=probe)
            if best:
                return best
        # Pre-activation READY rows may still be awaiting classification.
        # Try them here, before granting another provider a second turn.
        matches = _head(db, params, group, eligibility, joins)
        if matches:
            return matches
    return []


def _head(db, params, lanes, eligibility, joins):
    for provider, shape, version, network in lanes:
        params.update(provider=provider, shape=shape, version=version, network=network)
        matches = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram
            FROM published s INDEXED BY published_lane CROSS JOIN tasks t ON t.task_id=s.task {joins}
            WHERE s.provider=:provider AND s.shape=:shape AND s.version=:version AND s.network=:network
             AND s.due<=:now AND {eligibility}
            ORDER BY s.priority DESC,s.due,s.created,s.sequence LIMIT :limit""", params).fetchall()
        if matches:
            return [row for row in matches if row["priority"] == matches[0]["priority"]]
    return []


def turn(db, provider, key):
    db.execute("""INSERT INTO contract_turns VALUES(?,?,(SELECT coalesce(max(turn),0)+1 FROM contract_turns))
                    ON CONFLICT(provider,contract) DO UPDATE SET turn=excluded.turn""", (provider, key))


def stats(db, now, duration=900):
    start = now-duration
    total, grants, served, idle = db.execute("""SELECT count(*),coalesce(sum(granted),0),
        count(CASE WHEN granted>0 THEN 1 END),count(CASE WHEN granted=0 THEN 1 END)
        FROM claim_samples WHERE at>=?""", (start,)).fetchone()

    def percentile(column, quantile):
        row = db.execute(f"""SELECT {column} FROM claim_samples WHERE at>=?
            ORDER BY {column} LIMIT 1 OFFSET ?""", (start, max(0, int((total-1)*quantile)))).fetchone()
        return None if not row else round(row[0], 3)

    rows, jobs, commits, busy, locked = db.execute("""SELECT sum(rows),sum(created),sum(commits),sum(elapsed_ms),
        sum(write_ms) FROM publication_runs WHERE at>=?""", (start,)).fetchone()
    ready = db.execute("SELECT coalesce(sum(n),0) FROM published_counts").fetchone()[0]
    return dict(seconds=duration, claims=total, granted=grants, served=served, empty=idle,
                p50_ms=percentile("elapsed_ms", .50), p95_ms=percentile("elapsed_ms", .95),
                lock_p95_ms=percentile("queue_ms", .95), ready=ready, rows=rows or 0,
                published=jobs or 0, commits=commits or 0, write_ms=round(locked or 0, 3),
                active_per_second=round(jobs*1000/busy, 2) if busy else None)
