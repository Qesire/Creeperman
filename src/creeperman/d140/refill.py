"""Live worker room and advisory backfill, separate from the lease authority."""
from __future__ import annotations

from .common import decode, integer, require, wire

DDL = """
CREATE TABLE IF NOT EXISTS slot_feedback(
 node TEXT NOT NULL,slot INTEGER NOT NULL, reported REAL NOT NULL,
 available INTEGER, volume INTEGER, reserved INTEGER, workers INTEGER, parsers INTEGER,
 PRIMARY KEY(node,slot)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_cohorts(
 provider TEXT PRIMARY KEY, started REAL, total INTEGER, faults INTEGER, changed REAL);
"""


def observe(box, memory, limit, parsers):
    """Called before journaling the report. Replay uses the original measurement."""
    free = box.capacity()
    return dict(slot=box.stream_slot, available=memory or 0,
                volume=free["available_volume_bytes"], reserved=free["reserved"],
                workers=limit, parsers=parsers)


def validate(frontier, node, room):
    require(frontier.publisher and node in (frontier.publisher["claimants"] or ())
            and type(room) is dict and set(room) == {"slot", "available", "volume", "reserved", "workers", "parsers"},
            "unknown node room report")
    from .pool_capacity import identifiers
    integer(room["slot"], 0, identifiers(frontier.limits)-1)
    integer(room["workers"], 1, identifiers(frontier.limits))
    integer(room["parsers"], 1, room["workers"])
    for key in ("available", "volume", "reserved"):
        integer(room[key], 0, 2**63-1)


def accept(db, node, room, now, *, task, reported_slot):
    db.execute("""INSERT OR REPLACE INTO slot_feedback
                  VALUES(?,?,?,?,?,?,?,?)""", (node, room["slot"], now, room["available"],
                 room["volume"], room["reserved"], room["workers"], room["parsers"]))
    # A report can free the just-completed reservation, never add a
    # capability, revive a paused slot or raise registered machine limits.
    prior = db.execute("""SELECT r.caps,r.capacity,r.scratch,r.volume,s.reserve,s.ram,s.outbox,s.scratch,s.volume
               FROM worker_room r JOIN worker_status s USING(node) WHERE node=?""", (node,)).fetchone()
    if not prior or not reported_slot:
        return
    offer = decode(prior[0])
    groups = offer.get("slots", [])
    if not any(str(room["slot"]) in group["seen"] for group in groups):
        return
    ram = max(0, min(room["available"], prior[5] or 0) - prior[4])
    if "ram_reserved" in offer.get("balance", {}):
        # The latest RAM sample may be below the total in-flight demand.
        # A clipped zero cannot say how much of the deficit remains.
        left = offer["balance"]
        left["ram_reserved"] = max(0, left["ram_reserved"]-task["ram"])
        ram = max(0, ram-left["ram_reserved"])
    offer["memory"] = min(ram, offer["memory"] + task["ram"])
    offer["workers"], offer["parsers"] = room["workers"], room["parsers"]
    # The worker measured volume while its journal still reserved the
    # unspent output. Credit only that part. Actual frames still occupy
    # disk until unlink, and a retained continuation still needs its input.
    released = min(room["reserved"], task["output_max"]-task["written"])
    scratch = task["scratch"]
    if "balance" in offer:
        left = offer["balance"]
        left["capacity"] += released
        left["soft"] += released
        left["scratch"] += scratch
        left["volume"] = min(room["volume"]+released, left["volume"]+released+scratch)
        capacity = max(0, left["capacity"]) if left["soft"] > 0 else 0
        work, volume = max(0, left["scratch"]), max(0, left["volume"])
        # The portal reads worker_status. Keep the physical free space there
        # even when the soft watermark stops new discovery in worker_room.
        db.execute("""UPDATE worker_status SET usable=?,outbox=?,scratch=?,volume=?,soft=? WHERE node=?""",
                   (offer["memory"], max(0, left["capacity"]), work, volume, max(0, left["soft"]), node))
    else:
        # Pre-upgrade observations have no signed balances. Retain their
        # conservative ceiling until the next claim refreshes the offer.
        capacity = min(prior[6], prior[1]+released)
        work = min(prior[7], prior[2]+scratch)
        volume = min(prior[8], room["volume"], prior[3]+released+scratch)
    db.execute("""UPDATE worker_room SET caps=?,capacity=?,scratch=?,volume=? WHERE node=?""",
               (wire(offer), capacity, work, volume, node))


def _sizes(db, params, grouped):
    # Apply the individual fit *before* the lookahead limit. One page of
    # oversized entries can otherwise conceal every usable sibling slot.
    from .queue_shapes import ROOM
    if grouped:
        return db.execute(f"""SELECT output,scratch,CASE WHEN ram<0 THEN :fallback ELSE ram END,n
            FROM shape_counts WHERE provider=:provider AND network=:network
            AND version IN (SELECT value FROM json_each(:versions)) AND {ROOM} LIMIT :n""", params)
    # Due dates, missing files and temporary custody are per-task exceptions
    # to the summary. An auxiliary slot cannot borrow another slot's input.
    return db.execute(f"""SELECT s.output,s.scratch,CASE WHEN s.ram<0 THEN :fallback ELSE s.ram END,1
            FROM published b CROSS JOIN ready_shape s ON s.task=b.task
            WHERE b.provider=:provider AND b.network=:network AND b.due<=:now
            AND b.version IN (SELECT value FROM json_each(:versions)) AND {ROOM}
            AND NOT EXISTS (SELECT 1 FROM missing_inputs m WHERE m.task_id=b.task AND m.node_id=:node)
            AND NOT EXISTS (SELECT 1 FROM network_inputs i JOIN held_inputs h USING(original)
                            WHERE i.task_id=b.task AND h.until>:now)
            LIMIT :n""", params)


def headroom(db, now, versions, denied, limit, *, node, dedicated, offer=None, scoped=False):
    """One indexed offer per compatible origin. No grant, token or task is consumed.

    Origins share their window across formats. Do not wake sixty clients for
    the same remaining slot. No eligibility decision depends on these hints.
    """
    if offer is not None:
        capacity, soft, scratch, volume, memory, fallback = offer
        if not min(capacity, soft, volume):
            return 0
        from .queue_shapes import fits
        groups = fits(db, dict(now=now, node=node, versions=wire(versions).decode(), denied=wire(sorted(denied)).decode(),
                      capacity=capacity, scratch=scratch, volume=volume, memory=memory, fallback=fallback),
                      dedicated, auxiliary=True)
        if not groups:
            return 0
        grouped = not (db.execute("SELECT 1 FROM published WHERE due>? LIMIT 1", (now,)).fetchone()
                       or db.execute("SELECT 1 FROM missing_inputs LIMIT 1").fetchone()
                       or db.execute("SELECT 1 FROM held_inputs WHERE until>? LIMIT 1", (now,)).fetchone())
    from . import outlets
    local = outlets.room(db,node,now) if scoped else {}
    windows = db.execute("""SELECT b.provider,b.network,sum(b.n),
        CASE WHEN NOT b.network THEN :lim
             WHEN max(p.busy_until,p.next_epoch)>:now THEN 0
             WHEN w.width IS NULL OR max(p.interval,f.robots,f.header_rate)>0 THEN 1
             ELSE w.width-(SELECT count(*) FROM origin_grants g
                          WHERE g.provider=b.provider AND g.deadline>:now) END
        FROM published_counts b LEFT JOIN providers p USING(provider)
        LEFT JOIN origin_windows w USING(provider)
        LEFT JOIN provider_feedback f USING(provider)
        WHERE b.version IN (SELECT value FROM json_each(:versions))
        AND b.provider NOT IN (SELECT value FROM json_each(:denied))
        GROUP BY b.provider,b.network""",
        dict(now=now, lim=limit, versions=wire(versions).decode(), denied=wire(sorted(denied)).decode()))
    more = 0
    for provider, network, count, open_slots in windows:
        if network and provider in local:
            open_slots = min(max(0,open_slots),local[provider])
        n = min(count, max(0, open_slots), limit-more)
        if not n:
            continue
        if offer is not None:
            # Bound lookahead by actual residual capacity, including the other
            # slots' outstanding reservations. Never deserialize task bodies.
            compatible = [v for p, v, net in groups if p == provider and net == network]
            if not compatible:
                continue
            params = dict(provider=provider, network=network, versions=wire(compatible).decode(),
                          now=now, node=node, dedicated=int(dedicated), auxiliary=1, n=n,
                          capacity=capacity, scratch=scratch, volume=volume, memory=memory, fallback=fallback)
            for output, work, ram, copies in _sizes(db, params, grouped):
                for _ in range(min(copies, n)):
                    if not soft or output > capacity or work > scratch or output+work > volume or ram > memory:
                        break
                    capacity -= output
                    soft = max(0, soft-output)
                    scratch -= work
                    volume -= output+work
                    memory -= ram
                    more += 1
                    n -= 1
                if not n or not soft:
                    break
        else:
            more += n
        if more == limit:
            break
    return more


class Cohort:
    """Charge an origin once per congestion episode, never once per socket.

    A failed archive member remains a retry even during healthy traffic.
    Local failures alone cause a window reduction only if the current
    cohort has no more successful replies than transient errors. Explicit
    service backoff and provider rate floors are always applied immediately.
    """
    def __init__(self, db, row, now, provider):
        self.db, self.now, self.provider = db, now, provider
        self.issued = row["issued"]
        prior = db.execute("SELECT started,total,faults,changed FROM source_cohorts WHERE provider=?",
                           (provider,)).fetchone()
        self.started, self.total, self.faults, self.changed = prior or (now, 0, 0, 0)
        self.overlap = self.issued < self.changed

    def pressure(self, transient, good, bad, wait):
        if self.overlap:
            return False
        if not (good or bad):
            return False
        width = self.db.execute("SELECT width FROM origin_windows WHERE provider=?", (self.provider,)).fetchone()[0]
        required = max(2, width)
        if self.total and self.now-self.started > max(1, self.now-self.issued) * required:
            self.total, self.faults, self.started = 0, 0, self.now
        self.total += 1
        self.faults += int(bad)
        urgent = bad and (wait or not transient)
        finished = self.total >= required
        pressure = bool(urgent or (finished and self.faults*2 >= self.total and self.faults >= 2))
        if finished or urgent:
            self.total, self.faults, self.started = 0, 0, self.now
        if pressure:
            self.changed = self.now
        self.db.execute("INSERT OR REPLACE INTO source_cohorts VALUES(?,?,?,?,?)",
                        (self.provider, self.started, self.total, self.faults, self.changed))
        return pressure

    def hold(self, delay, duration, failures, wait):
        return 0 if wait else delay
