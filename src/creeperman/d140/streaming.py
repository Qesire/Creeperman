"""Minimal retry journals for parallel direct submissions.

A lane retains a receipt until it can piggyback confirmation of local unlink
on its next claim. The receipt can arrive before or after local verification
on the controller. No producer endpoint or reverse ACK poll is involved.
"""
from __future__ import annotations

from .common import digest, identifier, integer, require

DDL = """
CREATE TABLE IF NOT EXISTS producer_retired(
 batch_id TEXT PRIMARY KEY REFERENCES batches, at REAL NOT NULL);
CREATE TRIGGER IF NOT EXISTS direct_received AFTER UPDATE OF state ON batches
 WHEN NEW.state='RECEIVED' AND EXISTS(SELECT 1 FROM producer_retired WHERE batch_id=NEW.batch_id)
 BEGIN
 UPDATE batches SET state='CLEANED',cleaned=(SELECT at FROM producer_retired WHERE batch_id=NEW.batch_id)
   WHERE batch_id=NEW.batch_id;
END;
"""


def confirmations(db, page, slot):
    return {"slot": integer(slot), "unlinked": [
        dict(batch_id=row[0], attempt_id=row[1], sha256=row[2])
        for row in db.execute("""SELECT batch_id,attempt_id,sha256 FROM files
                                WHERE state='PUSHED' ORDER BY batch_id LIMIT ?""", (page,))]}


def accept(db, node, stream, now, page):
    require(type(stream) is dict and set(stream) == {"slot", "unlinked"}, "invalid direct cleanup")
    count = 0
    integer(stream["slot"])
    require(isinstance(stream["unlinked"], list) and len(stream["unlinked"]) <= page,
            "oversize direct cleanup")
    for item in stream["unlinked"]:
        bid = digest(item["batch_id"])
        prior = db.execute("""SELECT b.batch_id FROM batches b JOIN direct_reports d USING(attempt_id)
            WHERE b.batch_id=? AND b.attempt_id=? AND b.node_id=? AND b.sha256=?""",
                           (bid, identifier(item["attempt_id"]), node, digest(item["sha256"]))).fetchone()
        require(prior, "unbound producer deletion")
        db.execute("INSERT OR IGNORE INTO producer_retired VALUES(?,?)", (bid, now))
        db.execute("UPDATE batches SET state='CLEANED',cleaned=? WHERE batch_id=? AND state='RECEIVED'", (now, bid))
        count += 1
    return count


def complete(db, stream, result):
    require(result.get("unlinked") == len(stream["unlinked"]), "missing direct confirmation")
    for item in stream["unlinked"]:
        db.execute("""DELETE FROM files WHERE state='PUSHED' AND batch_id=? AND attempt_id=? AND sha256=?""",
                   (digest(item["batch_id"]), identifier(item["attempt_id"]), digest(item["sha256"])))


def reservations(db, node, now, fallback, *, margin=None):
    """Charge all live journals once in the current claim's transaction.

    Return RAM, output and scratch. A reused input still needs parser RAM and
    output space, but no new download space. A retained native document
    has zero requests on both task and attempt and still stages parser
    output. With a safety margin, also return the shared parser pool floor.
    Never reuse this accounting across claims.
    """
    # One parser pool serves all transfers. Preserve the largest live
    # allocation across downsizing, until its leases finish. Older grants
    # have no breakdown, so preserve the last observed total floor once.
    parser = ",a.parser_reserve" if margin is not None else ""
    pool = "" if margin is None else """,coalesce(max(coalesce(l.parser_reserve,
        (SELECT max(0,reserve-:margin) FROM worker_status WHERE node=:node))),0)"""
    # The default plan starts at expiry and fetches every other node's
    # leases. Probe the two small indexes before fetching any row bodies.
    # OFFSET stops after at most live+1 entries even if a failed node has
    # years of unreported attempts. The original HTTP grant may expire
    # before a renewed lease, so only the task's lease_until is decisive.
    return tuple(db.execute(f"""
        WITH pressure AS (
            SELECT EXISTS(SELECT 1 FROM attempts WHERE node_id=:node AND reported IS NULL
                LIMIT 1 OFFSET (SELECT count(*) FROM tasks WHERE state='LEASED' AND lease_until>:now)
            ) AS backlog
        ), live AS (
            SELECT t.task_id,a.attempt_id,t.output_max,t.scratch,a.requests_max,t.requests_max AS network{parser}
            FROM pressure CROSS JOIN attempts a CROSS JOIN tasks t
                ON t.task_id=a.task_id AND t.attempt_id=a.attempt_id
            WHERE NOT backlog AND a.node_id=:node AND a.reported IS NULL
                AND t.state='LEASED' AND t.lease_until>:now
            UNION ALL
            SELECT t.task_id,a.attempt_id,t.output_max,t.scratch,a.requests_max,t.requests_max AS network{parser}
            FROM pressure CROSS JOIN tasks t CROSS JOIN attempts a
                ON t.task_id=a.task_id AND t.attempt_id=a.attempt_id
            WHERE backlog AND a.node_id=:node AND a.reported IS NULL
                AND t.state='LEASED' AND t.lease_until>:now
        )
        SELECT coalesce(sum(coalesce(p.bytes,
                    (SELECT w.bytes FROM working_sets w WHERE w.task_id=l.task_id),:fallback)),0),
               coalesce(sum(l.output_max),0),
               coalesce(sum(CASE WHEN l.requests_max>0 OR l.network=0 THEN l.scratch ELSE 0 END),0){pool}
        FROM live l LEFT JOIN pool_inflight p ON p.attempt_id=l.attempt_id
    """, dict(node=node, now=now, fallback=fallback, margin=margin)).fetchone())


def balance(capacity, scratch, volume, soft, output, work):
    # Keep signed values for asynchronous releases. A later, smaller offer
    # can already be overdrawn by earlier leases.
    return dict(capacity=capacity-output, scratch=scratch-work, volume=volume-output-work, soft=soft-output)


def remaining(db, node, now, capacity, scratch, volume, soft, *, reserved=None):
    # Concurrent independent journals share a physical volume. Subtract other
    # live leases even before those processes have actually allocated space.
    if reserved is None:
        output, work = db.execute("""SELECT coalesce(sum(t.output_max),0),
                coalesce(sum(CASE WHEN a.requests_max>0 OR t.requests_max=0 THEN t.scratch ELSE 0 END),0)
            FROM attempts a JOIN tasks t ON t.attempt_id=a.attempt_id AND a.task_id=t.task_id
            WHERE a.node_id=? AND a.reported IS NULL AND t.state='LEASED' AND t.lease_until>?""",
                                  (node, now)).fetchone()
    else:
        _, output, work = reserved
    return tuple(max(0, n) for n in balance(capacity, scratch, volume, soft, output, work).values())
