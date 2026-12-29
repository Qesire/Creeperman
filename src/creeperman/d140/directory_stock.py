"""Bounded, provider-local inventory control. All input is from existing receipts."""
from __future__ import annotations

from math import ceil

from . import dispatch, pacing, publication
from .common import MIB, integer


def _p90(values):
    return sorted(values)[ceil(.9 * len(values))-1] if values else 0.0


def target(now, samples, searches, interval, minimum, maximum, *, completed=None):
    """A ready reserve for one replenishment plus a second cycle when refilling.

    Samples are (issued, network released, reported). The denominator includes
    gaps between jobs and time since the last completion, never idle polls.
    """
    span = max(1., now - min(s[0] for s in samples)) if samples else 1.
    rate = len(samples) / span
    successful = len(samples) if completed is None else completed
    download = _p90([end-start for start, end, _ in samples])
    lookup = _p90(searches)
    cycle = lookup + interval + .5  # one feed tick after the provider opens
    low = min(maximum, max(minimum, ceil(rate * (cycle + download))))
    high = min(maximum, max(low + 1, ceil(rate * (2*cycle + download))))
    return dict(low=low, target=high, limit=maximum, samples=len(samples), indexes=len(searches),
                consumption_s=round(rate, 5), completions_s=round(successful/span, 5), interval_s=interval,
                index_p90_s=round(lookup, 3), network_p90_s=round(download, 3))


def runway(reading, width, peak, automatic):
    """Allow a measured download wave to finish while two indexes arrive.

    A fixed sample of completions undercounts a wave wider than that sample.
    Use only demonstrated parallelism, clipped to today's congestion window.
    This affects queued descriptions, never HTTP reservations or disk room.
    """
    wave = min(width, peak)
    network = reading["network_p90_s"]
    lookup = reading["index_p90_s"]
    if wave < 2 or not network or not lookup or reading["interval_s"]:
        return reading
    # One wave may leave the queue immediately. Use the observed p90 for
    # subsequent waves and the same half-second tick as target().
    capacity = wave / max(.5, network)
    arrivals = ceil(capacity * (lookup + .5))
    low = wave + arrivals
    high = low + arrivals
    ceiling = reading["limit"]
    if automatic:
        ceiling = max(ceiling, wave + high)
    return dict(reading, wave=wave, limit=ceiling,
                low=min(ceiling, max(low, reading["low"])),
                target=min(ceiling, max(high, reading["target"])))


def measure(db, now, provider, horizon, minimum, maximum, *, search_horizon=None, automatic=False):
    # Bound work even after years of ledger accumulation. Joining before
    # LIMIT would scan the entire attempts table for a new or idle origin.
    # Terminal refusals also consume a queue entry. Retries reuse their entry.
    rows = db.execute("""SELECT a.issued,coalesce(n.at,a.reported),a.reported,a.outcome
        FROM (SELECT rowid AS seq,attempt_id,task_id,issued,reported,late,outcome,requests,unknown
              FROM attempts ORDER BY rowid DESC LIMIT 512) a
        JOIN tasks t ON a.task_id=t.task_id LEFT JOIN network_finished n ON n.attempt_id=a.attempt_id
        WHERE t.provider=? AND a.outcome IN ('complete','blocked') AND a.late=0 AND a.requests>0
        AND NOT coalesce(a.unknown,0) AND a.issued>=? AND a.reported<=?
        AND coalesce(n.at,a.reported) BETWEEN a.issued AND a.reported
        ORDER BY a.seq DESC LIMIT 16""",
        (provider, now-horizon, now)).fetchall()
    searches = [r[0] for r in db.execute("""SELECT reported-issued FROM discovery_attempts
        WHERE provider=? AND lane='pages' AND reason='directory_index_received'
        AND issued>=? AND reported BETWEEN issued AND ? AND reported<expires
        ORDER BY issued DESC LIMIT 16""", (provider, now-(search_horizon or horizon), now))]
    # In adaptive mode the configured floor can be zero even on an origin
    # whose robots or response headers mandate a long wait after each GET.
    interval, width, peak = db.execute("""SELECT max(p.interval,coalesce(f.header_rate,0),coalesce(f.robots,0)),
        coalesce(w.width,1),coalesce(w.peak,0) FROM providers p LEFT JOIN provider_feedback f USING(provider)
        LEFT JOIN origin_windows w USING(provider) WHERE p.provider=?""", (provider,)).fetchone()
    reading = target(now, [row[:3] for row in rows], searches, interval, minimum, maximum,
                     completed=sum(row[3] == "complete" for row in rows))
    return runway(reading, width, peak, automatic)


def obligations(db, provider, limit):
    # Preserve the existing cap on unfinished tasks plus outstanding segments.
    return db.execute("""SELECT count(*) FROM (
        SELECT task_id FROM tasks WHERE provider=? AND state IN ('READY','LEASED','DEFERRED')
        UNION ALL
        SELECT b.task_id FROM batches b JOIN tasks t USING(task_id)
        WHERE t.provider=? AND b.state='PENDING' AND b.lost IS NULL
        LIMIT ?)""", (provider, provider, limit)).fetchone()[0]


def remaining(frontier, db, now, provider):
    """Residual quota including active reservations, independent of readiness."""
    policy = frontier.providers[provider]
    record = db.execute("SELECT window,requests,bytes FROM providers WHERE provider=?", (provider,)).fetchone()
    window = int(now // policy["window_seconds"])
    if window < record[0]:
        return 0, 0
    return tuple(pacing.ceiling(policy, key) - (record[i] if record[0] == window else 0)
                 for i, key in enumerate(("requests", "bytes"), 1))


def effective_remaining(hub, db, now, name):
    local, size = remaining(hub, db, now, name)
    hint = db.execute("""SELECT remaining FROM provider_allowance WHERE provider=?
        AND (reset_at>? OR (reset_at IS NULL AND updated>=?))""",
        (name, now, now-hub.discovery["online_s"])).fetchone()
    return (min(local, hint[0]) if hint else local), size


def protects_download(frontier, db, now, provider, requests, size):
    """Avoid consuming the last viable original's quota on a new catalog lookup."""
    count, volume = effective_remaining(frontier, db, now, provider)
    return bool(db.execute("""SELECT 1 FROM tasks WHERE provider=? AND state='READY' AND not_before<=?
        AND requests_max>0 AND requests_max<=? AND bytes_max<=?
        AND (requests_max>? OR bytes_max>?) LIMIT 1""",
        (provider, now, count, volume, count-requests, volume-size)).fetchone())


def serial_reserve(reading, seconds, quota, per_item):
    """Cover one observed feed pass plus a safety margin on a serial service.

    Use actual completions, not failures or idle polls, and only grow the
    existing buffer by what could be reserved in this window. A service with
    no quota keeps its normal next-window floor. This never grants a request.
    """
    interval = reading["interval_s"]
    if seconds <= .5 or not interval or reading["samples"] < 2 or not reading["completions_s"]:
        return reading
    rate = min(reading["completions_s"], 1 / interval)
    available = min(reading["limit"], quota[0] // per_item, quota[1] // (4*MIB))
    wave = ceil(rate * seconds)
    return dict(reading, refill_s=round(seconds, 3),
                low=max(reading["low"], min(available, wave + 1)),
                target=max(reading["target"], min(available, wave + 1 + ceil(wave / 2))))


def _verification(frontier, db, provider, index):
    """A local re-read for a processed original produces no additional task.

    The binding is local, never part of an incoming RPC. The normal grant
    checks, origin limits, robots, and reserved worker downloads still apply.
    """
    binding = getattr(frontier, "_review_batch", None)
    if not binding or binding[0] != index:
        return False
    from . import historical_review
    from .common import decode, fingerprint
    key, batch, expected = binding
    row = db.execute("""SELECT t.description,b.manifest
                      FROM batches b JOIN tasks t USING(task_id)
                      WHERE b.batch_id=? AND b.state='CLEANED' AND b.receipt IS NOT NULL
                      AND b.lost IS NULL AND t.state='PRODUCED' AND t.provider=?""",
                     (batch, provider)).fetchone()
    if not row:
        return False
    task, manifest = map(decode, row)
    url = task["source_url"]
    family = task["origin_family"]
    return (task["data_kind"] == "recorded" and task["contract"] == f"directory-{family}-v1"
            and family in historical_review.PARSERS
            and historical_review.identify(url) == ("review_required", (historical_review.PARSERS[family].RECIPE,))
            and manifest["binding"]["input"] == expected and key == "learned-"+fingerprint(url)
            and frontier._learned_indexes.get(index) == url)


def demand(frontier, db, now, caps, nodes, rooms, provider, limit, metrics, *, refill_s=0, index=None):
    """One shared target across all compatible claimants and same-site calendars."""
    cfg = frontier.discovery
    automatic = limit is None and cfg["auto_pending"]
    limit = integer(limit if limit is not None else cfg["max_pending"], 1, cfg["max_pending"])
    # A catalog can supply many hours of issues. Do not discard its timing
    # merely because a worker advertisement would have expired.
    period = frontier.providers[provider]["window_seconds"]
    reading = measure(db, now, provider, cfg["online_s"], cfg["low"], limit,
                      search_horizon=max(cfg["online_s"], period), automatic=automatic)
    if automatic and refill_s > .5 and reading["interval_s"] and reading["samples"] >= 2:
        from .directory_feed import _family, original_requests, request_reservation
        cost = request_reservation(frontier, provider, original_requests(_family(index)))
        reading = serial_reserve(reading, min(refill_s, cfg["online_s"]),
                                 effective_remaining(frontier, db, now, provider), cost)
    limit = reading["limit"]
    slots, shared, _ = dispatch.depth(db, now, list(nodes), reading["target"], nodes, rooms=rooms,
                                      published=(sorted(caps), provider))
    ready = sum(slots.values()) + shared
    used = obligations(db, provider, limit)
    if metrics is not None:
        # A physical provider gate is necessary but not sufficient for a claim.
        # Keep this diagnostic distinct from READY and compatible stock.
        open_now = db.execute(f"""SELECT count(*) FROM (SELECT 1 FROM tasks t
            WHERE t.provider=:provider AND t.state='READY' AND t.not_before<=:now
            AND t.requests_max>0 AND {dispatch._PROVIDER} LIMIT :maximum)""",
            dict(provider=provider, now=now, maximum=limit)).fetchone()[0]
        metrics[provider] = dict(reading, ready=ready, occupied=used, provider_open=open_now)
    if ready >= reading["low"] or used >= limit:
        if _verification(frontier, db, provider, index) and publication.room(frontier):
            return 1, "verify_existing"
        return 0, "buffered"
    free = publication.room(frontier)
    if not free:
        return 0, "disk_pressure"
    return min(reading["target"]-ready, limit-used, free), "needed"
