"""Activate independent directory providers before the existing supply runs out.

A forecast is advisory. All searches still require the ordinary discovery grant.
Unregistered links and lists on the same host do not count as extra capacity.
"""
from __future__ import annotations

from math import ceil

from . import directory_stock as stock, dispatch, gate
from .common import MIB, database


def fund(remaining, ready, reservation, mean):
    """Count starts: each needs a full reservation, completed work costs its actual mean."""
    if remaining < reservation:
        return 0
    return min(ready, 1 + int((remaining - reservation) // max(1, mean or reservation)))


def arrivals(ready, duration, interval, width, live, hold, lead):
    """Starts possible during the replenishment horizon, excluding active downloads."""
    if ready <= 0 or hold >= lead:
        return 0
    duration = max(.001, duration)
    width = 1 if interval else max(1, width)
    turns = ceil((lead - hold) / (duration + interval))
    return min(ready, max(0, width * turns - live))


def _timings(db, now, horizon, providers, initial):
    # Use one common observation clock. Do not add cold per-site rate spikes.
    rows = [r for r in db.execute("""
        SELECT t.provider,a.issued,coalesce(n.at,a.reported),a.outcome
        FROM (SELECT attempt_id,task_id,issued,reported,requests,bytes,outcome,late,unknown
              FROM attempts ORDER BY rowid DESC LIMIT 512) a
        JOIN tasks t USING(task_id) LEFT JOIN network_finished n USING(attempt_id)
        WHERE a.issued>=? AND a.reported<=? AND a.outcome IN ('complete','blocked') AND a.late=0
          AND a.requests>0 AND NOT coalesce(a.unknown,0)
          AND coalesce(n.at,a.reported) BETWEEN a.issued AND a.reported""",
        (now-horizon, now)) if r[0] in providers]
    recent = [r for r in db.execute("""
        SELECT provider,reported-issued FROM discovery_attempts WHERE lane='pages'
        AND issued>=? AND reported BETWEEN issued AND ? AND reported<expires
        AND reason='directory_index_received' ORDER BY issued DESC LIMIT 512""",
        (now-horizon, now)) if r[0] in providers]
    # A terminal 404 consumes one queued original too. Retried grants return
    # to the same queue and must not inflate new demand during throttling.
    span = max(1., now-min(r[1] for r in rows)) if rows else 1.
    rate = len(rows)/span
    success = sum(r[3] == "complete" for r in rows)/span
    download = stock._p90([r[2]-r[1] for r in rows]) or initial
    index = stock._p90([r[1] for r in recent]) or initial
    return rate, success, index, download


def _eligible(hub, db, now, index):
    request = index._request()["discovery"]
    return gate.online(hub, db, now, caps=set(request["formats"]), output=request["output"],
                       scratch=request["scratch"], provider=index.provider)


def room(hub, db, now, name):
    return stock.effective_remaining(hub, db, now, name)


def _supply(hub, db, now, index, limit, nodes, rooms, lead, download):
    name = index.provider
    slots, shared, _ = dispatch.depth(db, now, list(nodes), limit, nodes, rooms=rooms,
                                      published=(index.formats, name))
    ready = shared + sum(slots.values())
    # Only a download occupies a network slot. A lease can also be parsing
    # a reused input or a response whose network slot was already released.
    live = db.execute("""SELECT count(*) FROM tasks t LEFT JOIN attempts a USING(attempt_id)
        LEFT JOIN network_finished n USING(attempt_id)
        WHERE t.provider=? AND t.state='LEASED' AND t.lease_until>?
          AND coalesce(a.requests_max,t.requests_max)>0 AND n.attempt_id IS NULL""",
        (name, now)).fetchone()[0]
    if not ready:
        return live, 0
    reserve = db.execute("""SELECT max(requests_max),max(bytes_max) FROM tasks
                            WHERE provider=? AND state='READY' AND not_before<=?""", (name, now)).fetchone()
    left = room(hub, db, now, name)
    mean = db.execute("""SELECT avg(requests),avg(bytes),avg(dt) FROM (
        SELECT a.requests,a.bytes,coalesce(n.at,a.reported)-a.issued AS dt
        FROM (SELECT rowid AS seq,attempt_id,task_id,issued,reported,requests,bytes,outcome,late,unknown
              FROM attempts ORDER BY rowid DESC LIMIT 512) a
        JOIN tasks t USING(task_id) LEFT JOIN network_finished n USING(attempt_id)
        WHERE t.provider=? AND a.issued>=? AND a.outcome IN ('complete','blocked') AND a.requests>0
          AND a.late=0 AND NOT coalesce(a.unknown,0) ORDER BY a.seq DESC LIMIT 16)""",
        (name, now-hub.discovery["online_s"])).fetchone()
    for k in (0, 1):
        ready = fund(left[k], ready, reserve[k], mean[k])
    due, busy, floor, width = db.execute("""SELECT p.next_epoch,p.busy_until,
        max(p.interval,coalesce(f.header_rate,0),coalesce(f.robots,0)),coalesce(w.width,1)
        FROM providers p LEFT JOIN provider_feedback f USING(provider)
        LEFT JOIN origin_windows w USING(provider) WHERE provider=?""", (name,)).fetchone()
    # A live grant's expiry is not the predicted completion time.
    hold = max(0., due-now, 0. if live else busy-now)
    return live, arrivals(ready, mean[2] or download, floor, width, live, hold, lead)


def _funded(hub, db, now, name, indexes, *, reading=False):
    """Allow for the current lookup's reservation, but still fund its descendants."""
    from .directory_feed import index_requests, original_requests, _family, index_hops

    due, busy = db.execute("SELECT next_epoch,busy_until FROM providers WHERE provider=?",
                           (name,)).fetchone()
    if due > now or (not reading and busy > now):
        return False
    count, size = room(hub, db, now, name)
    lookup_size = hub.discovery["providers"][name]["bytes_max"]
    for index in indexes:
        later = index_hops(index.key) - 1
        requests = 2 * later + original_requests(_family(index.key))
        volume = lookup_size * later + 4*MIB
        if not reading:
            requests += index_requests(index.key)
            volume += lookup_size
        if count >= requests and size >= volume:
            return True
    return False


def select(owner):
    """Activate whole provider groups, never a second budget for the same host."""
    from .directory_feed import index_hops

    hub = next(iter(owner.indexes.values())).control
    groups = {}
    for idx in owner.indexes.values():
        groups.setdefault(idx.provider, []).append(idx)
    for name in list(owner.standby):
        if any(any(p.exists() for p in (i.journal, i.snapshot, i.review)) for i in groups[name]):
            owner.standby.remove(name)  # recovery and paid work never wait behind the forecast
    with database(hub.path) as db:
        db.execute("BEGIN")
        now = hub.clock()
        active = set(groups).difference(owner.standby)
        initial = max((2*hub.providers[k].get("adaptive", {}).get("initial_s", 0)
                       for k in groups), default=0) or .5
        rate, success, lookup, download = _timings(db, now, hub.discovery["online_s"], active, initial)
        # A cold annual catalog requires a second observed index before a
        # single document can be issued. Independent suppliers can warm in parallel.
        cold = {name: min(index_hops(i.key, forecast=True) for i in indexes)
                for name, indexes in groups.items()}
        hops = max((cold[name] for name in owner.standby), default=1)
        lead = hops * (lookup + .5) + download
        target = ceil(rate * lead)
        eligible = {k: _eligible(hub, db, now, v[0]) for k, v in groups.items()}
        capacity, inflight, warming = {}, {}, set()
        previous = getattr(owner, "_warm_until", {})
        deadlines = {}
        for name in sorted(active):
            nodes, rooms = eligible[name]
            if not nodes:
                if name in previous:
                    deadlines[name] = previous[name]
                continue
            live, starts = _supply(hub, db, now, groups[name][0], owner.limit, nodes, rooms, lead, download)
            # Demand is for new starts. A provider's last wave already left
            # the queue and cannot cover a second worker or a lost peer.
            capacity[name] = starts
            inflight[name] = live
            if starts:
                continue
            # One measured cold path per empty spell. Pagination, retries
            # and switching calendars on the same host cannot renew it.
            deadlines[name] = previous.get(name, now + cold[name] * (lookup + .5))
            reading = [i for i in groups[name] if i.key in owner.futures and owner.futures[i.key].running()]
            if (reading and now < deadlines[name]
                    and _funded(hub, db, now, name, reading, reading=True)):
                warming.add(name)
        # Maintain at least one independent alternative to a stalled provider.
        # Estimate the number of replacements from observed work per service.
        viable = sum(n > 0 for n in capacity.values())
        units = sum(capacity.values())
        missing = max(0, target - units)
        # One service can vanish at any time. Start the next eligible search
        # while the busiest origin still has credit to deliver its last wave.
        # Estimate a replacement from the *other* sources. Including the
        # dominant catalog in this average predicts another giant catalog
        # just when the only one we have becomes unavailable.
        fallback = units - max(capacity.values(), default=0)
        loss = max(0, target - fallback)
        typical = ceil(fallback / (viable - 1)) if viable > 1 else max(1, hub.discovery["low"])
        need = max(0, max(2 - viable, ceil(loss / typical)) - len(warming))
        activate = []
        for name in owner.standby:
            if len(activate) >= need:
                break
            if not eligible[name][0]:
                continue
            if not _funded(hub, db, now, name, groups[name]):
                continue
            activate.append(name)
            deadlines[name] = now + cold[name] * (lookup + .5)
    owner._warm_until = deadlines
    for name in activate:
        owner.standby.remove(name)
    return dict(activated=activate, standby=list(owner.standby), completions_s=round(success, 5),
                consumption_s=round(rate, 5), index_hops=hops, shortfall=missing,
                after_largest_outage=loss, viable=viable,
                fallback_capacity=fallback, expected_per_replacement=typical,
                independent_needed=max(0, need - len(activate)),
                index_p90_s=round(lookup, 3), download_p90_s=round(download, 3),
                lead_s=round(lead, 3), demand=target, covered=units, cover_by_provider=capacity,
                inflight=sum(inflight.values()), inflight_by_provider=inflight, warming=sorted(warming))
