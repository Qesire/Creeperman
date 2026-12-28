"""Activate independent directory providers before the existing supply runs out.

A forecast is advisory. All searches still require the ordinary discovery grant.
Unregistered links and lists on the same host do not count as extra capacity.
"""
from __future__ import annotations

from math import ceil, fsum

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
        WHERE a.reported BETWEEN ? AND ? AND a.outcome IN ('complete','blocked') AND a.late=0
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
    # Keep a slow download that just reported across the window boundary.
    # Include its whole duration in the denominator.
    span = max(1., now-min(r[1] for r in rows)) if rows else 1.
    rate = len(rows)/span
    success = sum(r[3] == "complete" for r in rows)/span
    download = stock._p90([r[2]-r[1] for r in rows]) or initial
    index = stock._p90([r[1] for r in recent]) or initial
    return rate, success, index, download


def _first_wave(db, now, providers, download):
    """Estimate queue drain while the first network wave still has no receipts."""
    rows = db.execute("""
        SELECT t.provider,a.issued FROM tasks t JOIN attempts a USING(attempt_id)
        LEFT JOIN network_finished n USING(attempt_id)
        WHERE t.state='LEASED' AND t.lease_until>? AND a.issued<=?
          AND a.reported IS NULL AND a.requests_max>0 AND n.attempt_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM attempts prior WHERE prior.task_id=a.task_id
                          AND prior.issued<a.issued)""",
        (now, now))
    # A batch can leave the queue in one transaction. Price it over at
    # least one network cycle. A stalled grant only slows its own slot.
    return fsum(1 / max(.5, download, now-issued) for name, issued in rows if name in providers)


def _waiting(hub, db, now, eligible):
    """Estimate one serial lane per compatible worker whose last claim came up empty.

    Throughput measured across a supply outage trends to zero. Use a successful
    claim-to-report cycle for this node instead, including parsing and the RPC.
    A poll is evidence of demand, never itself a unit of consumption.
    """
    since = now - hub.discovery["online_s"]
    offers = {node: room["seen"] for _, rooms in eligible.values() for node, room in rooms.items()}
    empty = {node: seen for node, seen in db.execute(
        "SELECT node,seen FROM worker_status WHERE phase='idle' AND seen BETWEEN ? AND ?", (since, now))
        if offers.get(node) == seen}
    if not empty:
        return 0, {}
    # A legacy client can announce idle with a second lease still outstanding.
    for node, in db.execute("""SELECT a.node_id FROM tasks t CROSS JOIN attempts a USING(attempt_id)
            WHERE t.state='LEASED' AND t.lease_until>?""", (now,)):
        empty.pop(node, None)
    if not empty:
        return 0, {}
    # Retain a bounded sample for one provider window, even if a dry spell
    # outlasts the heartbeat TTL. Do not use a former adapter's timing.
    cycles = {}
    for node, name, version, issued, reported in db.execute("""
            SELECT a.node_id,t.provider,t.parser_version,a.issued,a.reported
            FROM (SELECT task_id,node_id,issued,reported,requests,outcome,late,unknown
                  FROM attempts ORDER BY rowid DESC LIMIT 512) a
            CROSS JOIN tasks t USING(task_id)
            WHERE a.outcome='complete' AND a.late=0 AND a.requests>0 AND NOT coalesce(a.unknown,0)
              AND a.reported>a.issued AND a.reported<=?""", (now,)):
        if node not in empty or reported > empty[node] or name not in eligible:
            continue
        room = eligible[name][1].get(node)
        if (room and version in room["versions"]
                and reported >= now - hub.providers[name]["window_seconds"]):
            cycles.setdefault(node, []).append(reported-issued)
    return len(empty), {node: stock._p90(values) for node, values in cycles.items()}


def _eligible(hub, db, now, groups):
    """Share the worker snapshot only within this read transaction and resource shape."""
    cache, eligible = {}, {}
    for provider, indexes in groups.items():
        request = indexes[0]._request()["discovery"]
        shape = frozenset(request["formats"]), request["output"], request["scratch"]
        if shape not in cache:
            cache[shape] = gate.online(hub, db, now, caps=shape[0], output=shape[1], scratch=shape[2])
        nodes, rooms = cache[shape]
        # As in gate._demand, reapply each worker's regional exclusions.
        allowed = {k: caps for k, caps in nodes.items() if provider not in rooms[k]["denied"]}
        eligible[provider] = allowed, {k: rooms[k] for k in allowed}
    return eligible


def room(hub, db, now, name):
    return stock.effective_remaining(hub, db, now, name)


def _network(db, now):
    # Only a download occupies a network slot. A lease can also be parsing
    # a reused input or a response whose network slot was already released.
    return dict(db.execute("""SELECT t.provider,count(*) FROM tasks t LEFT JOIN attempts a USING(attempt_id)
        LEFT JOIN network_finished n USING(attempt_id)
        WHERE t.state='LEASED' AND t.lease_until>?
          AND coalesce(a.requests_max,t.requests_max)>0 AND n.attempt_id IS NULL
        GROUP BY t.provider""", (now,)))


def _supply(hub, db, now, index, limit, nodes, rooms, lead, download, last_wave, live):
    name = index.provider
    slots, shared, _ = dispatch.depth(db, now, list(nodes), limit, nodes, rooms=rooms,
                                      published=(index.formats, name))
    ready = shared + sum(slots.values())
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
    due, busy, floor, width, peak = db.execute("""SELECT p.next_epoch,p.busy_until,
        max(p.interval,coalesce(f.header_rate,0),coalesce(f.robots,0)),coalesce(w.width,1),coalesce(w.peak,0)
        FROM providers p LEFT JOIN provider_feedback f USING(provider)
        LEFT JOIN origin_windows w USING(provider) WHERE provider=?""", (name,)).fetchone()
    # Compare the funded inventory before clipping it to this forecast
    # horizon. One slow start per horizon can still have a deep backlog.
    if ready <= (1 if floor else max(1, min(width, peak))):
        last_wave.add(name)
    # A live grant's expiry is not the predicted completion time.
    hold = max(0., due-now, 0. if live else busy-now)
    return live, arrivals(ready, mean[2] or download, floor, width, live, hold, lead)


def _fundable(hub, db, now, name, indexes, *, reading=False):
    """Original reservations left after the cheapest witnessed chain on this host."""
    from .directory_feed import index_requests, original_requests, _family, remaining_hops, request_reservation

    due, busy = db.execute("SELECT next_epoch,busy_until FROM providers WHERE provider=?",
                           (name,)).fetchone()
    if due > now or (not reading and busy > now):
        return 0
    count, size = room(hub, db, now, name)
    lookup_size = hub.discovery["providers"][name]["bytes_max"]
    best = 0
    for index in indexes:
        hops = remaining_hops(index)
        later = max(0, hops - 1)
        requests = request_reservation(hub, name, 2) * later
        volume = lookup_size * later
        if hops and not reading:
            requests += request_reservation(hub, name, index_requests(index.key))
            volume += lookup_size
        per_original = request_reservation(hub, name, original_requests(_family(index.key)))
        best = max(best, min((count - requests) // per_original,
                             (size - volume) // (4*MIB)))
    # A direct link cannot generate multiple originals, even on a service
    # with no explicit spending ceiling.
    if all(i.key.startswith("document-") for i in indexes):
        return min(len(indexes), best)
    return best


def _search_target(owner, groups, active, published, need):
    """Estimate attempts per usable service. Count resolved publishers once per feed.

    An untried pool starts at one search per missing supplier. Retain one
    optimistic success so a run of misses never divides by zero. A service
    with unfinished pages or a sleeping retry has no negative vote yet.
    """
    owner.productive.update(active.intersection(published))
    good = len(active.intersection(owner.productive))
    dry = sum(all(i.key in owner.problems or (i.key in owner.pending and not owner.pending[i.key])
                  for i in groups[name]) for name in active - owner.productive)
    return ceil(max(0, need) * (good + dry + 1) / (good + 1)), good, dry


def select(owner):
    """Activate whole provider groups, never a second budget for the same host."""
    from .directory_feed import remaining_hops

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
        cold = {name: min(remaining_hops(i, forecast=True) for i in indexes)
                for name, indexes in groups.items()}
        hops = max((cold[name] for name in owner.standby), default=1)
        lead = hops * (lookup + .5) + download
        eligible = _eligible(hub, db, now, groups)
        # Directory feeds require a publisher. Its READY projection is
        # maintained transactionally even when another feed registers work.
        # Presence only warrants a full compatibility check, never a grant.
        published = {k for k, in db.execute("SELECT DISTINCT provider FROM published_counts")}
        network = _network(db, now)
        capacity, inflight, warming = {}, {}, {}
        previous = getattr(owner, "_warm_until", {})
        deadlines, last_wave = {}, set()
        for name in sorted(active):
            nodes, rooms = eligible[name]
            if not nodes:
                if name in previous:
                    deadlines[name] = previous[name]
                continue
            live, starts = network.get(name, 0), 0
            if name in published:
                live, starts = _supply(hub, db, now, groups[name][0], owner.limit, nodes, rooms,
                                       lead, download, last_wave, live)
            # Demand is for new starts. A provider's last wave already left
            # the queue and cannot cover a second worker or a lost peer.
            capacity[name] = starts
            inflight[name] = live
            if starts:
                continue
            # One measured cold path per empty spell. Pagination, retries
            # and switching calendars on the same host cannot renew it.
            deadlines[name] = previous.get(name, now + cold[name] * (lookup + .5))
            reading = [i for i in groups[name] if i.key in owner.futures and owner.futures[i.key].running()
                       and i.key not in owner.problems and not i.withdrawn and not i.last_failure]
            if reading and now < deadlines[name]:
                credit = _fundable(hub, db, now, name, reading, reading=True)
                if credit:
                    warming[name] = credit
        # Maintain at least one independent alternative to a stalled provider.
        # Estimate the number of replacements from observed work per service.
        viable = sum(n > 0 for n in capacity.values())
        units = sum(capacity.values())
        wave = _first_wave(db, now, active, download) if any(inflight.values()) else 0.
        waiting, cycles = _waiting(hub, db, now, eligible)
        idle = fsum(1 / max(.5, cycle) for cycle in cycles.values())
        # Idle workers and the first wave are disjoint. Recent consumption
        # can include both, so never add those completions a second time.
        speed = max(rate, wave + idle)
        target = ceil(speed * lead)
        runway = units / speed if speed else None
        missing = max(0, target - units)
        # One service can vanish at any time. Start the next eligible search
        # while the busiest origin still has credit to deliver its last wave.
        # Estimate a replacement from the *other* sources. Including the
        # dominant catalog in this average predicts another giant catalog
        # just when the only one we have becomes unavailable.
        fallback = units - max(capacity.values(), default=0)
        loss = max(0, target - fallback)
        typical = ceil(fallback / (viable - 1)) if viable > 1 else max(1, hub.discovery["low"])
        # A search can still succeed after current stock runs out. Leave it
        # running, but do not let it suppress a parallel independent search.
        late = [name for name in warming if runway is not None and deadlines[name] - now > runway]
        for name in late:
            del warming[name]
        warming = {name: min(count, typical) for name, count in warming.items()}
        # A completed catalog with one wave left can disappear between two
        # polls, even before that wave yields the first consumption receipt.
        draining = [name for name, count in capacity.items() if count and name in last_wave and all(
            i.key in owner.problems or (i.key in owner.pending and not owner.pending[i.key])
            for i in groups[name])]
        # An in-progress search has a probability of supplying a replacement.
        # Keep the forecast in independent-service units, and convert only the
        # search work to attempts. Budget, worker and connection gates still apply.
        required = max(0, 2 - (viable - len(draining)))
        searches, good, dry = _search_target(owner, groups, active, published, required)
        units_to_search = ceil(loss * (good + dry + 1) / (good + 1))
        independent = searches - len(warming)
        shortage = units_to_search - sum(warming.values())
        activate = []
        for name in owner.standby:
            if independent <= 0 and shortage <= 0:
                break
            if not eligible[name][0]:
                continue
            credit = _fundable(hub, db, now, name, groups[name])
            if not credit:
                continue
            activate.append(name)
            independent -= 1
            shortage -= min(credit, typical)
            deadlines[name] = now + cold[name] * (lookup + .5)
    owner._warm_until = deadlines
    for name in activate:
        owner.standby.remove(name)
    return dict(activated=activate, standby=list(owner.standby), completions_s=round(success, 5),
                registered_services=len(hub.discovery["providers"]), routed_services=len(groups),
                stocked_services=sum(name in published for name in groups),
                funded_services=sorted(name for name, count in capacity.items() if count),
                consumption_s=round(rate, 5), index_hops=hops, shortfall=missing,
                after_largest_outage=loss, viable=viable,
                fallback_capacity=fallback, expected_per_replacement=typical,
                waiting_workers=waiting, measured_waiting_workers=len(cycles),
                waiting_rate_s=round(idle, 5),
                forecast_rate_s=round(speed, 5), runway_s=round(runway, 3) if speed else None,
                draining=draining, warming_capacity=warming, late_warming=sorted(late),
                productive_services=good, depleted_without_supply=dry,
                expected_searches_per_supplier=round((good + dry + 1) / (good + 1), 4),
                searches_missing=max(0, independent, ceil(shortage / typical)),
                independent_needed=max(0, required - len(warming) - len(activate),
                                       ceil((loss - units_to_search + shortage) / typical)),
                index_p90_s=round(lookup, 3), download_p90_s=round(download, 3),
                lead_s=round(lead, 3), demand=target, covered=units, cover_by_provider=capacity,
                inflight=sum(inflight.values()), inflight_by_provider=inflight, warming=sorted(warming))
