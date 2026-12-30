"""Shared Frontier budgets and bounded demand for the one discovery owner."""
from __future__ import annotations

import re
from urllib.parse import urlsplit

from ..source_candidates import common_source_url
from ..source_network import public_url
from . import dispatch, native, pacing, registry, resources
from .common import (
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    require,
    seconds,
    uid,
    wire,
)

DDL = """
CREATE TABLE IF NOT EXISTS directory_turns(
 provider TEXT PRIMARY KEY, until_time REAL NOT NULL);
CREATE TABLE IF NOT EXISTS worker_room(
 node TEXT PRIMARY KEY,seen REAL,caps BLOB,capacity INTEGER,scratch INTEGER,volume INTEGER);
CREATE TABLE IF NOT EXISTS discovery_attempts(
 attempt_id TEXT PRIMARY KEY,grant_id TEXT UNIQUE,node_id TEXT,lane TEXT,provider TEXT,url_sha256 TEXT,
 window INTEGER,issued REAL,expires REAL,requests_max INTEGER,bytes_max INTEGER,reported REAL,reason TEXT,
 cost BLOB,report_hash TEXT,receipt BLOB);
CREATE INDEX IF NOT EXISTS discovery_history ON discovery_attempts(lane,issued);
CREATE INDEX IF NOT EXISTS directory_response_history ON discovery_attempts(provider,issued)
 WHERE lane='pages' AND reason='directory_index_received';
CREATE INDEX IF NOT EXISTS active_searches ON discovery_attempts(provider,lane,expires)
 WHERE reported IS NULL;
CREATE TABLE IF NOT EXISTS discovery_responses(
 attempt_id TEXT PRIMARY KEY REFERENCES discovery_attempts,sha256 TEXT,bytes INTEGER);
"""
LANES = ("periodical", "catalog", "pages")


def configure(frontier, config):
    owners = [n for n, caps in frontier.workers.items() if "discovery" in caps]
    if config is None:
        require(not owners, "discovery requires an explicit budget")
        return None
    require(owners == [config["node"]] and frontier.workers[owners[0]] == {"discovery"},
            "register exactly one separate discovery identity")
    low = integer(config["low"], 1)
    high = integer(config["high"], low)
    if "edition_buffer" in config:
        buf = config["edition_buffer"]
        require(frontier.publisher and isinstance(buf, dict) and set(buf) == {"low", "high"},
                "edition buffer requires a publisher and both watermarks")
        integer(buf["high"], integer(buf["low"], 1))
    workers = len(frontier.workers) - 1
    require((workers or frontier.elastic.get("releases")) and config["providers"],
            "no collection workers or discovery providers")
    base = max(workers, 1)
    bound = integer(config.get("max_pending", 8 * high * base), high * base)
    for name, grant in config["providers"].items():
        service = frontier.providers[name]
        integer(grant["requests_max"], 1, pacing.ceiling(service, "requests"))
        integer(grant["bytes_max"], 1, pacing.ceiling(service, "bytes"))
    return {**config, "online_s": integer(config.get("online_s", 600), 1), "max_pending": bound,
            "auto_pending": "max_pending" not in config}


def watching(frontier):
    return bool(frontier.discovery or frontier.elastic.get("profiles") or frontier.elastic.get("releases"))


def pending_limit(frontier, active):
    cfg = frontier.discovery
    if not cfg:
        return None
    if not cfg["auto_pending"]:
        return cfg["max_pending"]
    return max(cfg["max_pending"], 8 * cfg["high"] * active)


def observe(db, node, now, active=(), *, versions=(), capacity=0, scratch=0, volume=0, memory=0,
            slot=None, ttl=600, balance=None):
    """Slots may run different adapters, but share the node's RAM and volume.

    Store compact groups of identical offers in the existing advertisement.
    A single-channel client, pause, drain or incompatible release replaces
    the entire advertisement, including old slots, even on rollback.
    """
    offer = dict(caps=sorted(active), versions=sorted(versions), memory=memory)
    if slot is not None and offer["caps"] and offer["versions"]:
        token = str(integer(slot))
        groups = []
        prior = db.execute("SELECT caps FROM worker_room WHERE node=? AND seen>=?", (node, now-ttl)).fetchone()
        for group in decode(prior[0]).get("slots", ()) if prior else ():
            group["seen"] = {k: t for k, t in group["seen"].items() if k != token and t >= now-ttl}
            if group["seen"]:
                groups.append(group)
        for group in groups:
            if group["caps"] == offer["caps"] and group["versions"] == offer["versions"]:
                group["seen"][token] = now
                break
        else:
            groups.append(dict(caps=offer["caps"], versions=offer["versions"], seen={token: now}))
        offer["slots"] = groups
        if balance is not None:
            offer["balance"] = balance
    db.execute("INSERT OR REPLACE INTO worker_room VALUES(?,?,?,?,?,?)",
               (node, now, wire(offer), capacity, scratch, volume))


def _advertised(raw, since):
    offer = decode(raw)
    if "slots" in offer:
        groups = [g for g in offer["slots"] if any(t >= since for t in g["seen"].values())]
        for key in ("caps", "versions"):
            offer[key] = sorted({value for group in groups for value in group[key]})
    return offer


def online(frontier, db, now, *, caps=None, output=1, scratch=0, provider=None, contract=None):
    """Use the same actual adapter versions and space observations on both sides of Supply."""
    nodes, rooms = {}, {}
    if watching(frontier):
        ttl = (frontier.discovery or {}).get("online_s", 600)
        roster = registry.roster(frontier, db, now)
        for row in db.execute("""SELECT * FROM worker_room WHERE seen>=? AND capacity>=?
                AND scratch>=? AND volume>=?""", (now-ttl, output, scratch, scratch+output)):
            node = row["node"]
            if frontier.publisher and (node in frontier.publisher["dedicated"] or
                    frontier.publisher["claimants"] is not None and node not in frontier.publisher["claimants"]):
                continue
            advertised = _advertised(row["caps"], now-ttl)
            active = set(advertised["caps"]) & roster.get(node, set())
            if active and (caps is None or active & caps) and advertised.get("versions"):
                profile, _ = registry.lookup(frontier, db, node, now)
                denied = resources.denied(frontier, profile)
                memory = advertised.get("memory", 0)
                if provider in denied or (profile and not memory):
                    continue
                fallback = frontier.limits.uncompressed if profile else 0
                if caps:
                    active = {f for f in active & caps if native.version(f) in advertised["versions"]
                              and (resources.demand(frontier.elastic, {"format": f, "contract": contract})
                                   or fallback) <= memory}
                    if not active:
                        continue
                nodes[node] = active
                rooms[node] = {**dict(row), "versions": advertised["versions"], "memory": memory,
                               "denied": denied, "fallback": fallback}
    return nodes, rooms


def _sealed_editions(db):
    """Count only unadmitted records in locally registered immutable D112 files.

    The atomic feed cursor and the published task index change in the same
    transaction. Neither an upload in progress nor a broken witness is safe
    to advance past. The file name supplies a scheduling hint, never authority.
    """
    queued = 0
    for name, done, error in db.execute("""SELECT name,line,error FROM supply_files
                                       WHERE state='PENDING' AND name GLOB 'd112-*'"""):
        match = re.fullmatch(r"d112-[0-9a-f]{64}-[0-9]{1,4}-([0-9]{1,4})\.jsonl", name)
        if error or not match or not done <= int(match[1]) <= 2500:
            return None
        queued += int(match[1]) - done
    return queued


def _demand(frontier, db, now, request, *, observe_pages=False, directory_limit=None, inventory=None, refill_s=0):
    cfg = frontier.discovery
    if observe_pages:
        require(request["lane"] == "pages" and request.get("provider") in cfg["providers"],
                "only a local page-demand probe can skip lease refresh")
    caps = set(request["formats"])
    require(caps and caps <= set(native.FORMATS) and
            (caps == {"periodical"} if request["lane"] == "periodical" else "periodical" not in caps),
            "invalid discovery formats")
    scratch = integer(request["scratch"], 1)
    output = integer(request["output"], 1)
    nodes, rooms = online(frontier, db, now, caps=caps, output=output, scratch=scratch,
                          provider=request.get("provider"))
    if not nodes:
        return 0, "no_online_capacity"
    ahead = (frontier.publisher and cfg.get("edition_buffer") and request["lane"]=="periodical"
             and not cfg.get("pull_sources"))
    if feed := request.get("feed"):
        state = db.execute("SELECT sha,state FROM supply_files WHERE name=?", (feed["name"],)).fetchone()
        if not state:
            return 0, "awaiting_supply"
        require(state["sha"] == digest(feed["sha256"]) and state["state"] != "QUARANTINED",
                "discovery feed changed or quarantined")
        if state["state"] != "DONE" and not (
                ahead and state["state"] == "PENDING" and feed["name"].startswith("d112-")):
            return 0, "awaiting_supply"
    if not observe_pages:
        dispatch.refresh(db, now)
    if frontier.publisher:
        from .publication import demand
        provider = request.get("provider")
        if provider and request["lane"] == "pages" and request.get("directory_index") is not None:
            from . import directory_stock
            return directory_stock.demand(frontier, db, now, caps, nodes, rooms, provider, directory_limit, inventory,
                                          refill_s=refill_s if observe_pages else 0, index=request["directory_index"])
        # The first question (no URL) only wakes a discovery lane. Evaluate
        # its configured original providers independently. A real HTTP grant
        # must still pass the URL-bound, per-service check below.
        if not provider and "url" not in request and request.get("destinations"):
            keys = request["destinations"]
            require(type(keys) is list and set(keys) <= set(frontier.providers), "unknown discovery destination")
            best = (0, "buffered")
            for key in sorted(set(keys)):
                allowed = {k: v for k, v in nodes.items() if key not in rooms[k]["denied"]}
                if allowed:
                    choice = demand(frontier, db, now, caps, allowed, rooms, key, lane=request["lane"])
                    if choice[0]:
                        return choice
                    best = choice
            return best
        amount, reason = demand(frontier, db, now, caps, nodes, rooms, provider, lane=request["lane"])
        if ahead and amount:
            queued = _sealed_editions(db)
            if queued is None or queued >= amount:
                return 0, "awaiting_supply"
            amount -= queued
        return amount, reason
    maximum = pending_limit(frontier, len(nodes))
    pending = db.execute("""SELECT count(*) FROM (SELECT 1 FROM tasks WHERE state IN ('READY','DEFERRED')
                            LIMIT ?)""", (maximum,)).fetchone()[0]
    if pending >= maximum:
        return 0, "backpressure"
    slots, free, need = dispatch.depth(db, now, list(nodes), cfg["high"], nodes, rooms=rooms)
    if sum(max(0, cfg["low"] - n) for n in slots.values()) <= free:
        return 0, "buffered"
    return min(need, maximum - pending), "needed"


def stock(db, limits):
    """Exact local count for scheduling, historical replay and the series projection."""
    if (db.execute("SELECT 1 FROM sqlite_schema WHERE name='edition_live'").fetchone()
            and db.execute("SELECT 1 FROM identity WHERE name='edition-counts-v1'").fetchone()):
        return dict(db.execute("""SELECT series,count(*) FROM edition_live GROUP BY series
                     ORDER BY 2 DESC,1"""))
    rows = db.execute("""SELECT json_extract(description,'$.edition.series'),count(*) FROM tasks
        WHERE state IN ('READY','LEASED') AND json_extract(description,'$.format')='periodical'
        GROUP BY 1 ORDER BY 2 DESC,1""")
    return dict(rows)


def _stock_reply(db, limits):
    """Apply the RPC size budget only to the wire copy, retaining the exact total."""
    counts = stock(db, limits)
    total = sum(counts.values())
    size = limits.rpc - 2048
    partial = {}
    # Series identifiers are ASCII and do not require escaping. Reserve room
    # for the tail marker, whose name cannot be a catalogue series identifier.
    for name, count in counts.items():
        size -= len(name) + len(str(count)) + 4
        if size < 0:
            partial["$omitted"] = total - sum(partial.values())
            break
        partial[name] = count
    return dict(stock=partial, stock_total=total, stock_series=len(counts),
                stock_truncated="$omitted" in partial)


def yield_to_index(db, provider, now):
    """Let a waiting page use the last free slot while originals are still running.

    A turn never debits credit or changes the provider clock. It expires if the
    feed disappears. Do not hold a slot when an entire wave has drained.
    """
    return bool(db.execute("""SELECT 1 FROM directory_turns d
        JOIN origin_windows w USING(provider) JOIN provider_feedback f USING(provider)
        JOIN providers p USING(provider)
        WHERE d.provider=? AND d.until_time>? AND w.width>1 AND p.next_epoch<=?
          AND max(f.robots,f.header_rate,p.interval)=0
          AND (SELECT count(*) FROM origin_grants g WHERE g.provider=d.provider AND g.deadline>?)=w.width-1
          AND EXISTS(SELECT 1 FROM origin_grants g JOIN attempts a ON g.attempt=a.attempt_id
                     WHERE g.provider=d.provider AND g.deadline>? AND a.reported IS NULL)""",
        (provider, now, now, now, now)).fetchone())


def _waiting_index(db, provider, now):
    # Only a saturated concurrent window is a race with the worker. Explicit
    # intervals, provider feedback and exhausted credit retain their own clocks.
    return bool(db.execute("""SELECT 1 FROM origin_windows w JOIN provider_feedback f USING(provider)
        JOIN providers p USING(provider) WHERE p.provider=? AND p.next_epoch<=? AND p.busy_until>?
          AND w.width>1 AND max(f.robots,f.header_rate,p.interval)=0
          AND (SELECT count(*) FROM origin_grants g WHERE g.provider=p.provider AND g.deadline>?)>=w.width""",
        (provider, now, now, now)).fetchone())


def claim(frontier, db, node, body, now):
    cfg = frontier.discovery
    require(cfg and cfg["node"] == node and body["limit"] == 0 and body["data_kind"] == frontier.kind,
            "unauthorized discovery claim")
    request = body["discovery"]
    lane = request["lane"]
    require(lane in LANES, "unknown discovery operation")
    if cfg.get("pull_sources") and request.get("feed"):
        from .source_transfer import announce
        announce(db, lane, request["feed"])
    # Bind downstream eligibility to the actual service when a URL is known.
    # A discovery caller cannot nominate a different provider to change the region check.
    host = urlsplit(request["url"]).hostname if "url" in request else None
    provider = next((k for k in cfg["providers"] if host in frontier.providers[k]["hosts"]), None)
    publisher = request.get("publisher_search", False)
    require(type(publisher) is bool, "invalid publisher request")
    index = request.get("directory_index")
    if index is not None:
        from .directory_feed import index_url, index_requests, request_reservation
        require(isinstance(index, str) and lane == "pages" and not publisher
                and provider and request.get("url") == index_url(frontier, index)
                and request["formats"] == ["text" if index == "lsm" else "html"],
                "unregistered directory index")
    if publisher:
        # Only the explicitly configured publisher can reserve the extra
        # physical requests for robots and a witnessed search in one grant.
        parts = urlsplit(request["url"])
        require(lane == "pages" and request["formats"] == ["html"] and provider and
                provider == cfg.get("publisher_provider") and parts.netloc == "dir.pastinter.net"
                and parts.path == "/search" and parts.query, "unregistered publisher search")
    demand, reason = _demand(frontier, db, now, {**request, "provider": provider})
    result = {"demand": demand, "state": reason, "retry_after_s": frontier.idle_seconds}
    if frontier.publisher and reason in ("buffered", "awaiting_supply"):
        # Check a sealed file promptly even when the lease pool is full.
        result["poll_after_s"] = .5 if reason == "awaiting_supply" else frontier.idle_seconds / 4
    if cfg.get("pull_sources"):
        result["pull_sources"] = True
    if index is not None and frontier.publisher:
        db.execute("DELETE FROM directory_turns WHERE provider=?", (provider,))
    if not demand:
        return result
    if publisher and frontier.publisher and provider in frontier.publisher["parallel"]:
        # Reserve downstream space for pages whose bodies have not arrived
        # yet. This decision shares the writer transaction with the grant.
        active, duplicate = db.execute("""SELECT count(*),max(url_sha256=?) FROM discovery_attempts
            WHERE provider=? AND lane='pages' AND reported IS NULL AND expires>?""",
            (fingerprint(request["url"]), provider, now)).fetchone()
        if active >= demand or duplicate:
            return {**result, "demand": 0, "state": "search_inflight", "retry_after_s": 1}
        result["demand"] -= active
    if "url" not in request:
        if frontier.publisher and lane == "pages":
            result["page_hosts"] = sorted({host for key in cfg["providers"]
                                           for host in frontier.providers[key]["hosts"]})
        if lane == "periodical":
            # Stock affects D112 selection, not entitlement to an edition.
            result.update(_stock_reply(db, frontier.limits))
            if frontier.publisher:
                from .publication import room
                # Demand decides whether to fetch a new page. A sealed D112
                # page is already paid for and needs no further source grant.
                result["release_page"] = min(2500, room(frontier))
        return result
    url = request["url"]
    parts = urlsplit(url)
    require(public_url(url) == url and parts.scheme == "https" and parts.port is None
            and not common_source_url(parts), "invalid discovery URL")
    if lane == "periodical":
        from .periodical import _query_page
        _query_page(url)
    require(provider, "discovery host outside grant")
    if not registry.allowed_here(frontier, provider):
        return {**result, "state": "region_not_authorized"}
    ceiling = cfg["providers"][provider]
    periodical = lane == "periodical"
    requests = ceiling["requests_max"] if periodical or publisher else 1
    if index is not None:
        requests = request_reservation(frontier, provider, index_requests(index))
        require(ceiling["requests_max"] >= requests, "budget directory robots check")
        if frontier.publisher:
            from . import directory_stock
            if directory_stock.protects_download(frontier, db, now, provider, requests, ceiling["bytes_max"]):
                return {**result, "state": "original_reserved", "retry_after_s": 1}
    require(not publisher or requests >= 2, "budget the publisher robots request")
    require(not periodical or requests >= 2, "budget the IA robots request")
    reserve = {"provider": provider, "reuse": None, "requests_max": requests, "bytes_max": ceiling["bytes_max"]}
    attempt = uid()
    budget = frontier._reserve(db, reserve, now, attempt, node=node)
    if budget is None:
        if index is not None and frontier.publisher and _waiting_index(db, provider, now):
            from .directory_forecast import room
            count, volume = room(frontier, db, now, provider)
            if count >= requests and volume >= ceiling["bytes_max"]:
                # Two feed turns plus scheduling slack. A dead owner cannot
                # leave an indefinite hold on the last parallel connection.
                db.execute("INSERT OR REPLACE INTO directory_turns VALUES(?,?)", (provider, now + 1.5))
                return {**result, "state": "index_turn", "retry_after_s": .5}
        # Only the lane with the last confirmed body may use the shorter
        # retry. This is advisory and never advances a search or issues a grant.
        due = db.execute("""SELECT p.next_epoch FROM providers p
            JOIN discovery_attempts a ON a.attempt_id=p.active
            JOIN discovery_responses r ON r.attempt_id=a.attempt_id
            WHERE p.provider=? AND a.node_id=? AND a.lane=? AND a.reported<a.expires
            AND p.busy_until=0 AND p.next_epoch>? AND p.next_epoch<?
            AND p.requests+?<=coalesce(json_extract(p.policy,'$.requests'),9223372036854775807)
            AND p.bytes+?<=coalesce(json_extract(p.policy,'$.bytes'),9223372036854775807)""",
            (provider, node, lane, now, now + frontier.idle_seconds, requests, ceiling["bytes_max"])).fetchone()
        if due:
            return {**result, "state": "cooldown", "retry_after_s": due[0] - now}
        if frontier.publisher:
            # A saturated pool may have an imminent completion. This hint
            # cannot override provider cooldowns or issue a grant itself.
            hint = db.execute("""SELECT max(p.next_epoch-?,coalesce(f.duration,f.delay*2) /
                max(1,coalesce(w.width,1))) FROM providers p JOIN provider_feedback f USING(provider)
                LEFT JOIN origin_windows w USING(provider) WHERE p.provider=?""", (now, provider)).fetchone()
            if hint:
                return {**result, "state": "cooldown", "retry_after_s": max(.5, hint[0])}
        return {**result, "state": "provider_wait"}
    window, grant = budget
    grant["source_url"] = url
    db.execute("""INSERT INTO discovery_attempts(attempt_id,grant_id,node_id,lane,provider,url_sha256,
                window,issued,expires,requests_max,bytes_max) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
               (attempt, grant["grant_id"], node, lane, provider, fingerprint(url), window, now, grant["expires_at"],
                grant["requests_max"], grant["bytes_max"]))
    return {**result, "state": "granted", "grant": grant}


def cohort(frontier, db, row, now, provider):
    """Discovery, network handoff and final reports share one origin's incident."""
    if frontier.publisher and provider in frontier.publisher["parallel"]:
        from . import refill
        return refill.Cohort(db, row, now, provider)
    return None


def reconcile(db, row, cost, now, provider, *, reason=None, wave=None):
    """Refund only measured unused capacity in the same accounting window."""
    if row["window"] is None:
        return
    wait, interval = seconds(cost.get("retry_after_s", 0)), seconds(cost.get("interval_s", 0))
    unknown = cost["unknown"]
    db.execute("""UPDATE providers SET requests=requests-?,bytes=bytes-?
                  WHERE provider=? AND window=?""",
               (0 if unknown else row["requests_max"] - cost["requests"],
                0 if unknown else row["bytes_max"] - cost["bytes"], provider, row["window"]))
    # Only the final response of Acquisition.get() after its context has
    # exited can release a failed socket. Unreported/abandoned grants and
    # generic unknown costs retain the full reservation until expiry.
    closed = bool(unknown and cost["requests"] and reason in (
        "network_TimeoutError", "network_ConnectionResetError", "network_ConnectionAbortedError",
        "network_ConnectionRefusedError", "network_RemoteDisconnected", "network_IncompleteRead",
        "network_URLError", "network_BrokenPipeError", "network_gaierror", "network_SSLError",
        "network_OSError"))
    if pacing.complete(db, provider, row, cost, now, closed=closed, wave=wave):
        return
    db.execute("""UPDATE providers SET next_epoch=max(next_epoch,?+max(interval,?,?)),
        interval=max(interval,?),busy_until=CASE WHEN active=? AND NOT ? THEN 0 ELSE busy_until END
        WHERE provider=?""", (now, wait, interval, interval, row["attempt_id"], unknown, provider))


def report(frontier, db, node, body, now):
    require(frontier.discovery and frontier.discovery["node"] == node, "unauthorized discovery report")
    value = body["discovery"]
    row = db.execute("SELECT * FROM discovery_attempts WHERE attempt_id=?",
                     (identifier(value["attempt_id"]),)).fetchone()
    require(row and row["node_id"] == node and row["grant_id"] == value["grant_id"],
            "unknown discovery grant")
    checksum = fingerprint(value)
    if row["reported"] is not None:
        require(row["report_hash"] == checksum, "conflicting discovery report")
        return decode(row["receipt"])
    reason, cost = value["reason"], value["cost"]
    require(isinstance(reason, str) and 0 < len(reason) <= 256 and isinstance(cost, dict)
            and cost.keys() <= {"requests", "bytes", "unknown", "elapsed_ms", "interval_s", "retry_after_s",
                                "last_status", "pace"}, "invalid discovery report")
    requests = integer(cost["requests"], 0, row["requests_max"])
    size = integer(cost["bytes"], 0, row["bytes_max"])
    integer(cost["elapsed_ms"])
    require(type(cost["unknown"]) is bool and (requests or not (size or cost["unknown"])),
            "unbound discovery cost")
    if "last_status" in cost:
        integer(cost["last_status"], 100, 599)
    if response := value.get("response"):
        ref = native.reference(response, size)
        require(cost.get("last_status") == 200 and not cost["unknown"]
                and requests >= (2 if row["lane"] == "periodical" else 1), "unverified discovery response")
        db.execute("INSERT INTO discovery_responses VALUES(?,?,?)", (row["attempt_id"], ref["sha256"], ref["bytes"]))
    reconcile(db, row, cost, now, row["provider"], reason=reason,
              wave=cohort(frontier, db, row, now, row["provider"]))
    receipt = {"attempt_id": row["attempt_id"], "receipt_id": uid(), "late": now >= row["expires"]}
    db.execute("""UPDATE discovery_attempts SET reported=?,reason=?,cost=?,report_hash=?,receipt=?
                WHERE attempt_id=?""", (now, reason, wire(cost), checksum, wire(receipt), row["attempt_id"]))
    return receipt
