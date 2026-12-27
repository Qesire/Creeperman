"""Resumable single-origin discovery of independently enumerated publisher pages.

All jobs are Next links rederived from retained originals. The origin clock
and the immutable receipts survive a restart. No submission or settlement
authority is present here. The same files feed the recorded HTML adapter.
"""
from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
import io
import math
import os
from pathlib import Path
import tempfile
from statistics import median
from time import time
from urllib.parse import urlsplit

from ..locking import collector_lock
from ..runtime_resources import parser_slots
from . import publisher_discovery as discovery
from .acquire import Acquisition, Stop, is_network_opener, open_source
from .common import MIB, checked, decode, fingerprint, integer, mkdir, publish, require, save, seconds, sync, uid

SIZE = 5 * MIB
HOST = "dir.pastinter.net"


def _store(path, raw):
    digest = hashlib.sha256(raw).hexdigest()
    target = path / (digest + ".body")
    if not target.is_file():
        fd, name = tempfile.mkstemp(dir=path, suffix=".part")
        temp = Path(name)
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(raw)
                sync(out)
            try:
                publish(temp, target)
            except FileExistsError:
                pass
        finally:
            temp.unlink(missing_ok=True)
    checked(target, len(raw), digest)
    return digest


def verified(root, state, credits):
    """Resolve only original, witnessed forward links, never arbitrary URL strings."""
    load = discovery.retained(root)
    result, edges = [], {}
    # ranked() verifies the entire checkpoint first. All search roots share
    # the same immutable, digest-pinned GET form. Parse each parent only once.
    for task in discovery.ranked(state, site="print", credits=credits):
        u = urlsplit(task["url"])
        require(u.scheme == "https" and u.netloc == HOST and u.path == "/search" and u.query
                and not u.fragment and task["site"] == "print" and task["kind"] == "search",
                "wrong directory route")
        if load("print", task["url"]) is not None:
            continue
        parent = state["pages"][task["parent"]["key"]]
        key = parent["key"]
        if key not in edges:
            raw = load("print", parent["url"])
            require(raw is not None and hashlib.sha256(raw).hexdigest() == parent["sha256"] and
                    discovery._parse(parent, raw, state["plan"]) == parent["data"],
                    "unwitnessed publisher parent")
            edges[key] = {child["key"]: child for child in discovery._follow(state["plan"], parent)}
        require(edges[key].get(task["key"]) == task, "unwitnessed publisher child")
        result.append(task)
    return result


def _chapters(root, tasks):
    """Promote only canonical first pages witnessed in a named edition's headings."""
    from . import publisher_partitions as partitions

    roots = [t for t in tasks if t["number"] == 1]
    if not roots:
        return set()
    load = discovery.retained(root)
    originals = {url: load("print", url) for url in (partitions.CATEGORIES, partitions.CATALOG)}
    if not all(originals.values()):
        return set()  # Older collectors have only a GET form and pagination witnesses.
    originals[discovery.HOME] = load("print", discovery.HOME)
    source, terms = partitions.headings(lambda site, url: originals[url])
    return {t["key"] for t in roots if source["home"] == t["parent"]["sha256"]
            and (t["language"], t["term"].casefold()) in terms
            and t["url"] == discovery.query(t["term"], t["language"])}


class Dispatch:
    """Interleave unmeasured chapters with the existing high-yield order.

    At width W, roughly sqrt(W) choices per W starts explore new headings.
    Width one still alternates when both queues have work. A retained gap
    tracks actual starts across early overloads, not completion order. Once
    one queue drains all other tasks are immediately eligible.
    """

    def __init__(self, tasks, chapters, searches, failures, gap=None, *, rotation=None):
        positions = {q["url"]: i for i, q in enumerate(searches)}
        regular = [t for t in tasks if t["key"] not in chapters]
        # Stable on clean tasks. A repeatedly failing page cannot lead every
        # limited wave, but is still eligible for a rotating probe.
        self.pages = deque(sorted(regular, key=lambda t: (t["url"] in failures, failures.get(t["url"], 0))))
        self.rotation = rotation
        self.probes = 0
        if rotation is not None:
            integer(rotation["starts"], 0, 7)
            require(isinstance(rotation["cursor"], str), "invalid search rotation")
        self.roots = deque(sorted((t for t in tasks if t["key"] in chapters),
                                  key=lambda t: (t["url"] in failures, failures.get(t["url"], 0),
                                                 positions[t["url"]])))
        self.gap = None if gap is None else integer(gap, 0)
        self.explored = 0

    def take(self, width):
        spacing = max(2, math.isqrt(integer(width, 1)-1) + 1)
        if self.roots and (not self.pages or self.gap is None or self.gap >= spacing-1):
            self.gap = 0
            self.explored += 1
            return self.roots.popleft()
        if self.gap is not None:
            self.gap += 1
        if self.rotation is not None:
            if self.rotation["starts"] == 7 and len(self.pages) > 1:
                # The cursor addresses a partition, not a page number which
                # changes after every GET. Skip the ordinary winner this turn.
                cursor = self.rotation["cursor"]
                def order(t):
                    key = fingerprint([t["language"], t["term"]])
                    return (key <= cursor, key)
                winner = self.pages.popleft()
                probe = min(self.pages, key=order)
                self.pages.remove(probe)
                self.pages.appendleft(winner)
                self.rotation.update(starts=0, cursor=order(probe)[1])
                self.probes += 1
                return probe
            self.rotation["starts"] = min(7, self.rotation["starts"] + 1)
        return self.pages.popleft()


def _cooldown(record):
    cost = record["cost"]
    return max(record.get("until", 0), record.get("start_after", 0), record["at"] +
               max(cost.get("retry_after_s", 0), cost.get("interval_s", 0)))


def _recover(path, now):
    """Close an orphan under the session lock without replaying its physical costs."""
    item = decode(path.read_bytes())
    if item["state"] != "reserved" or "expires_at" not in item:
        return item
    expires = seconds(item["expires_at"])
    require(expires > seconds(item["at"]), "invalid publisher grant lifetime")
    if now >= expires:
        # Acquisition journals the request debit *before* opening a socket.
        # Keep exactly that latest snapshot (including unknown byte charges).
        # An interrupted request has no usable receipt even after a 200 header.
        item.update(state="incomplete", code=0, error="interrupted", reported=now)
        save(path, item, replace=True)
    return item


def _retry_at(failed_at, count):
    """Bound retries of one URL without pausing an unrelated partition."""
    return failed_at + min(3600, 30 * 2**min(7, count-1))


def _one(base, task, agent, robots, interval, timeout, opener, clock, owner=None, *, rolling=False, starts=None):
    uri, request = task["url"], uid()
    started = clock()
    marker = mkdir(base / "attempts") / (request + ".json")
    cost = dict(requests=0, bytes=0, unknown=False)
    provenance = dict(at=started, agent=agent, url=uri, task=task["key"], source=task["parent"],
                      attempt=request, provider=HOST)

    def report(value):
        if owner is not None:
            owner.debit(value)
        save(marker, dict(**provenance, updated=clock(), expires_at=grant["expires_at"],
                          cost=dict(value), state="reserved"), replace=True)

    grant = dict(source_url=uri, interval_s=interval, requests_max=7, bytes_max=SIZE+MIB,
                 expires_at=clock()+8*timeout+interval*7, network_timing=True)
    if owner is not None:
        grant = dict(owner.grant, network_timing=True)
        require(grant["source_url"] == uri, "publisher grant changed")
        provenance["discovery_attempt"] = grant["attempt_id"]
    lease = dict(grant=grant)
    if owner is not None:
        # Only the registered discovery adapter can supply a recorded
        # Frontier grant. Standalone windows remain untagged.
        lease["data_kind"] = owner.kind
    tx = Acquisition(lease, cost, report, agent=agent, timeout=timeout, clock=clock, opener=opener)
    if owner is not None:
        tx.memo = owner.memory
    if starts is not None:
        tx.start_clock = starts
    tx.robots.update(robots)
    report(cost)
    result = {}
    try:
        tx.authorize(uri)
        buf = io.BytesIO()
        # The first page pays for shared rules and pacing. Only attribute its
        # own GET to the query. Offline playback uses its recorded clock.
        before = tx.network.copy() if is_network_opener(opener) else None
        status, headers = tx.get(uri, buf, SIZE, exact=False, passthrough=True)
        result.update(code=status, headers={k: headers[k] for k in ("content-type", "etag", "last-modified",
                      "retry-after", "content-length") if k in headers})
        if status == 200:
            raw = buf.getvalue()
            result.update(sha256=_store(base, raw), bytes=len(raw))
            if before and tx.network["requests"] == before["requests"] + 1:
                elapsed = sum(tx.network[k] - before[k] for k in ("header_ns", "body_ns"))
                if elapsed > 0:
                    result["page_get_ns"] = elapsed
    except Stop as exc:
        result.update(code=0, error=exc.reason)
        # No page on this origin can make progress until DNS works. Keep
        # this on the attempt too, in case latest.json is never committed.
        if exc.reason == "network_gaierror":
            cost["retry_after_s"] = max(30, cost.get("retry_after_s", 0))
    if starts is not None:
        result["start_after"] = getattr(tx, "start_after", 0)
    result.update(**provenance, cost=cost, state="received" if result["code"] == 200 else "incomplete",
                  seconds=max(0, clock()-started), reported=clock())
    # A granted success is visible to retained readers only after the
    # Frontier has confirmed the exact body. The journal owns publication.
    if owner is None or result["code"] != 200:
        save(marker, result, replace=True)
        if result["code"] == 200:
            save(base / (fingerprint(uri)+".json"), result)
    if owner is not None:
        owner.stage(result, raw if result["code"] == 200 else None)
        if not rolling:
            owner.finish(result)
    return result, tx.robots


class Window:
    """Grow on completed cohorts. A single long tail must not serialize the origin."""
    def __init__(self, width, capacity, latency=None):
        self.width = min(width, capacity)
        self.capacity = capacity
        self.latency = latency
        self.samples = []
        self.last_drop = 0
        self.peak = self.width

    def response(self, seconds, *, hard=False, started=0, now=0):
        if hard:
            self.samples.clear()
            if self.last_drop <= started:
                self.width = max(1, self.width // 2)
                self.last_drop = now
            return
        if seconds is None or started < self.last_drop:
            return
        self.samples.append(seconds)
        if len(self.samples) < self.width:
            return
        value = median(self.samples)
        if self.latency and value > 1.5 * self.latency and self.width > 1:
            self.width = max(1, self.width * 3 // 4)
            self.last_drop = now
        else:
            self.width = min(self.capacity, 1 + self.width)
        self.latency = (3 * self.latency + value) / 4 if self.latency else value
        self.peak = max(self.peak, self.width)
        self.samples.clear()


def timeout_for(samples, *, initial=30):
    """Use the recent upper tail, including right-censored timeouts.

    Avoid repeatedly cutting off expensive search pages near the median.
    Timeout is a socket bound, never an instruction to start another request.
    """
    if not samples:
        return initial
    latest = sorted(samples, reverse=True)[:128]
    successes = [t for _, t, success in latest if success]
    if not successes:
        return initial
    values = sorted(t for _, t, _ in latest)
    p95 = values[math.ceil(len(values)*.95)-1]
    return max(initial, math.ceil(min(2 * max(successes), p95 + median(successes))))


def advance(root, state, credits, *, agent, capacity=None, timeout=30, clock=time, opener=open_source,
            max_starts=None, owner=None, rolling=None):
    """One asynchronous wave, with congestion feedback and no repeated successful requests.

    The first response establishes site rules. Explicit spacing serializes
    subsequent starts. An overload or refusal stops new starts immediately.
    Only completed attempts can change the next window. Recover an interrupted
    receipt publication before scheduling any new outbound operation.
    max_starts bounds dispatched pages, not robots requests or concurrent
    sockets. Zero performs a read-free pause. Reconcile and reprice between waves.
    """
    if max_starts is not None and not integer(max_starts, 0):
        return dict(state="paused", pages=0, requests=0, bytes=0)
    if rolling is not None:
        require(owner is not None and owner.producer.pipelined and owner.producer.owner is owner,
                "unregistered publisher pipeline")
    elif owner is not None:
        require(capacity == 1 and max_starts == 1, "one grant per publisher turn")
    capacity = parser_slots() if capacity is None else integer(capacity, 1)
    require(agent.strip() and (timeout is None or integer(timeout, 1)), "an identifying user agent and timeout are required")
    root = Path(root)
    base = mkdir(root / "print")
    latest = base / "latest.json"
    with collector_lock(base / "session"):
        old = decode(latest.read_bytes()) if latest.exists() else dict(
            host=HOST, at=0, cost={}, width=1, until=0)
        require(old["host"] == HOST, "different publisher clock")
        until, interval = _cooldown(old), old["cost"].get("interval_s", 0)
        outstanding, timings, failures, counts = {}, [], {}, Counter()
        now = clock()
        for path in mkdir(base / "attempts").glob("*.json"):
            item = _recover(path, now)
            url = item["url"]
            if item["state"] == "reserved":
                # Old reservations have no provable upper bound. Keep them
                # blocked, even if a second reservation has a known expiry.
                outstanding[url] = max(outstanding.get(url, 0), item.get("expires_at", math.inf))
                if "updated" in item and "cost" in item:
                    until = max(until, _cooldown(dict(at=item["updated"], cost=item["cost"])))
                continue
            # An overlapping sibling may have saved latest.json after this
            # attempt but before its response was incorporated into that file.
            ended = item["expires_at"] if item.get("error") == "interrupted" else item["reported"]
            until = max(until, _cooldown(dict(at=ended, cost=item["cost"], start_after=item.get("start_after", 0))))
            if item["state"] == "incomplete":
                failures[url] = max(failures.get(url, 0), ended)
                counts[url] += 1
            if item.get("seconds") and (item.get("code") == 200 or item.get("error") == "network_TimeoutError"):
                timings.append((item["reported"], item["seconds"], item.get("code") == 200))
            if item["state"] == "received":
                receipt = base / (fingerprint(item["url"]) + ".json")
                if not receipt.exists():
                    checked(base/(item["sha256"]+".body"), item["bytes"], item["sha256"])
                    save(receipt, item)
        if timeout is None:
            timeout = timeout_for(timings)
        if until > clock():
            return dict(state="cooldown", until=until)
        tasks, deferred, retry = [], 0, math.inf
        now = clock()
        for task in verified(root, state, credits):
            url = task["url"]
            if url in outstanding:
                retry = min(retry, outstanding[url])
            elif url in failures and (due := _retry_at(failures[url], counts[url])) > now:
                deferred += 1
                retry = min(retry, due)
            else:
                tasks.append(task)
        if not tasks:
            if math.isfinite(retry):
                return dict(state="cooldown", until=retry, deferred=deferred, outstanding=len(outstanding))
            return dict(state="idle", outstanding=len(outstanding))
        if rolling:
            from .publisher_pipeline import run
            return run(owner.producer, old, state, tasks, failures, counts, outstanding, retry,
                       capacity, max_starts, timeout, *rolling)
        dispatch = Dispatch(tasks, _chapters(root, tasks), state["plan"]["searches"],
                            failures, old.get("chapter_gap"),
                            rotation=old.get("page_rotation", dict(starts=0, cursor="")))
        limit = len(tasks) if max_starts is None else min(len(tasks), max_starts)
        width = min(capacity, integer(old.get("width", 1), 1))
        active, robots, events = {}, {}, []
        pause, sent = False, 0
        latency = old.get("header_s")
        probe = old["cost"].get("network", {})
        if not latency and probe.get("requests"):
            latency = probe["header_ns"]/probe["requests"]/1e9
        window = Window(width, capacity, latency)
        with ThreadPoolExecutor(max_workers=capacity) as pool:
            while active or (not pause and sent < limit and clock() >= until):
                room = 1 if interval or not robots else window.width
                while not pause and len(active) < room and sent < limit and clock() >= until:
                    t = dispatch.take(1 if interval else window.width)
                    if owner is not None:
                        if not owner.reserve(t["url"]):
                            return dict(state=owner.wait_reason, retry_after_s=owner.wait, pages=0,
                                        requests=0, bytes=0)
                        # Commit the turn before the GET. Recovery can publish a
                        # durable REPORT without ever re-entering this loop.
                        # Keep all prior provider deadlines until completion.
                        save(latest, dict(old, page_rotation=dispatch.rotation,
                                          chapter_gap=dispatch.gap), replace=True)
                    job = pool.submit(_one, base, t, agent, dict(robots), interval, timeout, opener, clock, owner)
                    active[job] = t
                    sent += 1
                if not active:
                    break
                done, _ = wait(active, return_when=FIRST_COMPLETED)
                for job in done:
                    del active[job]
                    r, rules = job.result()
                    robots.update(rules)
                    cost = r["cost"]
                    events.append(r)
                    if r["state"] == "incomplete":
                        deferred += 1
                        retry = min(retry, _retry_at(r["reported"], counts[r["url"]]+1))
                    interval = max(interval, cost.get("interval_s", 0))
                    until = max(until, r["reported"]+max(interval, cost.get("retry_after_s", 0)))
                    if r["code"] == 200 and not pause:
                        sample = cost["network"]["header_ns"]/max(1, cost["network"]["requests"])/1e9
                        if not interval:
                            window.response(sample, started=r["at"], now=r["reported"])
                    elif r["code"] not in (200, 404, 410):
                        # Per-object HTTP errors and disconnected sockets do
                        # not deny access to independent sibling pages.
                        error = r.get("error", "")
                        if cost.get("retry_after_s") or error.startswith(("robots", "service_backoff")):
                            pause = True
                        window.response(None, hard=True, started=r["at"], now=r["reported"])
                    save(latest, dict(host=HOST, cost=dict(cost, interval_s=interval), at=clock(), width=window.width,
                                      until=until, header_s=window.latency, origin=state["digest"], attempt=r["attempt"],
                                      chapter_gap=dispatch.gap, page_rotation=dispatch.rotation), replace=True)
        received = sum(r["state"] == "received" for r in events)
        # Do not persist page deadlines as a provider-wide block. A successful
        # sibling can have a new Next link immediately after reconciliation.
        waiting = {}
        if math.isfinite(retry):
            waiting = dict(deferred=deferred, page_until=retry)
            if not received and sent == len(tasks):
                until = max(until, retry)
        return dict(state="received" if received and received == len(events) else "incomplete",
                    pages=len(events), received_pages=received, failed_pages=len(events)-received, width=window.width,
                    peak=window.peak, timeout=timeout, chapter_starts=dispatch.explored,
                    remaining=len(tasks)-sent, outstanding=len(outstanding), until=until, probes=dispatch.probes,
                    requests=sum(r["cost"]["requests"] for r in events),
                    bytes=sum(r["cost"]["bytes"] for r in events),
                    statuses=dict(Counter(str(r.get("error", r["code"])) for r in events)), **waiting)
