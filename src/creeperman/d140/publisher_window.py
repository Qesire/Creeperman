"""Resumable single-origin discovery of independently enumerated publisher pages.

All jobs are Next links rederived from retained originals. The origin clock
and the immutable receipts survive a restart. No submission or settlement
authority is present here. The same files feed the recorded HTML adapter.
"""
from __future__ import annotations

from collections import Counter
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
from .acquire import Acquisition, Stop, open_source
from .common import MIB, checked, decode, fingerprint, integer, mkdir, publish, require, save, sync, uid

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
    discovery.verify(state)
    load = discovery.retained(root)
    result = []
    for task in discovery.ranked(state, site="print", credits=credits):
        u = urlsplit(task["url"])
        require(u.scheme == "https" and u.netloc == HOST and u.path == "/search" and u.query
                and not u.fragment and task["site"] == "print" and task["kind"] == "search",
                "wrong directory route")
        if load("print", task["url"]) is not None:
            continue
        parent = state["pages"][task["parent"]["key"]]
        raw = load("print", parent["url"])
        require(raw is not None and hashlib.sha256(raw).hexdigest() == parent["sha256"] and
                discovery._parse(parent, raw, state["plan"]) == parent["data"]
                and task in discovery._follow(state["plan"], parent), "unwitnessed publisher child")
        result.append(task)
    return result


def _cooldown(record):
    cost = record["cost"]
    return max(record.get("until", 0), record["at"] +
               max(cost.get("retry_after_s", 0), cost.get("interval_s", 0)))


def _one(base, task, agent, robots, interval, timeout, opener, clock):
    uri, request = task["url"], uid()
    started = clock()
    marker = mkdir(base / "attempts") / (request + ".json")
    cost = dict(requests=0, bytes=0, unknown=False)
    provenance = dict(at=started, agent=agent, url=uri, task=task["key"], source=task["parent"],
                      attempt=request, provider=HOST)

    def report(value):
        save(marker, dict(**provenance, updated=clock(), cost=dict(value), state="reserved"), replace=True)

    grant = dict(source_url=uri, interval_s=interval, requests_max=7, bytes_max=SIZE+MIB,
                 expires_at=clock()+8*timeout+interval*7, network_timing=True)
    tx = Acquisition(dict(grant=grant), cost, report, agent=agent, timeout=timeout, clock=clock, opener=opener)
    tx.robots.update(robots)
    report(cost)
    result = {}
    try:
        tx.authorize(uri)
        buf = io.BytesIO()
        status, headers = tx.get(uri, buf, SIZE, exact=False, passthrough=True)
        result.update(code=status, headers={k: headers[k] for k in ("content-type", "etag", "last-modified",
                      "retry-after", "content-length") if k in headers})
        if status == 200:
            raw = buf.getvalue()
            result.update(sha256=_store(base, raw), bytes=len(raw))
    except Stop as exc:
        result.update(code=0, error=exc.reason)
    result.update(**provenance, cost=cost, state="received" if result["code"] == 200 else "incomplete",
                  seconds=max(0, clock()-started), reported=clock())
    save(marker, result, replace=True)
    if result["code"] == 200:
        save(base / (fingerprint(uri)+".json"), result)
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


def advance(root, state, credits, *, agent, capacity=None, timeout=30, clock=time, opener=open_source):
    """One asynchronous wave, with congestion feedback and no repeated successful requests.

    The first response establishes site rules. Explicit spacing serializes
    subsequent starts. An overload or refusal stops new starts immediately.
    Only completed attempts can change the next window. Recover an interrupted
    receipt publication before scheduling any new outbound operation.
    """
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
        outstanding, timings = set(), []
        for path in mkdir(base / "attempts").glob("*.json"):
            item = decode(path.read_bytes())
            if item["state"] == "reserved":
                outstanding.add(item["url"])
            elif item["reported"] > old["at"]:
                until = max(until, _cooldown(dict(at=item["reported"], cost=item["cost"])))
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
        tasks = [t for t in verified(root, state, credits) if t["url"] not in outstanding]
        if not tasks:
            return dict(state="idle", outstanding=len(outstanding))
        width = min(capacity, integer(old.get("width", 1), 1))
        active, robots, events = {}, {}, []
        pause, sent = False, 0
        latency = old.get("header_s")
        probe = old["cost"].get("network", {})
        if not latency and probe.get("requests"):
            latency = probe["header_ns"]/probe["requests"]/1e9
        window = Window(width, capacity, latency)
        with ThreadPoolExecutor(max_workers=capacity) as pool:
            while active or (not pause and sent < len(tasks) and clock() >= until):
                room = 1 if interval or not robots else window.width
                while not pause and len(active) < room and sent < len(tasks) and clock() >= until:
                    t = tasks[sent]
                    job = pool.submit(_one, base, t, agent, dict(robots), interval, timeout, opener, clock)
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
                                      until=until, header_s=window.latency, origin=state["digest"], attempt=r["attempt"]), replace=True)
        return dict(state="incomplete" if pause else "received", pages=len(events), width=window.width,
                    peak=window.peak, timeout=timeout,
                    remaining=len(tasks)-sent, outstanding=len(outstanding), until=until,
                    requests=sum(r["cost"]["requests"] for r in events),
                    bytes=sum(r["cost"]["bytes"] for r in events),
                    statuses=dict(Counter(str(r.get("error", r["code"])) for r in events)))
