"""Rolling publisher acquisition. The Frontier still authorizes each URL.

The caller owns the feed and origin locks. Only the coordinator publishes
receipts, admits tasks and reprices the next choice. Each I/O thread can
advance only its own journal, as far as a durable REPORT.
"""
from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from math import ceil, isfinite
from statistics import median
from time import monotonic
from threading import Event

from . import publisher_window as window
from .acquire import Stop
from .common import database, save
from .request_clock import Clock


class PacedWindow:
    """Fit in-flight page GETs to the configured start rate, below the origin grant."""
    def __init__(self, spacing):
        self.spacing = spacing
        self.recent = deque(maxlen=5)

    def observe(self, result):
        # page_get_ns excludes rules, waiting for the socket and downstream work.
        elapsed = result.get("page_get_ns")
        if elapsed and result["state"] == "received":
            self.recent.append(elapsed / 1e9)

    def target(self, capacity, ages=()):
        if not self.spacing or not self.recent:
            return capacity
        width = min(capacity, max(1, ceil(median(self.recent) / self.spacing)))
        # A sudden slowdown is initially right-censored. Preserve one
        # replacement per overdue transfer until completions update the median.
        overdue = sum(age >= width*self.spacing for age in ages)
        return min(capacity, width + overdue)


class Starts(Clock):
    """Optional extra pacing at the actual socket, including cold rules."""

    def __init__(self, spacing):
        super().__init__()
        self.floor = spacing
        self.stopped = Event()

    def stop(self):
        self.stopped.set()

    def before_open(self, tx):
        def slack():
            return min(tx.grant["expires_at"]-tx.clock(), tx.deadline-self.clock())
        def wait(seconds):
            if self.stopped.wait(seconds):
                raise Stop("publisher_paused")
        if not self.take(0, slack, wait):
            raise Stop("grant_expired")
        if self.stopped.is_set():
            raise Stop("publisher_paused")
        if self.floor:
            tx.start_after = tx.clock()+self.floor

    def remaining(self, pending):
        with self.lock:
            # Keep at most one authorized but not yet started socket.
            if pending is not None and self.count == pending:
                return .02
            return max(0, self.last+self.floor-self.clock()) if self.count else 0


def _fresh(memory, now):
    return any(spec["at"] <= now < spec["until"] for _,spec,_,_ in memory.rules.values())


def _room(feed, active):
    # Called only while a slow sibling is outstanding. Checking this read-only
    # snapshot does not add failed claims to the durable operation log.
    from . import gate
    hub = feed.frontier
    with database(hub.path) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        request = dict(feed.owner._request()["discovery"], provider=feed.provider)
        amount, _ = gate._demand(hub, db, hub.clock(), request, observe_pages=True)
        return amount > active


def run(feed, old, state, tasks, failures, counts, outstanding, retry, capacity, limit, timeout,
        receive, stop, progress):
    base = feed.root/"print"
    latest = base/"latest.json"
    clock = feed.clock
    starts = Starts(feed.spacing)
    window_size = feed.window
    if feed.spacing and outstanding:
        # An interrupted request could have started immediately before
        # shutdown. Keep the existing deadlines until its custody is known.
        deadline = max(outstanding.values())
        if not isfinite(deadline):
            return dict(state="outstanding", retry_after_s=30, outstanding=len(outstanding))
        return dict(state="cooldown", until=deadline, outstanding=len(outstanding))
    rotation = old.get("page_rotation", dict(starts=0, cursor=""))
    gap = old.get("chapter_gap")
    active, free = {}, list(reversed(range(capacity)))
    memory = feed.confirmed
    pending_start = None
    blocked = None
    pause = False
    statuses = Counter()
    sent = pages = received = total = requests = peak = probes = chapters = 0
    until = 0
    # The authoritative adaptive width lives in the grant ledger, including
    # any faster shrink on service pressure. Never create a second AIMD loop.
    with ThreadPoolExecutor(max_workers=capacity, thread_name_prefix="publisher-get") as pool:
        while True:
            if starts.stopped.is_set() or (stop and stop()):
                pause = True
            remaining = starts.remaining(pending_start if active else None) if feed.spacing else 0
            flying = {item[1] for item in active.values()}
            ready = [t for t in tasks if t["url"] not in outstanding and
                     t["url"] not in flying and
                     (t["url"] not in failures or
                      window._retry_at(failures[t["url"]], counts[t["url"]]) <= clock())]
            # A cold or expired robots record gets one turn. Every sibling
            # separately rechecks TTL, path permission and time windows.
            cold = not _fresh(memory, clock())
            eligible = (free and ready and not pause and not (cold and active)
                        and (limit is None or sent < limit) and clock() >= until)
            now = monotonic()
            width = window_size.target(capacity, (now-item[2] for item in active.values()))
            space = eligible and len(active) < width and len(active)+feed._depth() < feed.limit
            dispatch = space and not blocked
            if dispatch and not remaining and not any(f.done() for f in active):
                turn = window.Dispatch(ready, window._chapters(feed.root, ready), state["plan"]["searches"],
                                       failures, gap, rotation=rotation.copy())
                task = turn.take(max(1, peak))
                lane = feed._lane(free[-1])
                lane.memory.rules = memory.rules.copy()
                if not lane.reserve(task["url"]):
                    blocked = dict(state=lane.wait_reason, retry_after_s=lane.wait)
                else:
                    rotation, gap = turn.rotation, turn.gap
                    probes += turn.probes
                    chapters += turn.explored
                    save(latest, dict(old, page_rotation=rotation, chapter_gap=gap), replace=True)
                    slot = free.pop()
                    if feed.spacing:
                        with starts.lock:
                            pending_start = starts.count
                    future = pool.submit(window._one, base, task, feed.agent, {}, 0, timeout, feed.opener,
                                         clock, lane, rolling=True, starts=starts)
                    active[future] = slot, task["url"], monotonic()
                    sent += 1
                    peak = max(peak, len(active))
                    continue
            if not active:
                if dispatch and remaining:
                    # Return control to the CLI for an interruptible wait.
                    until = max(until, clock()+remaining)
                break
            # A consumer can release room without completing a download.
            # A provider block, by contrast, waits for real network feedback.
            demand = blocked and blocked["state"] in ("search_inflight", "buffered", "no_online_capacity")
            delay = remaining if dispatch and remaining else None
            if eligible and (not space or demand):
                delay = .2
            done, _ = wait(active, timeout=delay, return_when=FIRST_COMPLETED)
            if not done and demand and space and _room(feed, len(active)):
                blocked = None
            arrivals = []
            refresh = False
            for future in done:
                slot, url, _ = active.pop(future)
                free.append(slot)
                lane = feed._lane(slot)
                result, _ = future.result()
                lane.finish(result)
                window_size.observe(result)
                if "rules_saved" in result["cost"]:
                    memory.rules.update(lane.memory.rules)
                cost = result["cost"]
                pages += 1
                requests += cost["requests"]
                total += cost["bytes"]
                statuses[str(result.get("error", result["code"]))] += 1
                until = max(until, result["reported"]+max(cost.get("retry_after_s",0),
                                                          cost.get("interval_s",0)))
                if cost.get("retry_after_s") or cost.get("interval_s") or cost.get("unknown"):
                    pause = True
                if result["state"] == "received":
                    received += 1
                else:
                    failures[url] = result["reported"]
                    counts[url] += 1
                    retry = min(retry, window._retry_at(result["reported"], counts[url]))
                    if result.get("error","").startswith(("robots","service_backoff")):
                        pause = True
                old = dict(host=window.HOST, cost=cost, at=clock(), width=1,
                           until=max(until, old.get("until",0), result.get("start_after",0)),
                           origin=state["digest"], attempt=result["attempt"],
                           chapter_gap=gap, page_rotation=rotation)
                save(latest, old, replace=True)
                refresh |= result["state"] == "received"
                if progress:
                    arrivals.append(dict(state=result["state"], at=clock(), in_flight=len(active), slot=slot,
                                         download_limit=window_size.target(capacity),
                                         page_get_ns=result.get("page_get_ns"),
                                         attempt=result["attempt"], pages=pages, received_pages=received,
                                         requests=requests, bytes=total))
                # A new completion can change the service window and demand.
                blocked = None
            if refresh:
                # Re-verify and reprice once per completed set. Do not wait
                # for the remaining transfers, even with a full initial wave.
                state, credits = receive()
                tasks = window.verified(feed.root, state, credits)
            for row in arrivals:
                progress(row)
    if not sent and blocked:
        return dict(**blocked, pages=0, requests=0, bytes=0)
    until = max(until, old.get("until",0))
    if not received and isfinite(retry) and not ready:
        until = max(until, retry)
    return dict(state="received" if received == pages else "incomplete", pages=pages,
                received_pages=received, failed_pages=pages-received, peak=peak, capacity=capacity,
                until=until, probes=probes, chapter_starts=chapters, remaining=len(ready),
                outstanding=len(outstanding), requests=requests, bytes=total, statuses=dict(statuses))
