"""Account separately for CDX, robots, explicit holds and measured local recovery."""
from __future__ import annotations

import math
from urllib.parse import urlsplit

from ..source_network import _rate_interval, _retry_after
from .acquire import Acquisition, Stop
from .common import decode

DDL = """
CREATE INDEX IF NOT EXISTS annual_recent ON attempts(issued);
CREATE TABLE IF NOT EXISTS annual_pressure(provider TEXT PRIMARY KEY, at REAL NOT NULL);
"""


class Metered(Acquisition):
    """Keep numeric signals, never arbitrary HTTP headers, cookies or queries."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.hops = []

    def _get(self, url, target, maximum, **kwargs):
        before = self.cost["requests"]
        self.hop = {"endpoint": "robots" if kwargs.get("robots") else "cdx"}
        # A failed connection must not inherit a 404 or a 200 from robots.
        self.cost.pop("last_status", None)
        start = self.clock()
        try:
            return super()._get(url, target, maximum, **kwargs)
        finally:
            if self.cost["requests"] > before:
                self.hop["elapsed_ms"] = max(0, round((self.clock()-start)*1000))
                self.hop["status"] = self.cost.get("last_status")
                self.hops.append(self.hop)

    def _feedback(self, url, status, headers, *, robots=False):
        now = self.clock()
        hop = self.hop
        hop["headers_ms"] = max(0, round((now-self.previous)*1000))
        if "retry-after" in headers:
            hop["retry_after_s"] = _retry_after(headers, now)
        rate = _rate_interval(urlsplit(url).hostname, headers)
        if rate:
            hop["header_interval_s"] = rate
        if any(headers.get(key) == "0" for key in ("x-ratelimit-remaining", "ratelimit-remaining")):
            hop["exhausted"] = True
            try:
                reset = float(headers["x-ratelimit-reset"]) - now
            except (KeyError, ValueError):
                pass
            else:
                if math.isfinite(reset):
                    hop["reset_s"] = max(0, reset)
        try:
            super()._feedback(url, status, headers, robots=robots)
        except Stop:
            if (hop["endpoint"] == "cdx" and status == 503 and "retry_after_s" not in hop
                    and not hop.get("exhausted") and self.pace and self.pace.windowed):
                # No advertised hold. Drop only the unadvertised default.
                # The origin window still shrinks and waits for recovery.
                self.cost.pop("retry_after_s", None)
                hop["measured_recovery"] = True
            elif "retry_after_s" in self.cost:
                hop["applied_s"] = self.cost["retry_after_s"]
            raise


class Wave:
    """A pressure event applies once to requests already in flight at that time."""

    def __init__(self, db, row, now):
        self.db, self.provider, self.now = db, row["provider"], now
        previous = db.execute("SELECT at FROM annual_pressure WHERE provider=?", (self.provider,)).fetchone()
        self.overlap = bool(previous and previous[0] > row["issued"])
        self.signals = dict(overlap=self.overlap, recovery_s=0.0)

    def hold(self, delay, duration, failures, wait):
        self.db.execute("INSERT OR REPLACE INTO annual_pressure VALUES(?,?)", (self.provider, self.now))
        # Use the measured service time, leaving the independent RTT estimate
        # untouched. Consecutive independent incidents increase the wait.
        base = max(delay, duration or 0)
        hold = 0.0 if wait else max(base, min(60, base * 2**min(16, max(0, failures-1))))
        self.signals["recovery_s"] = hold
        return hold


def sample(db, now, span=300):
    """Sliding activity by issue time. No retroactive estimation of old API hops."""
    totals = dict(seconds=span, operations=0, reported=0, charged=0, cdx=0, robots=0, legacy=0,
                  ok=0, unavailable=0, timeout=0, refused=0, advertised=0, local=0, unknown=0)
    durations, pairs = [], set()
    for row in db.execute("""SELECT a.hostname,a.year,a.cost,u.requests,u.meta FROM attempts a
              JOIN annual_attempt u ON u.id=a.ref WHERE a.issued>? AND a.issued<=?""", (now-span, now)):
        totals["operations"] += 1
        pairs.add((row["hostname"], row["year"]))
        if row["meta"] is None:
            continue
        meta, cost = decode(row["meta"]), decode(row["cost"])
        totals["reported"] += 1
        totals["charged"] += row["requests"]
        totals["unknown"] += int(cost["unknown"])
        if "hops" not in meta:
            totals["legacy"] += 1
        for hop in meta.get("hops", ()):
            totals[hop["endpoint"]] += 1
            totals["advertised"] += int(hop.get("retry_after_s") is not None)
        totals["local"] += int(meta.get("pressure", {}).get("recovery_s", 0) > 0)
        totals["ok"] += int(meta["state"] == "received" and meta["http_status"] == 200)
        totals["unavailable"] += int(meta["http_status"] == 503)
        totals["timeout"] += int(meta["state"] == "network_TimeoutError")
        totals["refused"] += int(meta["state"] == "network_ConnectionRefusedError")
        durations.append(cost["elapsed_ms"])
    durations.sort()
    return dict(totals, pairs=len(pairs), per_min=round(60*totals["operations"]/span, 3),
                p95_ms=durations[math.ceil(.95*len(durations))-1] if durations else None,
                average_ms=round(sum(durations)/len(durations)) if durations else None)
