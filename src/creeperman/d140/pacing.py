"""Shared service feedback. Workers still need only one grant per original."""
from .common import integer, require, seconds, wire
from . import parallel, outlets

DDL = """
CREATE TABLE IF NOT EXISTS provider_feedback(
 provider TEXT PRIMARY KEY REFERENCES providers, delay REAL NOT NULL,
 header_rate REAL NOT NULL DEFAULT 0, robots REAL NOT NULL DEFAULT 0,
 observations INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
 duration REAL, updated REAL);
CREATE TABLE IF NOT EXISTS provider_allowance(
 provider TEXT PRIMARY KEY REFERENCES providers, remaining INTEGER NOT NULL,
 reset_at REAL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS network_finished(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, at REAL NOT NULL, cost BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS contract_turns(
 provider TEXT, contract TEXT, turn INTEGER NOT NULL, PRIMARY KEY(provider,contract));
""" + parallel.DDL + outlets.DDL


def ceiling(policy, key):
    """A null aggregate counts costs without imposing a synthetic quota."""
    value = policy[key]
    if value is None and "adaptive" in policy:
        return 2**63 - 1  # SQLite counter width. Every individual grant stays bounded.
    return integer(value, 1)


def configure(db, provider, policy):
    if "adaptive" not in policy:
        return
    cfg = policy["adaptive"]
    require(isinstance(cfg, dict) and set(cfg) == {"initial_s"}, "invalid load feedback settings")
    delay = seconds(cfg["initial_s"])
    require(delay > 0, "adaptive start needs an initial measurement or interval")
    db.execute("INSERT OR IGNORE INTO provider_feedback(provider,delay) VALUES(?,?)", (provider, delay))


def terms(db, provider):
    row = db.execute("SELECT delay,header_rate,robots FROM provider_feedback WHERE provider=?",
                     (provider,)).fetchone()
    return dict(zip(("delay", "rate", "robots"), row)) if row else None


def allowances(headers, now):
    """Read each counter together with its own reset, ignoring ambiguous values."""
    for prefix in ("x-ratelimit-", "ratelimit-"):
        left = headers.get(prefix + "remaining", "").strip()
        if not (0 < len(left) <= 18 and left.isascii() and left.isdigit()):
            continue
        reset = headers.get(prefix + "reset", "").strip()
        at = None
        if 0 < len(reset) <= 12 and reset.isascii() and reset.isdigit():
            # X-RateLimit-Reset uses an epoch, RateLimit-Reset a delay.
            value = int(reset) if prefix.startswith("x-") else now + int(reset)
            if value > now:
                at = value
        yield int(left), at


class ResponseClock:
    """Smooth only measured header latency, excluding parsing, body size and imposed waits."""

    def __init__(self, grant, cost):
        state = grant["feedback"]
        self.floor = grant["interval_s"]
        # The live controller already varies the number of outstanding
        # requests. RTT is a signal for that loop, not a second quiet period.
        self.windowed = grant.get("windowed") is True
        self.allowance = state.get("report_allowance") is True
        self.delay = state["delay"]
        self.rate, self.robots = state["rate"], state["robots"]
        self.sample = cost["pace"] = {"count": 0, "seconds": 0.0}

    def interval(self):
        return max(self.floor, 0 if self.windowed else self.delay, self.rate, self.robots)

    def observe(self, latency):
        # Same smoothing as source_http_clock.observe_latency. Only called
        # after a complete, successfully read HTTP body.
        self.delay = (self.delay + latency) / 2
        self.sample["seconds"] += latency
        self.sample["count"] += 1
        self.sample["complete"] = True

    def allowance_header(self, headers, now):
        """Remote counters are hints for placement only. The Hub still issues each grant."""
        if not self.allowance:
            return
        hints = list(allowances(headers, now))
        if hints:
            left, at = min(hints, key=lambda item: (item[0], -(item[1] or 0)))
            self.sample["remaining"] = left
            self.sample.pop("reset_at", None)
            if at is not None:
                self.sample["reset_at"] = at

    def header(self, rate):
        if rate:
            self.rate = self.sample["rate"] = max(rate, self.sample.get("rate", 0))

    def rules(self, delay):
        self.robots = self.sample["robots"] = max(delay, self.sample.get("robots", 0))


def network_cost(cost):
    return {k: cost[k] for k in ("requests", "bytes", "unknown", "interval_s", "last_status",
                                 "retry_after_s", "pace", "network", "rules_saved", "rules_from",
                                 "metadata_saved", "metadata_from") if k in cost}


def _check_allowance(sample, requests):
    if "remaining" in sample:
        require(requests > 0, "missing response for provider allowance")
        integer(sample["remaining"], 0, 10**18-1)
    if "reset_at" in sample:
        require("remaining" in sample, "missing provider allowance")
        seconds(sample["reset_at"])


def validate(db, attempt, cost):
    prior = db.execute("SELECT cost FROM network_finished WHERE attempt_id=?", (attempt,)).fetchone()
    if prior:
        require(prior[0] == wire(network_cost(cost)), "network changed after release")
    sample = cost.get("pace", {})
    require(isinstance(sample, dict) and sample.keys() <= {"count", "seconds", "rate", "robots", "complete", "remaining", "reset_at"},
            "invalid transfer feedback")
    _check_allowance(sample, cost["requests"])
    integer(sample.get("count", 0), 0, cost["requests"])
    for field in ("seconds", "rate", "robots"):
        seconds(sample.get(field, 0))
    require(type(sample.get("complete", False)) is bool, "invalid transfer completion")


def apply(db, provider, attempt, cost, now, *, elapsed=None, closed=False, wave=None):
    """Only the current owner may relax a clock. Late refusals can extend a hold."""
    state = db.execute("""SELECT f.*,p.active,p.interval,p.policy FROM providers p
        JOIN provider_feedback f USING(provider) WHERE provider=?""", (provider,)).fetchone()
    if not state:
        return False
    sample = cost.get("pace", {})
    require(isinstance(sample, dict) and sample.keys() <= {"count", "seconds", "rate", "robots", "complete", "remaining", "reset_at"},
            "invalid transfer feedback")
    _check_allowance(sample, cost["requests"])
    if "remaining" in sample:
        db.execute("""INSERT INTO provider_allowance VALUES(?,?,?,?)
            ON CONFLICT(provider) DO UPDATE SET
            remaining=CASE WHEN excluded.reset_at=provider_allowance.reset_at
                           THEN min(provider_allowance.remaining,excluded.remaining)
                           ELSE excluded.remaining END,
            reset_at=excluded.reset_at,
            updated=excluded.updated WHERE provider_allowance.updated<=excluded.updated""",
            (provider, sample["remaining"], sample.get("reset_at"), now))
    count = integer(sample.get("count", 0), 0, cost["requests"])
    span = seconds(sample.get("seconds", 0))
    rate = seconds(sample.get("rate", state["header_rate"]))
    robots = seconds(sample.get("robots", state["robots"]))
    wait = seconds(cost.get("retry_after_s", 0))
    status = cost.get("last_status", 0)
    if outlets.finish(db, provider, attempt, cost, now, closed=closed, elapsed=elapsed):
        return True
    bad = bool(wait or cost["unknown"] or status in (401, 403, 408, 425, 429) or status >= 500)
    good = (not bad and sample.get("complete") is True and 200 <= status < 300
            and count > 0 and span > 0)
    # Any live reservation can complete, regardless of grant order.
    # Keep new minimum rates until pre-existing requests have drained.
    if state["active"] != attempt:
        rate, robots = max(rate, state["header_rate"]), max(robots, state["robots"])
    # On an explicit final transport error the stream has unwound and the
    # socket is closed. We may still owe the full grant, but it no longer
    # occupies a live connection. A crash or an ambiguous journal is different.
    idle = closed and cost["unknown"]
    transient = (not cost["unknown"] and status in (500, 502, 504)) or (
        idle and status not in (401, 403, 408, 425, 429, 503) and status < 500)
    if wave is not None and wave.overlap:
        # Responses that were in flight before this incident cannot change
        # the new window. Their explicit floors and charges still apply.
        good = bad = False
    isolated = bad and not wait and transient and state["failures"] == 0
    if hasattr(wave, "pressure"):
        pressure = wave.pressure(transient, good, bad, wait)
        # Repeated, explicit pressure cuts the origin once. A closed
        # object-specific error alone is charged and retried independently.
        if pressure:
            bad, good, isolated = True, False, False
        elif bad and transient and not wait:
            bad, isolated = False, True
    occupied = parallel.finish(db, provider, attempt, now, good=good, bad=bad and not isolated,
                               uncertain=cost["unknown"] and not idle,
                               floor=max(state["interval"], rate, robots), wait=wait)
    if state["active"] != attempt and occupied is None:
        db.execute("""UPDATE providers SET next_epoch=max(next_epoch,?+?) WHERE provider=?""",
                   (now, max(wait, rate, robots), provider))
        db.execute("""UPDATE provider_feedback SET header_rate=max(header_rate,?),robots=max(robots,?)
                    WHERE provider=?""", (rate, robots, provider))
        return True
    delay, failures, duration = state["delay"], state["failures"], state["duration"]
    if good:
        delay = (delay + span/count) / 2
        failures = 0
        if elapsed and elapsed > 0:
            duration = (duration + elapsed)/2 if duration else elapsed
    else:
        rate, robots = max(rate, state["header_rate"]), max(robots, state["robots"])
        if bad:
            # Grow on repeated failures. Retry-After is independent of this
            # smoothing limit, which keeps a probe possible in the next lease.
            if occupied is None or (wave is None and not isolated):
                delay = max(delay, min(2*delay, 60))
            failures += 1
    if "pace" not in cost:
        rate = max(rate, seconds(cost.get("interval_s", 0)))
    db.execute("""UPDATE provider_feedback SET delay=?,header_rate=?,robots=?,observations=observations+?,
                  failures=?,duration=?,updated=? WHERE provider=?""",
               (delay, rate, robots, count, failures, duration, now, provider))
    if occupied is not None:
        recovery = 0
        if bad and not isolated:
            recovery = delay if wave is None else wave.hold(delay, duration, failures, wait)
        db.execute("""UPDATE providers SET next_epoch=max(next_epoch,?+max(interval,?,?,?,?)),
                   busy_until=? WHERE provider=?""", (now, recovery, rate, robots, wait,
                                                       occupied, provider))
        return True
    db.execute("""UPDATE providers SET next_epoch=max(next_epoch,?+max(interval,?,?,?,?)),
               busy_until=CASE WHEN ? THEN busy_until ELSE 0 END WHERE provider=?""",
               (now, delay, rate, robots, wait, cost["unknown"], provider))
    return True


def finish_network(db, row, cost, now, *, wave=None):
    """Verified transition to local work. Never refund any money before final reporting."""
    key = row["attempt_id"]
    require(isinstance(cost, dict) and cost == network_cost(cost) and cost.get("unknown") is False
            and "pace" in cost and not cost.get("retry_after_s")
            and integer(cost.get("last_status"), 200, 299), "invalid network completion")
    integer(cost["requests"], 1, row["requests_max"])
    integer(cost["bytes"], 0, row["bytes_max"])
    prior = db.execute("SELECT cost FROM network_finished WHERE attempt_id=?", (key,)).fetchone()
    if prior:
        require(prior[0] == wire(cost), "conflicting network completion")
        return
    require(apply(db, row["provider"], key, cost, now, elapsed=now-row["issued"], wave=wave),
            "unexpected network completion")
    db.execute("INSERT INTO network_finished VALUES(?,?,?)", (key, now, wire(cost)))


def complete(db, provider, row, cost, now, *, closed=False, wave=None):
    attempt = row["attempt_id"]
    prior = db.execute("SELECT cost FROM network_finished WHERE attempt_id=?", (attempt,)).fetchone()
    if prior:
        require(prior[0] == wire(network_cost(cost)), "network changed after release")
        return True
    return apply(db, provider, attempt, cost, now, elapsed=cost.get("elapsed_ms", 0)/1000, closed=closed, wave=wave)
