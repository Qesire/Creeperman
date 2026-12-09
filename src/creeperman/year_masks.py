"""Six-year membership masks over the exact baseline and the current reviewed ledger.

Masks are an efficiency layer: bit 0 is 1996, bit 5 is 2001.  Every suppression
decision still derives from exact (hostname, year) membership; the central
coordinator rechecks current A before awarding.  A stale local snapshot only
changes which candidates are screened early, never the authoritative difference.
"""
from __future__ import annotations

from .core import ALL, YEARS, bit


def missing_mask(baseline_mask: int, accepted_mask: int) -> int:
    return ALL & ~(baseline_mask | accepted_mask)


def years_of(mask: int) -> tuple[int, ...]:
    return tuple(year for year in YEARS if mask & bit(year))


def baseline_mask(index, hostname: str) -> int:
    mask = 0
    for year in index.years:
        if index.contains(year, hostname):
            mask |= bit(year)
    return mask


def baseline_masks(index, hostnames) -> dict[str, int]:
    """Batch probes ordered per year so the sparse index reuses active pages."""
    hosts = sorted(set(hostnames))
    masks = dict.fromkeys(hosts, 0)
    for year in index.years:
        flag = bit(year)
        for hostname in hosts:
            if index.contains(year, hostname):
                masks[hostname] |= flag
    return masks


def accepted_mask(db, hostname: str) -> int:
    mask = 0
    for (year,) in db.execute("SELECT year FROM discovery_seen WHERE hostname=?", (hostname,)):
        mask |= bit(year)
    return mask


def accepted_masks(db, hostnames) -> dict[str, int]:
    hosts = sorted(set(hostnames))
    masks = dict.fromkeys(hosts, 0)
    for start in range(0, len(hosts), 400):
        chunk = hosts[start:start + 400]
        rows = db.execute("SELECT hostname,year FROM discovery_seen WHERE hostname IN ("
                          + ",".join("?" for _ in chunk) + ")", chunk)
        for hostname, year in rows:
            masks[hostname] |= bit(year)
    return masks


def accepted_revision(db) -> int:
    row = db.execute("SELECT value FROM discovery_policy_meta WHERE key='reviewed_revision'").fetchone()
    return int(row[0]) if row else 0


def batch_membership(db, index, keys):
    """Exact B/A membership for (hostname, year) pairs, grouped for index locality.

    Yields ``(hostname, year, in_baseline, in_accepted)`` in input order.  When
    ``index`` is None only the accepted ledger is consulted and baseline
    membership is reported as None (unknown, never assumed absent).
    """
    keys = list(keys)
    hosts = sorted({h for h, _ in keys})
    amasks = accepted_masks(db, hosts)
    bmasks = baseline_masks(index, hosts) if index is not None else None
    for hostname, year in keys:
        flag = bit(year)
        in_a = bool(amasks[hostname] & flag)
        in_b = None if bmasks is None else bool(bmasks[hostname] & flag)
        yield hostname, year, in_b, in_a


class MembershipScreen:
    """Optional parse-time classification sidecar; never suppresses observations.

    The parser result bytes stay complete and deterministic.  This screen only
    accumulates unique keys and, when exact indexes are supplied, their B/A
    disposition for early funnel statistics and retained-witness decisions.
    """

    def __init__(self, index=None, reviewed_db=None, *, max_keys=200000):
        self.index = index
        self.reviewed_db = reviewed_db
        self.max_keys = max_keys
        self.keys: dict[tuple[str, int], int] = {}
        self.undated_hosts: dict[str, int] = {}
        self.overflow = 0

    def observe(self, hostname, year):
        if not isinstance(hostname, str) or not hostname:
            return
        if type(year) is int and year in YEARS:
            key = (hostname, year)
            if key in self.keys:
                self.keys[key] += 1
            elif len(self.keys) < self.max_keys:
                self.keys[key] = 1
            else:
                # Bounded working set: a huge original keeps counting records
                # without retaining every unique key in memory.
                self.overflow += 1
        elif len(self.undated_hosts) < self.max_keys:
            self.undated_hosts[hostname] = self.undated_hosts.get(hostname, 0) + 1
        else:
            self.overflow += 1

    def finalize(self) -> dict:
        profile = {"schema": "source-membership-profile-v1",
                   "unique_host_years": len(self.keys),
                   "duplicate_host_year_records": sum(self.keys.values()) - len(self.keys),
                   "undated_unique_hosts": len(self.undated_hosts),
                   "overflow_records": self.overflow, "keys_truncated": self.overflow > 0,
                   "classified": self.index is not None or self.reviewed_db is not None}
        if not profile["classified"]:
            return profile
        hosts = sorted({h for h, _ in self.keys})
        bmasks = baseline_masks(self.index, hosts) if self.index is not None else None
        amasks = accepted_masks(self.reviewed_db, hosts) if self.reviewed_db is not None else None
        counts = {"baseline_keys": 0, "outside_baseline_keys": 0, "accepted_keys": 0, "outside_both_keys": 0}
        for (hostname, year) in self.keys:
            flag = bit(year)
            in_b = None if bmasks is None else bool(bmasks[hostname] & flag)
            if in_b:
                counts["baseline_keys"] += 1
                continue
            if in_b is False:
                counts["outside_baseline_keys"] += 1
            if amasks is not None:
                if amasks[hostname] & flag:
                    counts["accepted_keys"] += 1
                elif in_b is False:
                    counts["outside_both_keys"] += 1
        profile.update(counts)
        return profile