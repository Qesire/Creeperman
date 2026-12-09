"""Six-year membership masks over the exact baseline and the current reviewed ledger.

Masks are an efficiency layer: bit 0 is 1996, bit 5 is 2001.  Every suppression
decision still derives from exact (hostname, year) membership; the central
coordinator rechecks current A before awarding.  A stale local snapshot only
changes which candidates are screened early, never the authoritative difference.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3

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


def accepted_masks(db, hostnames, *, synchronized=False) -> dict[str, int]:
    hosts = sorted(set(hostnames))
    masks = dict.fromkeys(hosts, 0)
    table = "a_sync_accepted" if synchronized else "discovery_seen"
    for start in range(0, len(hosts), 400):
        chunk = hosts[start:start + 400]
        rows = db.execute(f"SELECT hostname,year FROM {table} WHERE hostname IN ("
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
    """Count exact unique parser keys with a bounded in-memory working set."""

    def __init__(self, index=None, reviewed_db=None, *, max_keys=4096, synchronized=False):
        if max_keys < 1:
            raise ValueError("membership working set must be positive")
        self.index = index
        self.reviewed_db = reviewed_db
        self.synchronized = synchronized
        self.max_keys = max_keys
        self.keys = {}
        self.spill = None
        self.baseline_results = {}
        self.reviewed_snapshot = None

    def close(self):
        if self.spill is not None:
            self.spill.close()

    def _flush(self):
        if self.spill is None:
            self.spill = sqlite3.connect("")
            self.spill.execute("""CREATE TABLE keys(y INTEGER,h TEXT,n INTEGER,b INTEGER,
                                PRIMARY KEY(y,h)) WITHOUT ROWID""")
        self.spill.executemany("""INSERT INTO keys(y,h,n) VALUES(?,?,?)
            ON CONFLICT(y,h) DO UPDATE SET n=n+excluded.n""",
            ((y, h, n) for (y, h), n in self.keys.items()))
        self.keys.clear()

    def observe(self, hostname, year):
        if not isinstance(hostname, str) or not hostname:
            return
        key = (year if type(year) is int and year in YEARS else 0, hostname)
        self.keys[key] = self.keys.get(key, 0) + 1
        if len(self.keys) >= self.max_keys:
            self._flush()

    def cached_baseline(self, index, hostname, year):
        if self.index is not index:
            return None
        if self.spill is None:
            stored = self.baseline_results.get((year, hostname))
        else:
            row = self.spill.execute("SELECT b FROM keys WHERE y=? AND h=?", (year, hostname)).fetchone()
            stored = row[0] if row else None
        return bool(stored) if stored is not None else None

    def finalize(self, *, probe_undated=False):
        profile = {"schema": "source-membership-profile-v1", "unique_host_years": 0,
                   "duplicate_host_year_records": 0, "undated_unique_hosts": 0,
                   "overflow_records": 0, "keys_truncated": False,
                   "classified": self.index is not None or self.reviewed_db is not None}
        if self.reviewed_snapshot:
            profile["reviewed_snapshot"] = self.reviewed_snapshot
        counts = dict.fromkeys(("baseline_keys", "outside_baseline_keys", "accepted_keys", "outside_both_keys"), 0)
        if self.spill is None:
            batches = [sorted((y, h, n) for (y, h), n in self.keys.items())]
        else:
            self._flush()
            cursor = self.spill.execute("SELECT y,h,n FROM keys ORDER BY y,h")
            batches = iter(lambda: cursor.fetchmany(self.max_keys), [])
        full_undated = (probe_undated and self.index is not None and self.reviewed_db is not None
                        and set(self.index.years) == set(YEARS))
        if probe_undated:
            profile["undated_missing_mask_classified"] = full_undated
            if full_undated:
                profile.update(undated_fully_covered_hosts=0, undated_possible_host_years=0)
        for batch in batches:
            amasks = (accepted_masks(self.reviewed_db, (h for y, h, _ in batch if y or full_undated),
                                    synchronized=self.synchronized) if self.reviewed_db is not None else None)
            undated = baseline_masks(self.index, (h for y, h, _ in batch if y == 0)) if full_undated else {}
            results = []
            for y, h, n in batch:
                if y == 0:
                    profile["undated_unique_hosts"] += 1
                    if full_undated:
                        possible = missing_mask(undated[h], amasks[h])
                        profile["undated_fully_covered_hosts"] += int(not possible)
                        profile["undated_possible_host_years"] += possible.bit_count()
                    continue
                profile["unique_host_years"] += 1
                profile["duplicate_host_year_records"] += n - 1
                in_b = self.index.contains(y, h) if self.index is not None else None
                if in_b is not None:
                    results.append((in_b, y, h))
                if in_b:
                    counts["baseline_keys"] += 1
                    continue
                if in_b is False:
                    counts["outside_baseline_keys"] += 1
                if amasks is not None and amasks[h] & bit(y):
                    counts["accepted_keys"] += 1
                elif amasks is not None and in_b is False:
                    counts["outside_both_keys"] += 1
            if self.spill is None:
                self.baseline_results.update({(y, h): value for value, y, h in results})
            elif results:
                self.spill.executemany("UPDATE keys SET b=? WHERE y=? AND h=?", results)
        if profile["classified"]:
            profile.update(counts)
        return profile


def parser_membership(stack, config, cache):
    from .source_review import _context

    if config is None or cache is None:
        return None
    try:
        context = _context(config, cache)
    except (OSError, ValueError, KeyError, TypeError):
        return None
    db, snapshot = None, None
    path = Path(cache) / "reviewed-a.sqlite3"
    if context.binding and path.is_file():
        try:
            db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
            db.execute("BEGIN")
            snapshot = {key: json.loads(value) for key, value in db.execute("SELECT key,value FROM a_sync_meta")}
            if snapshot.get("authority") != context.binding["id"]:
                db.close()
                db = None
        except (OSError, ValueError, sqlite3.Error):
            if db is not None:
                db.close()
                db = None
    if db is not None:
        stack.callback(db.close)
    if context.index is None and db is None:
        return None
    screen = MembershipScreen(context.index, db, synchronized=db is not None)
    screen.reviewed_snapshot = snapshot if db is not None else None
    stack.callback(screen.close)
    return screen
