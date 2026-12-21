"""Bounded, replayable placement from measured network service, never an entitlement."""

from __future__ import annotations

from statistics import median

from . import registry
from .common import decode, fingerprint, integer, require

DDL = """
CREATE TABLE IF NOT EXISTS route_timing(
 node TEXT, provider TEXT, site TEXT, header_ns REAL NOT NULL, ns_per_byte REAL NOT NULL,
 samples INTEGER NOT NULL, updated REAL NOT NULL, PRIMARY KEY(provider,node,site));
CREATE TABLE IF NOT EXISTS route_shape(
 provider TEXT, kind TEXT, requests REAL, bytes REAL, extra REAL,
 samples INTEGER, PRIMARY KEY(provider,kind));
CREATE TABLE IF NOT EXISTS placements(
 attempt_id TEXT PRIMARY KEY REFERENCES attempts, node TEXT, provider TEXT, site TEXT,
 task_id TEXT, first_id TEXT, predicted_ns INTEGER, peer_ns INTEGER, displaced INTEGER,
 fallback INTEGER, issued REAL, measured_ns INTEGER);
CREATE INDEX IF NOT EXISTS placement_node ON placements(node,issued);
CREATE INDEX IF NOT EXISTS placement_time ON placements(issued);
CREATE TABLE IF NOT EXISTS placement_comparison(
 attempt_id TEXT PRIMARY KEY REFERENCES placements, mode TEXT NOT NULL,
 reference TEXT NOT NULL, proposed TEXT NOT NULL, kind TEXT NOT NULL, policy TEXT);
CREATE TABLE IF NOT EXISTS deferred_ties(
 task_id TEXT PRIMARY KEY REFERENCES tasks, bypasses INTEGER);
"""


def site(profile):
    return fingerprint([profile["cloud"], profile["region"], profile["zone"]])


def shape(task):
    return fingerprint([task["contract"], task["format"], task.get("action")])


def nominal(task):
    if task.get("contract") == "member-range-v1" or task.get("action") == "inspect":
        return None
    return task["input"]["bytes"]


def _location(db, frontier, node, now):
    return registry.lookup(frontier, db, node, now)[0]


def predictions(db, frontier, node, rows, now):
    """Compare each candidate against real alternatives on that provider. No geographic bonus."""
    if not (frontier.elastic.get("affinity") or frontier.elastic.get("observe_paths")) or len(rows) < 2:
        return None
    profile = _location(db, frontier, node, now)
    if not profile or any(not row["requests_max"] or row["reuse"] for row in rows):
        return None
    bypassed = db.execute(
        "SELECT bypasses FROM deferred_ties WHERE task_id=?", (rows[0]["task_id"],)
    ).fetchone()
    if bypassed and bypassed[0] >= frontier.decision_window - 1:
        return None
    # Only other live workers with a recent, compatible offer can serve as alternatives.
    # The caller is already eligible under the current request, not its preceding heartbeat.
    from .gate import online

    alternatives, rooms = online(frontier, db, now)
    profiles = {key: _location(db, frontier, key, now) for key in alternatives if key != node}
    profiles[node] = profile
    results, paths, types = [], {}, {}
    for row in rows:
        provider = row["provider"]
        if provider not in paths:
            paths[provider] = []
            for r in db.execute("SELECT * FROM route_timing WHERE provider=? ORDER BY node", (provider,)):
                peer = profiles.get(r["node"])
                if not peer or site(peer) != r["site"]:
                    continue
                if peer["region"] not in frontier.elastic.get("provider_regions", {}).get(
                    provider, [peer["region"]]
                ):
                    continue
                paths[provider].append(r)
        task = decode(row["description"])
        valid = [r for r in paths[provider] if task["format"] in profiles[r["node"]]["capabilities"]]
        own = next((r for r in valid if r["node"] == node), None)

        def capable(key):
            if key == node or task["format"] not in alternatives[key]:
                return False
            room = rooms[key]
            return (
                row["parser_version"] in room["versions"]
                and room["memory"] >= row["ram"]
                and room["capacity"] >= row["output_max"]
                and room["scratch"] >= row["scratch"]
                and room["volume"] >= row["output_max"] + row["scratch"]
            )

        peers = [r for r in valid if capable(r["node"])]
        if own is None or not peers or row["node"] is not None:
            return None
        key = provider, shape(task)
        if key not in types:
            types[key] = db.execute("SELECT * FROM route_shape WHERE provider=? AND kind=?", key).fetchone()
        form = types[key]
        if not form:
            return None
        requests = min(row["requests_max"], form["requests"])
        size = nominal(task)
        amount = min(row["bytes_max"], form["bytes"] if size is None else size + form["extra"])

        def estimate(r):
            return min(2**63 - 1, round(requests * r["header_ns"] + amount * r["ns_per_byte"]))

        results.append([estimate(own), int(median(estimate(r) for r in peers))])
    return results


def tiebreak(costs, pool):
    """Maximize the predicted time saved relative to this task's other observed paths."""
    if not costs or len(pool) < 2:
        return pool[0]
    return max(pool, key=lambda i: costs[i][1] - costs[i][0])


def record(db, node, profile, rows, row, attempt, costs, now, *, enabled, reference, proposed, policy):
    choice = next(i for i, r in enumerate(rows) if r["task_id"] == row["task_id"])
    own, other = costs[choice] if costs else (None, None)
    db.execute(
        "INSERT INTO placements VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL)",
        (
            attempt,
            node,
            row["provider"],
            site(profile),
            row["task_id"],
            rows[0]["task_id"],
            own,
            other,
            int(choice != 0),
            int(costs is None),
            now,
        ),
    )
    db.execute(
        "INSERT INTO placement_comparison VALUES(?,?,?,?,?,?)",
        (
            attempt,
            "active" if enabled else "observe",
            reference["task_id"],
            proposed["task_id"],
            shape(decode(row["description"])),
            policy,
        ),
    )
    db.execute("DELETE FROM deferred_ties WHERE task_id=?", (row["task_id"],))
    # Exploration, continuation or yield alone must not consume a network deferral.
    if (
        enabled
        and costs
        and reference["task_id"] != row["task_id"]
        and reference["task_id"] == rows[0]["task_id"]
    ):
        db.execute(
            """INSERT INTO deferred_ties VALUES(?,1) ON CONFLICT(task_id)
                    DO UPDATE SET bypasses=bypasses+1""",
            (rows[0]["task_id"],),
        )


def measurements(db, attempt, cost):
    """Bind timings to the paid grant before accepting custody."""
    value = cost.get("network")
    if value is None:
        return
    row = db.execute("SELECT * FROM placements WHERE attempt_id=?", (attempt["attempt_id"],)).fetchone()
    require(
        row and isinstance(value, dict) and set(value) == {"requests", "header_ns", "body_ns"},
        "unbound network measurements",
    )
    requests = integer(value["requests"], 0, cost["requests"])
    headers, body = integer(value["header_ns"]), integer(value["body_ns"])
    return row, requests, headers, body


def observe(db, attempt, task, cost, outcome, late, now):
    """The report winner updates its measured path once, after evidence and cost validation."""
    timings = measurements(db, attempt, cost)
    if not timings:
        return
    row, requests, headers, body = timings
    if (
        late
        or outcome not in ("complete", "partial")
        or cost["unknown"]
        or not cost["bytes"]
        or requests != cost["requests"]
        or not requests
        or not headers
        or not body
        or not 200 <= cost.get("last_status", 0) < 300
        or cost.get("retry_after_s")
    ):
        return
    if headers + body > (cost["elapsed_ms"] + 1) * 1_000_000:
        # A STOP can leave a fully sealed native packet without a final elapsed time.
        # Do not train on an incomplete timing or obstruct an otherwise valid delivery.
        return
    db.execute(
        "UPDATE placements SET measured_ns=? WHERE attempt_id=?", (integer(headers + body), row["attempt_id"])
    )
    db.execute(
        """INSERT INTO route_timing VALUES(?,?,?,?,?,1,?)
        ON CONFLICT(provider,node,site) DO UPDATE SET
        header_ns=(header_ns+excluded.header_ns)/2,
        ns_per_byte=(ns_per_byte+excluded.ns_per_byte)/2, samples=samples+1,updated=excluded.updated""",
        (row["node"], row["provider"], row["site"], headers / requests, body / cost["bytes"], now),
    )
    db.execute(
        """INSERT INTO route_shape VALUES(?,?,?,?,?,1) ON CONFLICT(provider,kind) DO UPDATE SET
        requests=(requests+excluded.requests)/2,bytes=(bytes+excluded.bytes)/2,
        extra=(extra+excluded.extra)/2,samples=samples+1""",
        (row["provider"], shape(task), requests, cost["bytes"], max(0, cost["bytes"] - (nominal(task) or 0))),
    )
