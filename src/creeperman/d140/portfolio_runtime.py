"""Manage the discovery queues on the existing Frontier, independently of A.

A direction names a recurring investigation. Only an authorized, verified
member of the existing inventory gets a higher claim priority. Read access
to an archive, a usable parser and a website witness are separate facts.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import time

from . import carriers, history, portfolio as p
from .common import database, decode, digest, fingerprint, integer, require

# An unmet dependency is visible in the queue; it never triggers a speculative HTTP request.
ACTIONS = {
    "A1": ("inventory", None),
    "A2": ("inventory", None),
    "A3": ("catalogue", None),
    "A4": ("publisher", None),
    "A5": ("publisher", None),
    "A6": ("inventory", None),
    "A7": ("review", "verified-snapshot-1999-or-2000"),
    "A8": ("catalogue", "public-dated-per-site-titles"),
    "B1": ("research", "public-original-host-and-observation"),
    "B2": ("research", "existing-corpus-rights"),
    "B3": ("research", None),
    "B4": ("research", "published-host-database"),
    "B5": ("research", "per-site-replayable-release"),
    "B6": ("research", "unaggregated-original-website-field"),
    "R": ("review", None),
    "C": ("control", None),
}


def directions():
    require(set(ACTIONS) == set(p.DIRECTIONS), "incomplete exploration registry")
    for rank, (action, dependency) in ACTIONS.items():
        spec = p.DIRECTIONS[rank]
        yield p.ticket(rank, spec[2], action, fingerprint([p.PLAN, rank, spec, action, dependency]),
                       dependency=dependency)


def _offers(db, queue, source, checksum, now):
    row = db.execute("SELECT value FROM identity WHERE name='legacy-queue'").fetchone()
    require(row and row[0] == checksum, "different source snapshot")
    pending = {r[0]: tuple(r[1:]) for r in db.execute("""SELECT job,kind,priority,available FROM carrier_scan
                 WHERE state='pending' AND attempt_id IS NULL""")}
    table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='portfolio_dispatch'").fetchone()
    if table:
        for (job,) in db.execute("SELECT job FROM portfolio_dispatch WHERE restored IS NULL"):
            pending.pop(job, None)
    for job, raw in queue.execute("SELECT id,task FROM source_jobs WHERE state='queued' ORDER BY id"):
        if job not in pending:
            continue
        kind, before, available = pending[job]
        locator = decode(raw).get("source_url")
        rank = p.classify(locator) if isinstance(locator, str) else None
        if not rank:
            continue
        try:
            task, tag = carriers.current(queue, source, job)
            require(task["format"] == kind and task["source_url"] == locator, "inventory mismatch")
            require(not task.get("operation_id") and kind in ("iso9660", "archive-zip"), "non-member route")
        except (ValueError, KeyError, TypeError):
            # Original status is unchanged. The normal scanner owns resolution.
            continue
        proof = fingerprint([p.PLAN, checksum, job, task["candidate_id"], locator, kind,
                             task["expected_bytes"], tag])
        ticket = p.ticket(rank, job, "inventory", proof)
        yield dict(id=digest(job), units=1, rank=rank, previous=integer(before), ticket=ticket,
                   sequence=int(max(0, (available or now)-now)*1000))


def plan(frontier, queue, source, checksum, *, now):
    """Inspect the immutable history without holding a write lock on the hot queue."""
    with database(frontier.path) as db:
        rows = list(_offers(db, queue, source, checksum, now))
        # Each offer opens one directory. A service-ms prior is used only
        # with explicit, comparable observations of all competing lanes.
        ordered = list(p.schedule(rows))
    top = max((row["previous"] for row in ordered), default=0)
    return [dict(job=v["id"], previous=v["previous"], priority=top+len(ordered)-i, ticket=v["ticket"])
            for i, v in enumerate(ordered)]


def _status(db):
    states = db.execute("""SELECT d.rank,c.state,count(*) FROM portfolio_dispatch u JOIN carrier_scan c USING(job)
                JOIN discovery_portfolio d ON u.ticket=d.id WHERE u.restored IS NULL
                GROUP BY d.rank,c.state ORDER BY d.rank,c.state""")
    coverage = {}
    for rank, state, n in states:
        coverage.setdefault(rank, {})[state] = n
    actions = {r[0]: dict(status=r[1], trial=r[2], needs=r[3], kind=r[4]) for r in db.execute("""
        SELECT rank,state,trial,dependency,action FROM discovery_portfolio WHERE scope=label ORDER BY rank""")}
    return dict(directions=actions, inventory=coverage)


def _record_costs(db, at):
    # Charge an inspected physical directory once, even as its member pages are consumed.
    # Never infer a website, an observation year or marginal credit from that inspection.
    rows = db.execute("""SELECT x.ticket,s.job,s.attempt_id,s.cost FROM portfolio_dispatch x
             JOIN carrier_scan s USING(job)
             WHERE s.state NOT IN ('pending','reserved') AND x.restored IS NULL AND s.cost IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM portfolio_receipt r WHERE r.ticket=x.ticket)""")
    done = 0
    for ticket, job, attempt, raw in rows.fetchall():
        cost = decode(raw)
        if cost.get("unknown") or any(k not in cost for k in ("requests", "bytes", "elapsed_ms")):
            continue
        done += p.record(db, ticket, dict(requests=cost["requests"], bytes=cost["bytes"],
            wall_ms=cost["elapsed_ms"], evidence=fingerprint([job, attempt, cost]),
            observed=0, novel=0, qualified=0, net=0, gain="0"), at)
    return done


def update(frontier, queue, source, checksum, *, mode, now=None, resuming=False):
    require(mode in ("preview", "activate", "report", "withdraw"), "invalid portfolio mode")
    now = time.time() if now is None else now
    templates = list(directions())
    pending = plan(frontier, queue, source, checksum, now=now) if mode in ("activate", "preview") else []
    out = dict(state=mode, at=now, plan=p.PLAN, discovery_only=True, digest=fingerprint([templates, pending]),
               candidates=dict(Counter(v["ticket"]["rank"] for v in pending)), assigned=0, withdrawn=0)
    if mode in ("preview", "report"):
        from . import material_routes
        out["material_routes"] = material_routes.coverage()
    if mode == "preview":
        return dict(out, directions={v["rank"]: v["dependency"] for v in templates})
    if mode == "activate":
        with database(frontier.path, schema=p.DDL):
            pass
    with database(frontier.path, write=mode != "report") as db:
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='discovery_portfolio'").fetchone()
        if not exists:
            return dict(out, directions={}, inventory={})
        if mode == "activate":
            if resuming:
                value = db.execute("SELECT value FROM identity WHERE name='discovery-plan'").fetchone()
                if not value or value[0] != p.PLAN:
                    return dict(out, skipped="withdrawn")
            else:
                db.execute("INSERT OR REPLACE INTO identity VALUES('discovery-plan',?)", (p.PLAN,))
            for template in templates:
                p.enqueue(db, template, now)
            out["assigned"] = len(p.assign(db, pending, now=now))
            out["costs"] = _record_costs(db, now)
        elif mode == "withdraw":
            db.execute("DELETE FROM identity WHERE name='discovery-plan' AND value=?", (p.PLAN,))
            jobs = [r[0] for r in db.execute("SELECT job FROM portfolio_dispatch WHERE restored IS NULL")]
            out["withdrawn"] = len(p.withdraw(db, jobs, now))
        out.update(_status(db))
    return out


def refresh(frontier, queue, source, checksum):
    """Carry activation across a restart, without changing an opted-out run."""
    with database(frontier.path) as db:
        enabled = db.execute("SELECT value FROM identity WHERE name='discovery-plan'").fetchone()
    if enabled and enabled[0] == p.PLAN:
        return update(frontier, queue, source, checksum, mode="activate", resuming=True)


def run(node, mode):
    require(node.role == "frontier" and node.kind == "recorded", "recorded Frontier required")
    frontier = node.frontier()
    require(frontier.require_history, "unbound history")
    directory = node.path(node.values["supply"]["history"])
    with history.inventory_databases(directory, kind=node.kind, cache=node.root/"verified-history") as (s, q, proof):
        return update(frontier, q, s, proof, mode=mode)


def main(argv=None):
    from .cli import Node
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("mode", choices=["preview", "activate", "withdraw", "report"])
    args = ap.parse_args(argv)
    print(json.dumps(run(Node(args.config), args.mode), sort_keys=True))


if __name__ == "__main__":
    main()
