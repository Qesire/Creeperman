"""Catalog intent and bounded aggregate counters, separate from source yield.

Intent describes why a catalog operation was discovered, not whether it has a
date, qualifies as evidence or will yield EED. Unknown provenance stays unknown.
Request admission is evaluated separately by catalog_relevance; an intent label
does not authorize a citation traversal or an original acquisition.
"""
from collections import defaultdict
import time


RANK = {"bibliographic": 0, "unknown": 1, "source_search": 2,
        "source_relation": 3, "source_locator": 4}
TRANSPARENT = {"DOI registration agency response", "observed DOI agency route",
               "repaired DOI agency route", "retry after provider cooldown",
               "observed Zenodo Location redirect", "retained Zenodo Location redirect"}
DDL = """
CREATE TABLE IF NOT EXISTS catalog_task_intents(
 task_id TEXT PRIMARY KEY,intent TEXT NOT NULL,rank INTEGER NOT NULL,basis TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS catalog_flow_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS catalog_flow_totals(
 provider TEXT NOT NULL,action TEXT NOT NULL,intent TEXT NOT NULL,
 completed_requests INTEGER NOT NULL,parsed_responses INTEGER NOT NULL,
 source_candidates INTEGER NOT NULL,observation_records INTEGER NOT NULL,
 received_bytes INTEGER NOT NULL,active_seconds REAL NOT NULL,
 first_started_epoch REAL NOT NULL,last_finished_epoch REAL NOT NULL,
 PRIMARY KEY(provider,action,intent));
"""


def edge_intent(action, relation, parent_intent=None):
    if action == "search":
        return "source_search"
    if relation in TRANSPARENT:
        return parent_intent
    lower = relation.lower()
    if lower == "crossref reference" or any(lower.startswith(prefix) for prefix in (
            "crossref relation references", "crossref relation is-referenced-by",
            "datacite relation references", "datacite relation isreferencedby",
            "datacite relation cites", "datacite relation iscitedby",
            "zenodo relation cites", "zenodo relation iscitedby")):
        return "bibliographic"
    if relation == "configured public seed" or lower.startswith((
            "document link at ", "observed source parser link at record ",
            "ia search item identifier", "zenodo search record", "datacite landing url")):
        return "source_locator"
    if lower in ("crossref search doi", "datacite search doi"):
        return "source_search"
    if any(lower.startswith(prefix) for prefix in ("crossref relation ", "datacite relation ", "zenodo relation ")):
        # A registry's explicit relation is a lookup route. This does not claim
        # that either endpoint is a downloadable source or historical evidence.
        return "source_relation"
    return "unknown"


def register(db, task_id, action, parent, relation):
    prior = db.execute("SELECT intent FROM catalog_task_intents WHERE task_id=?", (parent,)).fetchone()
    intent = edge_intent(action, relation, prior[0] if prior else None) or "unknown"
    db.execute("""INSERT INTO catalog_task_intents VALUES(?,?,?,?) ON CONFLICT(task_id)
        DO UPDATE SET intent=excluded.intent,rank=excluded.rank,basis=excluded.basis
        WHERE excluded.rank>catalog_task_intents.rank""", (task_id, intent, RANK[intent], relation))


def initialize(db):
    """One retained-edge migration; no payload scan on subsequent startups."""
    if db.execute("SELECT 1 FROM catalog_flow_meta WHERE key='intents-v1'").fetchone():
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM catalog_flow_meta WHERE key='intents-v1'").fetchone():
            return
        tasks = {row[0]: row[1] for row in db.execute("SELECT id,action FROM tasks")}
        intents, basis, children = {}, {}, defaultdict(list)
        for task_id, action in tasks.items():
            if action == "search":
                intents[task_id], basis[task_id] = "source_search", "retained search operation"
        for parent, child, relation in db.execute("SELECT parent,child,relation FROM edges"):
            if child not in tasks:
                continue
            if relation in TRANSPARENT:
                children[parent].append((child, relation))
                continue
            intent = edge_intent(tasks[child], relation)
            if child not in intents or RANK[intent] > RANK[intents[child]]:
                intents[child], basis[child] = intent, relation
        # Propagate only known transparent routes. A family name, DOI prefix or
        # absent title is never used to invent a bibliographic/source lineage.
        pending = list(intents)
        while pending:
            parent = pending.pop()
            for child, relation in children.get(parent, ()):
                intent = intents[parent]
                if child not in intents or RANK[intent] > RANK[intents[child]]:
                    intents[child], basis[child] = intent, relation
                    pending.append(child)
        db.executemany("INSERT OR REPLACE INTO catalog_task_intents VALUES(?,?,?,?)", (
            (task_id, intents.get(task_id, "unknown"), RANK[intents.get(task_id, "unknown")],
             basis.get(task_id, "retained operation without known source lineage")) for task_id in tasks))
        stamp = str(time.time())
        db.execute("INSERT INTO catalog_flow_meta VALUES('intents-v1',?)", (stamp,))
        db.execute("INSERT OR IGNORE INTO catalog_flow_meta VALUES('observed_since_epoch',?)", (stamp,))


def record_result(db, row, *, parsed, candidates, observations, received_bytes,
                  active_seconds, started_epoch, finished_epoch):
    # A newly observed independent witness may promote the queued identity
    # while HTTP is running. Attribute its cost to the admission decision.
    intent = row["catalog_intent"] if "catalog_intent" in row.keys() else "unknown"
    db.execute("""INSERT INTO catalog_flow_totals VALUES(?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(provider,action,intent) DO UPDATE SET
        completed_requests=completed_requests+excluded.completed_requests,
        parsed_responses=parsed_responses+excluded.parsed_responses,
        source_candidates=source_candidates+excluded.source_candidates,
        observation_records=observation_records+excluded.observation_records,
        received_bytes=received_bytes+excluded.received_bytes,
        active_seconds=active_seconds+excluded.active_seconds,
        first_started_epoch=min(first_started_epoch,excluded.first_started_epoch),
        last_finished_epoch=max(last_finished_epoch,excluded.last_finished_epoch)""",
        (row["provider"], row["action"], intent, 1, int(parsed), candidates, observations,
         received_bytes, active_seconds, started_epoch, finished_epoch))
    if candidates:
        db.execute("""INSERT INTO catalog_flow_meta VALUES('last_source_candidate_epoch',?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            WHERE cast(excluded.value AS REAL)>cast(value AS REAL)""", (str(finished_epoch),))


def progress_snapshot(db):
    """Read fixed-dimension counters, never the historical observation graph."""
    total = db.execute("SELECT coalesce(sum(source_candidates),0) FROM catalog_flow_totals").fetchone()[0]
    latest = db.execute("SELECT value FROM catalog_flow_meta WHERE key='last_source_candidate_epoch'").fetchone()
    return {"source_candidates": total, "last_source_candidate_epoch": float(latest[0]) if latest else None,
            "scope": "new catalog candidates; original readiness and EED are not measured here"}


def snapshot(db):
    stamp = db.execute("SELECT value FROM catalog_flow_meta WHERE key='observed_since_epoch'").fetchone()
    return {"observed_since_epoch": float(stamp[0]) if stamp else None,
            "scope": "completed catalog HTTP; source_candidates includes non-file candidates; no EED attribution",
            "timing": "active_seconds is summed task effort, not concurrent wall time",
            "by_provider_action_intent": [dict(row) for row in db.execute(
                "SELECT * FROM catalog_flow_totals ORDER BY provider,action,intent")]}
