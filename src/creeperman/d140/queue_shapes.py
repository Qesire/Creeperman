"""Exclude impossible resource shapes before fetching a task description.

Counts and the pre-existing ready index change in the same transaction.
The count is only a necessary condition for a grant. Exact eligibility,
missing inputs, provider budgets and cached custodians still win.
"""
from __future__ import annotations

from .common import wire

_KEYS = "provider,version,network,format,owner,output,scratch,ram"
_COLUMNS = ("provider TEXT,version TEXT,network INTEGER,format TEXT,owner TEXT,"
            "output INTEGER,scratch INTEGER,ram INTEGER")
_GROUP = "SELECT " + _KEYS + ",count(*) FROM ready_shape GROUP BY " + _KEYS
_SELECT = """SELECT s.task,s.provider,s.version,s.network,s.format,coalesce(t.node,''),
              coalesce(t.output_max,-1),coalesce(t.scratch,-1),coalesce(w.bytes,-1)
             FROM published s CROSS JOIN tasks t ON t.task_id=s.task
             LEFT JOIN working_sets w ON w.task_id=s.task"""
_ADD = f"""INSERT INTO shape_counts VALUES({','.join('NEW.'+k for k in _KEYS.split(','))},1)
           ON CONFLICT DO UPDATE SET n=n+1;"""
_MATCH = " AND ".join(k+"=OLD."+k for k in _KEYS.split(","))
_SUB = f"""UPDATE shape_counts SET n=n-1 WHERE {_MATCH};
           DELETE FROM shape_counts WHERE {_MATCH} AND n=0;"""
DDL = f"""
CREATE TABLE IF NOT EXISTS ready_shape(task TEXT PRIMARY KEY,{_COLUMNS}) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shape_counts({_COLUMNS},n INTEGER NOT NULL,PRIMARY KEY({_KEYS})) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS published_due ON published(due);
CREATE TRIGGER IF NOT EXISTS shape_add AFTER INSERT ON ready_shape BEGIN {_ADD} END;
CREATE TRIGGER IF NOT EXISTS shape_sub AFTER DELETE ON ready_shape BEGIN {_SUB} END;
CREATE TRIGGER IF NOT EXISTS shape_size AFTER UPDATE ON ready_shape BEGIN {_SUB} {_ADD} END;
CREATE TRIGGER IF NOT EXISTS shape_publish AFTER INSERT ON published BEGIN
 INSERT INTO ready_shape {_SELECT} WHERE s.task=NEW.task;
END;
CREATE TRIGGER IF NOT EXISTS shape_retire AFTER DELETE ON published BEGIN
 DELETE FROM ready_shape WHERE task=OLD.task;
END;
CREATE TRIGGER IF NOT EXISTS shape_capacity AFTER UPDATE OF node,output_max,scratch ON tasks BEGIN
 UPDATE ready_shape SET owner=coalesce(NEW.node,''),output=coalesce(NEW.output_max,-1),scratch=coalesce(NEW.scratch,-1)
 WHERE task=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS shape_demand AFTER INSERT ON working_sets BEGIN
 UPDATE ready_shape SET ram=NEW.bytes WHERE task=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS shape_adjust AFTER UPDATE OF bytes ON working_sets BEGIN
 UPDATE ready_shape SET ram=NEW.bytes WHERE task=NEW.task_id AND ram!=NEW.bytes;
END;
CREATE TRIGGER IF NOT EXISTS shape_default AFTER DELETE ON working_sets BEGIN
 UPDATE ready_shape SET ram=-1 WHERE task=OLD.task_id;
END;
"""


def initialize(db):
    if db.execute("SELECT 1 FROM identity WHERE name='shape-counts-v1'").fetchone():
        return
    # Older control processes may still be publishing during schema installation.
    # Build against one consistent writer snapshot after every trigger exists.
    db.execute("DELETE FROM ready_shape")
    db.execute("DELETE FROM shape_counts")
    db.execute("INSERT INTO ready_shape " + _SELECT)
    db.execute("INSERT INTO identity VALUES('shape-counts-v1',?)", (wire({"schema": 1}),))


ROOM = """(owner=:node OR (owner='' AND NOT :dedicated))
          AND (CASE WHEN ram<0 THEN :fallback ELSE ram END)<=:memory
          AND output BETWEEN 0 AND :capacity AND output<=:volume
          AND (NOT :auxiliary OR (scratch BETWEEN 0 AND :scratch AND output<=:volume-scratch))"""
LANE = f"""EXISTS (SELECT 1 FROM shape_counts x WHERE x.provider=b.provider AND x.version=b.version
                  AND x.network=b.network AND {ROOM})"""


def fits(db, params, dedicated, *, network_only=False, auxiliary=False):
    """Return compatible (provider, version, network) tuples.

    A primary slot may reuse a held input, so scratch is not a necessary
    condition for it. An auxiliary slot can never borrow a cached body.
    A missing working-set estimate uses the caller's negotiated fallback.
    """
    args = dict(params, dedicated=int(dedicated), auxiliary=int(auxiliary), network_only=int(network_only))
    return set(map(tuple, db.execute(f"""SELECT DISTINCT provider,version,network FROM shape_counts
        WHERE version IN (SELECT value FROM json_each(:versions))
          AND provider NOT IN (SELECT value FROM json_each(:denied))
          AND (NOT :network_only OR network) AND {ROOM}""", args)))


def memory_blocked(db, node, versions, denied, *, dedicated, auxiliary, capacity,
                   volume, scratch, fallback, memory):
    """An empty stream can wait for a local completion instead of polling the origin.

    This hint is deliberately one-sided. Any fitting offer, including a held
    primary input, lets the ordinary grant and cooldown predicates decide.
    """
    params = dict(node=node, versions=wire(versions).decode(), denied=wire(sorted(denied)).decode(),
                  capacity=capacity, scratch=scratch, volume=volume, memory=memory, fallback=fallback)
    if fits(db, params, dedicated, auxiliary=auxiliary):
        return False
    params["memory"] = 2**63 - 1
    return bool(fits(db, params, dedicated, auxiliary=auxiliary))


def stock(db, params, now, *, rooms):
    """Exact counts on the common path. Use individual rows for exceptions."""
    if not rooms:
        return None
    if (db.execute("SELECT 1 FROM published WHERE due>? LIMIT 1", (now,)).fetchone()
            or db.execute("SELECT 1 FROM held_inputs WHERE until>? LIMIT 1", (now,)).fetchone()
            or db.execute("""SELECT 1 FROM missing_inputs m CROSS JOIN published s
                     ON s.task=m.task_id LIMIT 1""").fetchone()):
        return None
    return db.execute("""SELECT nullif(owner,''),NULL,version,output,scratch,max(0,ram),provider,n
        FROM shape_counts WHERE output>=0 AND scratch>=0 AND format IN (SELECT value FROM json_each(:formats))
        AND (:source IS NULL OR provider=:source) AND version IN (SELECT value FROM json_each(:versions))""", params)
