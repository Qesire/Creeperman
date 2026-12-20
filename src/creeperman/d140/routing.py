"""Deterministic bounded tie-breaking. This never authorizes a source or awards EED."""
from __future__ import annotations

from fractions import Fraction

from . import affinity, learning
from .common import decode, fingerprint, integer, require, wire

DDL = """
CREATE TABLE IF NOT EXISTS awaiting_review(task_id TEXT PRIMARY KEY REFERENCES tasks,arm TEXT);
CREATE INDEX IF NOT EXISTS waiting_by_arm ON awaiting_review(arm);
CREATE TABLE IF NOT EXISTS choices(
 seq INTEGER PRIMARY KEY, attempt_id TEXT UNIQUE REFERENCES attempts, incumbent TEXT,
 model TEXT REFERENCES model_history, mode TEXT, frame BLOB);
CREATE INDEX IF NOT EXISTS choices_by_policy ON choices(incumbent,seq);
CREATE TABLE IF NOT EXISTS policy_changes(
 seq INTEGER PRIMARY KEY, kind TEXT, proposal TEXT, reviewer TEXT,
 prior BLOB, rule BLOB, evidence BLOB, at REAL);
"""
BASIS = ("input_bytes", "requests", "network_bytes", "active_ms", "originals")
DEFAULT = {"basis": "input_bytes", "min_originals": 2, "explore_every": 5}


def validate(rule):
    require(isinstance(rule, dict) and set(rule) == set(DEFAULT) and rule["basis"] in BASIS,
            "expected a bounded dispatch rule")
    integer(rule["min_originals"], 2, 64)
    integer(rule["explore_every"], 2, 10)
    return rule


def version(rule):
    return fingerprint(["d140.dispatch.v1", validate(rule)])


def active(db):
    row = db.execute("SELECT seq,rule FROM policy_changes ORDER BY seq DESC LIMIT 1").fetchone()
    return (row[0], validate(decode(row[1]))) if row else (0, DEFAULT)


def choose(rule, frame):
    """Only recorded pre-dispatch features enter this function, including during replay."""
    pool, arms = frame["pool"], frame["arms"]
    if len(pool) == 1:
        return 0, "only"
    # Preserve progress before competing for fresh work.
    for i, (_, _, continuing) in enumerate(pool):
        if continuing:
            return i, "continue"
    period = rule["explore_every"]
    if frame["seq"] % (period * 2) == 0:
        return 0, "fifo"
    observations = [arms[key] for _, key, _ in pool]
    if frame["seq"] % period == 0:
        return min(range(len(pool)), key=lambda i: (
            observations[i]["originals"], observations[i]["awaiting"])), "explore"
    basis = rule["basis"]
    eligible = [i for i, arm in enumerate(observations) if arm["originals"] >= rule["min_originals"]
                and arm[basis] > 0 and arm["units"] > 0]
    if not eligible:
        if frame.get("network"):
            return affinity.tiebreak(frame["network"], list(range(len(pool)))), "affinity"
        return 0, "fifo"
    # Never add units with incomparable prices or estimate a missing denominator.
    def rank(i):
        arm = observations[i]
        return Fraction(arm["units"], arm[basis]), -arm["awaiting"]
    best = max(map(rank, eligible))
    return affinity.tiebreak(frame.get("network"), [i for i in eligible if rank(i)==best]), "yield"


def select(db, rows, model, *, node, capacity, scratch, volume, network=None):
    if not model:
        if network:
            for row in rows:
                if row["cursor"] > decode(row["description"])["scope"]["start"]:
                    return row, None
            return rows[affinity.tiebreak(network, list(range(len(rows))))], None
        return rows[0], None
    seq = db.execute("SELECT coalesce(max(seq),0)+1 FROM choices").fetchone()[0]
    revision, rule = active(db)
    pool, arms = [], {}
    for row in rows:
        task = decode(row["description"])
        key = learning.arm(task)
        pool.append([row["task_id"], key, row["cursor"] > task["scope"]["start"]])
        if key not in arms:
            stats = db.execute("SELECT * FROM arm_stats WHERE arm=?", (key,)).fetchone()
            values = {name: stats[name] if stats else 0 for name in (*BASIS, "units")}
            values["awaiting"] = db.execute("""SELECT count(*) FROM (
                SELECT 1 FROM awaiting_review WHERE arm=? LIMIT 64)""", (key,)).fetchone()[0]
            arms[key] = values
    frame = {"seq": seq, "revision": revision, "node": node, "priority": rows[0]["priority"],
             "outbox": capacity, "scratch": scratch, "volume": volume, "pool": pool, "arms": arms}
    if network:
        frame["network"] = network
    position, mode = choose(rule, frame)
    frame["selected"] = position
    return rows[position], (seq, version(rule), model, mode, wire(frame))


def paired(db, rows, model, *, enabled, network, **options):
    """Compare the same decision twice, using one immutable model frame and no extra learning turns."""
    original, incumbent = select(db, rows, model, **options)
    if not network:
        return original, incumbent, original, original
    if incumbent is None:
        candidate, change = select(db, rows, model, network=network, **options)
    else:
        seq, policy, version_id, _, saved = incumbent
        frame = decode(saved)
        revision, rule = active(db)
        require(policy == version(rule) and revision == frame["revision"], "policy changed within placement")
        frame["network"] = network
        position, mode = choose(rule, frame)
        frame["selected"] = position
        candidate = rows[position]
        change = seq, policy, version_id, mode, wire(frame)
    if enabled:
        return candidate, change, original, candidate
    return original, incumbent, original, candidate


def record(db, attempt, selection):
    if selection:
        seq, incumbent, model, mode, frame = selection
        db.execute("INSERT INTO choices VALUES(?,?,?,?,?,?)", (seq, attempt, incumbent, model, mode, frame))


def status(db):
    revision, rule = active(db)
    model = learning.head(db)
    return {"rule": rule, "incumbent": version(rule), "revision": revision,
            "model": decode(model["summary"]) if model else None,
            "awaiting_feedback": db.execute("SELECT count(*) FROM awaiting_review").fetchone()[0],
            "choices": dict(db.execute("SELECT mode,count(*) FROM choices GROUP BY mode"))}
