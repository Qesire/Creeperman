"""A working set of runnable source strata, separate from the immutable task log.

Only one row per actual subgroup and capability is ordered. Repricing a popular
series is one UPDATE. No task body, publication receipt, original priority,
request allowance or measured evidence is changed by this index.
"""
from __future__ import annotations

from collections import Counter
from math import log1p

from . import source_tree, portfolio
from .common import decode, fingerprint, wire, require

# Use an occasional successful non-reuse grant to rotate across live strata.
# Idle checks, repeated RPCs and failed reservations consume no turns.
EXPLORE_EVERY = 8
# Short-lived nodes may all leave before their first local turn.
FLEET_EXPLORE_EVERY = 2 * EXPLORE_EVERY
RECENT_SCREENED = 8

DDL = """
CREATE TABLE IF NOT EXISTS edition_live(task TEXT PRIMARY KEY, series TEXT) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS edition_live_by_series ON edition_live(series);
CREATE TRIGGER IF NOT EXISTS edition_indexed AFTER INSERT ON tasks
 WHEN NEW.state IN ('READY','LEASED') AND json_extract(NEW.description,'$.format')='periodical' BEGIN
 INSERT OR REPLACE INTO edition_live VALUES(NEW.task_id,json_extract(NEW.description,'$.edition.series'));
END;
CREATE TRIGGER IF NOT EXISTS edition_relisted AFTER UPDATE OF state,description ON tasks
 WHEN (OLD.state IN ('READY','LEASED'))<>(NEW.state IN ('READY','LEASED')) OR OLD.description IS NOT NEW.description
 BEGIN
 DELETE FROM edition_live WHERE task=OLD.task_id;
 INSERT INTO edition_live SELECT NEW.task_id,json_extract(NEW.description,'$.edition.series')
    WHERE NEW.state IN ('READY','LEASED') AND json_extract(NEW.description,'$.format')='periodical';
END;
CREATE TRIGGER IF NOT EXISTS edition_removed AFTER DELETE ON tasks BEGIN
 DELETE FROM edition_live WHERE task=OLD.task_id;
END;
CREATE TABLE IF NOT EXISTS source_policy(
 id INTEGER PRIMARY KEY CHECK (id=1), mode TEXT NOT NULL CHECK (mode IN ('off','learn','rank')),
 revision TEXT NOT NULL, updated REAL);
INSERT OR IGNORE INTO source_policy VALUES(1,'off','potential-v1',0);
CREATE TABLE IF NOT EXISTS source_arms(
 id TEXT PRIMARY KEY, leaf TEXT, tags BLOB, provider TEXT, shape TEXT, version TEXT, network INTEGER,
 strength INTEGER, reason TEXT, evidence BLOB, updated REAL, sent INTEGER NOT NULL DEFAULT 0,
 waiting INTEGER NOT NULL DEFAULT 0, working INTEGER NOT NULL DEFAULT 0,
 CHECK (waiting>=0 AND working>=0)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_best ON source_arms(
 provider,shape,version,network,strength DESC,sent,id) WHERE waiting>0;
CREATE TABLE IF NOT EXISTS source_rotation(
 seq INTEGER PRIMARY KEY,arm TEXT UNIQUE REFERENCES source_arms(id) ON DELETE CASCADE,
 provider TEXT,shape TEXT,version TEXT,network INTEGER);
CREATE INDEX IF NOT EXISTS rotation_lane ON source_rotation(provider,shape,version,network,seq);
CREATE TABLE IF NOT EXISTS source_turns(node TEXT PRIMARY KEY,grants INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_streak(
 id INTEGER PRIMARY KEY CHECK (id=1), regular INTEGER NOT NULL CHECK (regular>=0));
INSERT OR IGNORE INTO source_streak VALUES(1,0);
CREATE TRIGGER IF NOT EXISTS source_requeue AFTER UPDATE OF waiting,sent ON source_arms
 WHEN (NEW.waiting=0)<>(OLD.waiting=0) OR NEW.sent<>OLD.sent BEGIN
 DELETE FROM source_rotation WHERE arm=NEW.id;
 INSERT INTO source_rotation(arm,provider,shape,version,network)
 SELECT NEW.id,NEW.provider,NEW.shape,NEW.version,NEW.network WHERE NEW.waiting>0;
END;
CREATE TABLE IF NOT EXISTS source_slots(
 task TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
 arm TEXT NOT NULL REFERENCES source_arms(id), state TEXT, priority INTEGER, due REAL, created REAL, seq INTEGER
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_order ON source_slots(
 arm,state,priority DESC,due,created,seq);
CREATE TRIGGER IF NOT EXISTS source_slot_in AFTER INSERT ON source_slots BEGIN
 UPDATE source_arms SET waiting=waiting+(NEW.state='READY'),working=working+(NEW.state='LEASED')
     WHERE id=NEW.arm;
END;
CREATE TRIGGER IF NOT EXISTS source_slot_change AFTER UPDATE OF state ON source_slots
 WHEN OLD.state<>NEW.state BEGIN
 UPDATE source_arms SET waiting=waiting+(NEW.state='READY')-(OLD.state='READY'),
    working=working+(NEW.state='LEASED')-(OLD.state='LEASED'),sent=sent+(NEW.state='LEASED') WHERE id=NEW.arm;
END;
CREATE TRIGGER IF NOT EXISTS source_slot_out AFTER DELETE ON source_slots BEGIN
 UPDATE source_arms SET waiting=waiting-(OLD.state='READY'),working=working-(OLD.state='LEASED')
     WHERE id=OLD.arm;
 DELETE FROM source_arms WHERE id=OLD.arm AND waiting=0 AND working=0
     AND NOT EXISTS(SELECT 1 FROM source_slots WHERE arm=OLD.arm);
END;
CREATE TRIGGER IF NOT EXISTS source_slot_published AFTER UPDATE OF state,priority,not_before,enqueued ON tasks
 WHEN NEW.state IN ('READY','LEASED','DEFERRED') BEGIN
 UPDATE source_slots SET state=NEW.state, priority=NEW.priority,due=NEW.not_before,created=NEW.enqueued
     WHERE task=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS source_slot_retired AFTER UPDATE OF state ON tasks
 WHEN NEW.state NOT IN ('READY','LEASED','DEFERRED') BEGIN
 DELETE FROM source_slots WHERE task=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS source_slot_replaced AFTER UPDATE OF description,provider,parser_version,requests_max ON tasks
 WHEN OLD.description IS NOT NEW.description OR OLD.provider<>NEW.provider OR OLD.parser_version<>NEW.parser_version
     OR (OLD.requests_max>0)<>(NEW.requests_max>0) BEGIN
 DELETE FROM source_slots WHERE task=NEW.task_id;
END;
"""

# Relative *exploration* weights only. Empirical EED and costs are reported
# separately. Unknown outcomes, hot cache and unresolved dates are distinct.
_RANK = {rank: (9-i if rank.startswith("A") else 1)
         for i, rank in enumerate(portfolio.DIRECTIONS)}
_ROLE = {"directory": 5., "archive-index": 5., "software-index": 4., "index": 3.,
         "ocr": 1., "reference": 1., "member": .9, "software-text": 1., "metadata": .8}


def rating(leaf, facts, parent=None, service=None):
    """Dimensionless order score. Never label exploratory value as EED.

    Subgroups borrow at most four equivalent samples of series history. A
    well-covered zero-yield family thus cannot reset its score with each page.
    Unknown publication, lead and award outcomes have separate counters.
    """
    f, p = Counter(facts or {}), Counter(parent or {})
    cost = max(0., f["seconds"])
    total = max(f["attempts"], f["complete"]+f["failed"])
    parent_n = max(p["attempts"], p["complete"]+p["failed"])
    prior = min(4, parent_n) / max(1, parent_n)
    den = total+prior*parent_n
    def mixed(key):
        return max(0, f[key])+prior*max(0, p[key])
    # Terms share a common service unit. Do not treat denied or held work
    # as an original download, and never promote raw mentions or y=null.
    spent = cost+prior*p["seconds"]+mixed("requests")*.2+mixed("bytes")/1048576
    average = max(.1, (spent+1)/(den+1))
    evidence = mixed("eed_units")/10000
    outside = mixed("leads")
    urls = mixed("explicit")
    confirmed = mixed("net")
    progress = mixed("followed")
    reliability = (mixed("complete")+1)/(den+1)
    explore = (1+_RANK[leaf.rank]/8)*_ROLE[leaf.role]
    if leaf.rank.startswith("B"):
        explore *= .75
    if service:
        shares = {k:portfolio.SHARES.get(k, 1) for k in service}
        if leaf.lane in shares:
            relative = (sum(service.values())+1)*shares[leaf.lane]/sum(shares.values())
            explore *= max(.5, min(2., ((relative+1)/(service[leaf.lane]+1))**.5))
    # A benefit is either credited, independently dated and B-external, or
    # a yet-unverified lead. The ranking distinguishes these even if reported
    # together. A failed lookup shrinks lead utility, not earned value.
    lead = (log1p(outside)+2*log1p(urls))*(1+confirmed)/(1+max(progress, confirmed))
    # Dampen the volume of one unusually dense report, not the number
    # of reports. A stable rate of dated B-outer observations should not
    # fall as log(n)/n just because that source has been sampled more.
    screened = mixed("screened")
    rate = mixed("dated_novel") / screened if screened else 0.
    if f["recent_screened"] == RECENT_SCREENED and f["screened"] > RECENT_SCREENED:
        # The previous pooled estimate contributes one pseudo-observation.
        # Keep the 24 h sample size, costs and actual published EED intact.
        rate = (f["recent_dated_novel"] + rate) / (RECENT_SCREENED + 1)
    qualified = screened * log1p(rate)
    # Trusted mentions buy exploration, without double-counting accepted EED.
    trust = log1p(mixed("trusted")) + log1p(mixed("trusted_units")/10000)
    signal = 80*evidence+2*trust+lead
    # Keep the established prior for unknown cost. Once screened, scale
    # the observed rate by measured service cost, not a pseudo-download.
    measured = max(.1, spent/den) if den and screened else average
    merit = ((explore+signal)/average**.65 + 3*qualified/measured**.65)*reliability/(1+den)
    reason = ("credited" if f["eed_units"] else "dated" if f["dated_novel"] else
              "trusted" if f["trusted"] else "explicit" if f["explicit"] else "leads" if f["leads"] else
              "faults" if f["failed"]>f["complete"] else
              "awaiting" if f["pending"] else "low_return" if total else
              "related" if parent_n else "explore")
    return max(1, round(100000*merit)), reason


def initialize(db):
    # An existing ranked Frontier already has active arms. Seed one ticket
    # per waiting arm once, in deterministic order, not one per task.
    if db.execute("SELECT 1 FROM identity WHERE name='source-rotation-v1'").fetchone():
        return
    db.execute("""INSERT OR IGNORE INTO source_rotation(arm,provider,shape,version,network)
                  SELECT id,provider,shape,version,network FROM source_arms
                  WHERE waiting>0 ORDER BY sent,id""")
    db.execute("INSERT INTO identity VALUES('source-rotation-v1',?)", (wire({"schema": 1}),))


def granted(db, node):
    changed = db.execute("""INSERT INTO source_turns(node,grants)
        SELECT ?,1 FROM source_policy WHERE id=1 AND mode='rank'
        ON CONFLICT(node) DO UPDATE SET grants=grants+1""", (node,))
    if changed.rowcount:
        # Both clocks advance in the grant's savepoint. A local probe also
        # satisfies the fleet bound, including when both are due together.
        db.execute("""UPDATE source_streak SET regular=CASE
            WHEN regular+1>=? OR (SELECT grants FROM source_turns WHERE node=?) % ?=0
            THEN 0 ELSE regular+1 END WHERE id=1""", (FLEET_EXPLORE_EVERY, node, EXPLORE_EVERY))


def enabled(db):
    row = db.execute("SELECT mode FROM source_policy WHERE id=1").fetchone()
    return row[0] if row else "off"


def activate(db, mode, now):
    require(mode in ("off","learn","rank"), "unknown source potential mode")
    db.execute("UPDATE source_policy SET mode=?,updated=? WHERE id=1 AND revision=?",
               (mode, now, source_tree.VERSION))
    require(enabled(db) == mode, "source policy revision mismatch")


def _arm_values(leaf, signature):
    """Pure initial values. Existing arms retain their live prices and counters."""
    key = leaf.key
    arm = fingerprint([key, *signature])
    initial, reason = rating(leaf, {})
    return arm, key, wire(leaf.public()), *signature, initial, reason, wire({})


def _place(db, task_id, values):
    arm = values[0]
    db.execute("""INSERT OR IGNORE INTO source_arms
       (id,leaf,tags,provider,shape,version,network,strength,reason,evidence,updated)
       VALUES(?,?,?,?,?,?,?,?,?,?,0)""", values)
    db.execute("""INSERT INTO source_slots SELECT task_id,?,state,priority,not_before,enqueued,rowid
                   FROM tasks WHERE task_id=? AND state IN ('READY','LEASED','DEFERRED')
                   ON CONFLICT(task) DO NOTHING""",(arm,task_id))
    if not db.execute("SELECT 1 FROM source_slots WHERE task=? AND arm=?", (task_id,arm)).fetchone():
        db.execute("""DELETE FROM source_arms WHERE id=? AND NOT EXISTS
                       (SELECT 1 FROM source_slots WHERE arm=?)""", (arm,arm))
        return False
    return True


def _tag(db, row, leaf):
    signature = (row["provider"], row["shape"], row["version"], row["network"])
    return _place(db, row["task"], _arm_values(leaf, signature))


def register(db, task):
    row = db.execute("SELECT * FROM published WHERE task=?", (task["task_id"],)).fetchone()
    if row:
        _tag(db, row, source_tree.classify(task))


def unindexed(db, limit):
    """Classify outside the writer, then recheck the immutable task and lane."""
    for row in db.execute("""SELECT p.*,t.description FROM (SELECT p.* FROM published p
            WHERE NOT EXISTS(SELECT 1 FROM source_slots m WHERE m.task=p.task) LIMIT ?) p
            CROSS JOIN tasks t ON t.task_id=p.task""", (limit,)):
        yield dict(row), source_tree.classify(decode(row["description"]))


def prepare_slot(row, leaf):
    signature = (row["provider"], row["shape"], row["version"], row["network"])
    return row["task"], row["description"], _arm_values(leaf, signature), row.get("old_arm")


def install_slots(db, slots):
    applied = 0
    for task, body, values, old_arm in slots:
        fresh = db.execute("""SELECT p.provider,p.shape,p.version,p.network
            FROM published p JOIN tasks t ON t.task_id=p.task
            WHERE p.task=? AND t.description=?""", (task,body)).fetchone()
        if fresh and tuple(fresh) == values[3:7]:
            if old_arm is not None:
                # Replace only the exact stale READY classification observed
                # earlier. Never change an in-flight grant or its attempt.
                moved = db.execute("""DELETE FROM source_slots WHERE task=? AND arm=?
                                      AND state='READY'""", (task, old_arm))
                if not moved.rowcount:
                    continue
            applied += _place(db, task, values)
    return applied


def install(db, rows):
    return install_slots(db, (prepare_slot(row, leaf) for row, leaf in rows))


def claim(db, params, lanes, eligibility, joins):
    """Select the highest score or the next fair turn across compatible lanes.

    An already-paid input keeps precedence at the caller. Idle domains do not
    become HTTP grants, and a cooling lane cannot block a different provider.
    """
    grants, regular = db.execute("""SELECT coalesce((SELECT grants FROM source_turns WHERE node=?),0),
        regular FROM source_streak WHERE id=1""", (params["node"],)).fetchone()
    explore = (grants+1) % EXPLORE_EVERY == 0 or regular+1 >= FLEET_EXPLORE_EVERY
    if explore:
        # Rotate the oldest still-eligible arm, even within a provider and
        # contract. A newly arriving arm cannot jump ahead of a waiting one.
        columns = "-a.seq,0,a.arm"
        source = "source_rotation a INDEXED BY rotation_lane"
        key, ready, order = "a.arm", "", "a.seq"
    else:
        columns = "a.strength,a.sent,a.id"
        source = "source_arms a INDEXED BY source_best"
        key, ready, order = "a.id", "AND a.waiting>0", "a.strength DESC,a.sent,a.id"
    # Avoid filling this worker's slots with a straggling origin. Only
    # outstanding network grants count, so parsing, receipt delays and
    # activity on other nodes cannot trip this temporary preference.
    # Exploration still rotates. If no alternative actually fits, the
    # slow arm stays eligible at its original score.
    slow = set()
    if not explore and len({p for p, _, _, net in lanes if net}) > 1:
        slow = {r[0] for r in db.execute("""SELECT g.provider FROM attempts a
            CROSS JOIN origin_grants g ON g.attempt=a.attempt_id
            CROSS JOIN provider_feedback f ON f.provider=g.provider
            WHERE a.node_id=:node AND a.reported IS NULL AND a.expires>:now AND g.deadline>:now
            AND f.duration>0 AND a.issued+2*f.duration<:now""", params)}
    winner = None
    for provider, shape, version, network in lanes:
        params.update(provider=provider, shape=shape, version=version, network=network)
        # The coverage/resource predicates are identical to unranked publication.
        row = db.execute(f"""SELECT {columns} FROM {source}
            CROSS JOIN source_slots m INDEXED BY source_order ON m.arm={key} AND m.state='READY'
            CROSS JOIN tasks t ON t.task_id=m.task {joins}
            WHERE a.provider=:provider AND a.shape=:shape AND a.version=:version
              AND a.network=:network {ready} AND m.due<=:now AND {eligibility}
            ORDER BY {order} LIMIT 1""", params).fetchone()
        if row:
            score = (not network or provider not in slow, row[0], -row[1])
            if winner is None or score > winner[0]:
                winner = score, row[2]
    if not winner:
        return []
    params["arm"] = winner[1]
    pool = db.execute(f"""SELECT t.*,h.source_attempt reuse,coalesce(w.bytes,:fallback) ram
        FROM source_slots m INDEXED BY source_order CROSS JOIN tasks t ON t.task_id=m.task {joins}
        WHERE m.arm=:arm AND m.state='READY' AND m.due<=:now AND {eligibility}
        ORDER BY m.priority DESC,m.due,m.created,m.seq LIMIT :limit""",params).fetchall()
    return [r for r in pool if r["priority"] == pool[0]["priority"]]
