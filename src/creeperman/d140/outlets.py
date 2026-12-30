"""Coarse provider admission for workers with their own local request clocks.

One row per outstanding *task*, including discovery reservations. No network
call is made here. Explicit shared windows and service refusals still apply.
Limits on machines count distinct active nodes, not concurrent HTTP requests.
"""
from __future__ import annotations

import math

from .common import decode, identifier, integer, require, seconds, wire


DDL = """
CREATE TABLE IF NOT EXISTS outlet_policy(
 provider TEXT PRIMARY KEY REFERENCES providers, scope TEXT, machines INTEGER,
 per_cloud INTEGER, per_region INTEGER, spacing REAL, serial INTEGER,
 incident REAL, quiet REAL, event REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS outlet_nodes(
 node TEXT PRIMARY KEY, exit TEXT, cloud TEXT, region TEXT);
CREATE TABLE IF NOT EXISTS outlet_path(
 provider TEXT, exit TEXT, cloud TEXT, width INTEGER NOT NULL, credit INTEGER DEFAULT 0,
 peak INTEGER DEFAULT 0, until REAL DEFAULT 0, rate REAL DEFAULT 0, bad INTEGER DEFAULT 0,
 last_bad REAL DEFAULT 0, reduced REAL DEFAULT 0, requests INTEGER DEFAULT 0,
 bytes INTEGER DEFAULT 0, refused INTEGER DEFAULT 0, observations INTEGER DEFAULT 0,
 duration REAL, updated REAL, PRIMARY KEY(provider,exit)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS outlet_owners(
 attempt TEXT PRIMARY KEY, provider TEXT, node TEXT, exit TEXT, cloud TEXT, region TEXT,
 issued REAL, deadline REAL);
CREATE INDEX IF NOT EXISTS outlet_live ON outlet_owners(provider,deadline);
CREATE INDEX IF NOT EXISTS outlet_owner_exit ON outlet_owners(exit,provider,node,deadline);
CREATE TABLE IF NOT EXISTS outlet_receipts(
 attempt TEXT PRIMARY KEY, provider TEXT, exit TEXT, issued REAL, deadline REAL, scope TEXT);
CREATE TABLE IF NOT EXISTS outlet_index(id INTEGER PRIMARY KEY, config BLOB);
"""


def configure(db, path, providers, parallel):
    """Read the controller-owned node map, never trust an exit claimed over RPC."""
    policy = decode(path.read_bytes()) if path.is_file() else {}
    present = db.execute("SELECT config FROM outlet_index WHERE id=1").fetchone()
    if not policy and not present:
        return False
    if present and present[0] == wire(policy):
        if policy:
            _adopt(db)
        return bool(policy)
    if policy:
        require(not path.is_symlink() and set(policy)=={"schema","nodes","sources"}
                and policy["schema"]=="d140.outlets.v1" and policy["nodes"] and policy["sources"],
                "invalid outlet configuration")
    nodes = policy.get("nodes",{})
    sources = policy.get("sources",{})
    require(isinstance(nodes,dict) and isinstance(sources,dict)
            and set(sources)<=set(providers) & set(parallel),"unregistered outlet source")
    # Distinct nodes sharing a NAT have only one active owner on that exit.
    # A transition never deletes a live reservation or forgives past cooldown.
    old = decode(present[0]) if present else {}
    require(not old or old.get("nodes")==nodes or not db.execute(
        "SELECT 1 FROM outlet_owners LIMIT 1").fetchone(),"drain before changing exit identity")
    db.execute("DELETE FROM outlet_nodes")
    db.execute("DELETE FROM outlet_policy")
    seen = {}
    for node, info in nodes.items():
        require(set(info)=={"exit","cloud","region"},"invalid route")
        name,cloud,region = (identifier(info[k]) for k in ("exit","cloud","region"))
        require(seen.setdefault(name,(cloud,region))==(cloud,region),"ambiguous exit")
        db.execute("INSERT INTO outlet_nodes VALUES(?,?,?,?)",(identifier(node),name,cloud,region))
    for key, rule in sources.items():
        limits = ("max_inflight_global","max_per_cloud","max_per_region")
        require(isinstance(rule,dict) and rule.keys() <= set(limits) | {
            "scope","serial","requests","seconds","incident_s","quiet_s"}
            and rule.get("scope") in ("address","service","account","worker")
            and type(rule.get("serial",False)) is bool, "invalid outlet owner policy")
        span = seconds(rule.get("incident_s",120))
        quiet = seconds(rule.get("quiet_s",120))
        require(min(span,quiet)>0, "empty incident window")
        counts = [integer(rule[k],1) if k in rule else None for k in limits]
        require(("requests" in rule) == ("seconds" in rule),"incomplete request rate")
        rate = integer(rule["seconds"],1)/integer(rule["requests"],1) if "seconds" in rule else 0.
        # A single shared account with a speed floor owns one request clock.
        serial = rule.get("serial",False) or rule["scope"]=="account"
        if rule["scope"]!="address" and rate:
            serial = True
        db.execute("INSERT INTO outlet_policy VALUES(?,?,?,?,?,?,?,?,?,0)",
                   (key,rule["scope"],*counts,rate,int(serial),span,quiet))
        previous = db.execute("SELECT width FROM origin_windows WHERE provider=?",(key,)).fetchone()
        for name,(cloud,region) in seen.items():
            # Preserve the measured operating point for each node. Once
            # running, success and pressure grow/shrink only that exit.
            prior = db.execute("""SELECT count(*) FROM origin_grants g JOIN attempts a
                 ON g.attempt=a.attempt_id JOIN outlet_nodes n ON a.node_id=n.node
                 WHERE g.provider=? AND n.exit=?""",(key,name)).fetchone()[0]
            width = max(1,prior,math.ceil(previous[0]/len(seen)))
            db.execute("""INSERT OR IGNORE INTO outlet_path(provider,exit,cloud,width)
                        VALUES(?,?,?,?)""",(key,name,cloud,1 if serial else width))
    if policy:
        # Bring active tasks over on their original deadlines. No replay,
        # budget reset or fabricated outcome at the policy boundary.
        _adopt(db)
        db.execute("INSERT OR REPLACE INTO outlet_index VALUES(1,?)",(wire(policy),))
    else:
        db.execute("DELETE FROM outlet_index")
    return bool(policy)


def _adopt(db):
    """Reconcile reservations made by an older process during a rolling activation.

    The local scan and catalogue paths have known controller ownership. Never
    invent an owner for an unclassified grant, which must drain on its own.
    """
    if db.execute("""SELECT 1 FROM origin_grants g JOIN outlet_policy p USING(provider)
            LEFT JOIN outlet_owners o USING(attempt) WHERE o.attempt IS NULL LIMIT 1""").fetchone():
        db.execute("""INSERT OR IGNORE INTO outlet_owners
          SELECT g.attempt,g.provider,n.node,n.exit,n.cloud,n.region,coalesce(a.issued,d.issued),g.deadline
          FROM origin_grants g JOIN outlet_policy p ON p.provider=g.provider
          LEFT JOIN attempts a ON a.attempt_id=g.attempt
          LEFT JOIN discovery_attempts d ON d.attempt_id=g.attempt
          JOIN outlet_nodes n ON n.node=coalesce(a.node_id,d.node_id)""")
        if db.execute("SELECT 1 FROM outlet_nodes WHERE node='seeder'").fetchone():
            for table, key in (("carrier_scan", "attempt_id"), ("catalogue_copy_attempt", "id")):
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    db.execute(f"""INSERT OR IGNORE INTO outlet_owners
                        SELECT g.attempt,g.provider,n.node,n.exit,n.cloud,n.region,c.issued,g.deadline
                        FROM {table} c JOIN origin_grants g ON g.attempt=c.{key}
                        JOIN outlet_policy p ON p.provider=g.provider CROSS JOIN outlet_nodes n
                        WHERE n.node='seeder'""")
    # The old owner table contains only live leases. Bind those that still
    # exist during a rolling upgrade, without guessing older expired routes.
    db.execute("""INSERT OR IGNORE INTO outlet_receipts
                  SELECT g.attempt,g.provider,g.exit,g.issued,g.deadline,p.scope
                  FROM outlet_owners g JOIN outlet_policy p USING(provider)""")


def routes(db, node):
    return db.execute("""SELECT p.*,n.node,n.exit,n.cloud,n.region,x.until,x.width,x.rate,
                f.header_rate,f.robots,q.interval
             FROM outlet_nodes n CROSS JOIN outlet_policy p
             JOIN outlet_path x ON x.exit=n.exit AND x.provider=p.provider
             JOIN provider_feedback f ON f.provider=p.provider
             JOIN providers q ON q.provider=p.provider WHERE n.node=?""",(node,)).fetchall()


def _indexed_routes(db, node, now, key=None):
    sql = """SELECT p.*,n.node,n.exit,n.cloud,n.region,x.until,x.width,x.rate,x.updated,
                    f.header_rate,f.robots,q.interval,
                    EXISTS(SELECT 1 FROM outlet_owners g
                           WHERE g.provider=p.provider AND g.deadline>:now) AS active
             FROM outlet_nodes n CROSS JOIN outlet_policy p
             JOIN outlet_path x ON x.exit=n.exit AND x.provider=p.provider
             JOIN provider_feedback f ON f.provider=p.provider
             JOIN providers q ON q.provider=p.provider WHERE n.node=:node"""
    if key is not None:
        sql += " AND p.provider=:key"
    return db.execute(sql, dict(now=now, node=node, key=key)).fetchall()


def _owners(db, route, now, key=None):
    sql = """SELECT provider,node,count(*) FROM outlet_owners
             WHERE exit=:exit AND deadline>:now"""
    if key is not None:
        sql += " AND provider=:key"
    owned = {}
    for provider, member, n in db.execute(sql+" GROUP BY provider,node",
            dict(exit=route["exit"], now=now, key=key)):
        if member != route["node"]:
            owned[provider] = -1
        else:
            owned.setdefault(provider, n)
    return owned


def _room(db, row, now, own):
    if row["until"] > now or own < 0:
        return 0
    if row["serial"] or max(row["interval"], row["header_rate"], row["robots"]) > 0:
        return int(not row["active"])
    # Separate worker processes cannot share a Python request clock.
    # A timed address has one active grant on that exit. Other exits still
    # obey the provider's common budget, machine limits and service holds.
    if own and max(row["spacing"], row["rate"]) > 0:
        return 0
    if not own and row["active"] and (row["machines"] or row["per_cloud"] or row["per_region"]):
        # Only a first grant on an exit requires counting distinct admitted nodes.
        members, cloud, region = set(), set(), set()
        for member, vendor, zone in db.execute("""SELECT DISTINCT node,cloud,region FROM outlet_owners
                                  WHERE provider=? AND deadline>?""", (row["provider"], now)):
            members.add(member)
            if vendor == row["cloud"]:
                cloud.add(member)
                if zone == row["region"]:
                    region.add(member)
        if any(cap and len(group) >= cap for cap, group in (
                (row["machines"], members), (row["per_cloud"], cloud), (row["per_region"], region))):
            return 0
    return 1 if max(row["spacing"], row["rate"]) > 0 else max(0, row["width"] - own)


def room(db, node, now):
    policy = _indexed_routes(db, node, now)
    if not policy:
        return {}
    own = _owners(db, policy[0], now)
    return {r["provider"]: _room(db, r, now, own.get(r["provider"], 0)) for r in policy}


def holds(db, node, now):
    current = room(db, node, now)
    if not current:
        return {r[0] for r in db.execute("SELECT provider FROM outlet_policy")}
    return {key for key, available in current.items() if available == 0}


def reserve(db, provider, node, attempt, now, expires):
    policy = _indexed_routes(db, node, now, provider)
    if not policy:
        if not db.execute("SELECT 1 FROM outlet_policy WHERE provider=?", (provider,)).fetchone():
            return None
        return False
    row = policy[0]
    # An unreported lease may have sent its last GET just before expiry.
    # Keep the remaining minimum gap even if another exit reaps its owner.
    expired = db.execute("""SELECT g.exit,max(g.deadline)+max(x.rate,?) FROM outlet_owners g
        JOIN outlet_path x USING(provider,exit) WHERE g.provider=? AND g.deadline<=?
        GROUP BY g.exit HAVING max(g.deadline)+max(x.rate,?)>?""",
        (row["spacing"],provider,now,row["spacing"],now)).fetchall()
    db.executemany("UPDATE outlet_path SET until=max(until,?) WHERE provider=? AND exit=?",
                   ((until,provider,name) for name,until in expired))
    db.execute("DELETE FROM outlet_owners WHERE provider=? AND deadline<=?", (provider, now))
    db.execute("DELETE FROM origin_grants WHERE provider=? AND deadline<=?", (provider, now))
    if any(name == row["exit"] for name,_ in expired):
        return False
    counts = db.execute("""SELECT
        (SELECT count(*) FROM origin_grants WHERE provider=:provider),
        (SELECT count(*) FROM outlet_owners WHERE provider=:provider)""", {"provider":provider}).fetchone()
    if counts[0] != counts[1]:
        return False
    own = _owners(db, row, now, provider).get(provider, 0)
    if not _room(db, row, now, own):
        return False
    name = row["exit"]
    db.execute("INSERT INTO outlet_owners VALUES(?,?,?,?,?,?,?,?)",
               (attempt, provider, node, name, row["cloud"], row["region"], now, expires))
    db.execute("INSERT INTO outlet_receipts VALUES(?,?,?,?,?,?)",
               (attempt, provider, name, now, expires, row["scope"]))
    db.execute("INSERT INTO origin_grants VALUES(?,?,?)", (attempt, provider, expires))
    db.execute("UPDATE outlet_path SET peak=max(peak,?) WHERE provider=? AND exit=?",
               (1 + own, provider, name))
    db.execute("UPDATE origin_windows SET granted=granted+1,peak=max(peak,?) WHERE provider=?",
               (counts[0] + 1, provider))
    spacing = max(row["spacing"], row["rate"])
    # The next isolated process cannot see the prior process's monotonic
    # clock. Carry any remaining spacing to its first GET in the existing grant.
    due = (row["updated"] + spacing) if row["updated"] is not None else 0
    return dict(exit=name,spacing=spacing,hold=max(0,row["until"]-now,due-now))


def _release(db, key, attempt):
    db.execute("DELETE FROM outlet_owners WHERE attempt=? AND provider=?",(attempt,key))
    db.execute("DELETE FROM origin_grants WHERE attempt=? AND provider=?",(attempt,key))

def finish(db, key, attempt, cost, now, *, closed=False, elapsed=None):
    """Settle a reservation once. A dated provider demand outlives the owner."""
    row = db.execute("""SELECT g.issued,g.deadline,x.*,g.scope,p.scope AS current_scope,p.serial,p.incident,
                        p.quiet,p.event,p.spacing,f.delay,q.interval,f.header_rate,f.robots,f.updated AS service_updated
        FROM outlet_receipts g JOIN outlet_path x ON x.provider=g.provider AND x.exit=g.exit
        JOIN outlet_policy p ON p.provider=g.provider
        JOIN provider_feedback f ON f.provider=g.provider JOIN providers q ON q.provider=g.provider
        WHERE g.provider=? AND g.attempt=?""",(key,attempt)).fetchone()
    if not row:
        return False
    db.execute("DELETE FROM outlet_receipts WHERE attempt=?", (attempt,))
    sample = cost.get("pace",{})
    wait = seconds(cost.get("retry_after_s",0))
    status = cost.get("last_status",0)
    count = integer(sample.get("count",0),0,cost["requests"])
    span = seconds(sample.get("seconds",0))
    rate = seconds(sample.get("rate",0))
    robots = seconds(sample.get("robots",0))
    if "pace" not in cost:
        rate = max(rate,seconds(cost.get("interval_s",0)))
    unknown = cost["unknown"]
    # A lost process does not release an uncertain grant. An unwound socket
    # does, while financial accounting still debits its full reservation.
    if not unknown or closed or row["deadline"]<=now:
        _release(db,key,attempt)
    scoped = all(row[k] in ("address","worker") for k in ("scope", "current_scope"))
    hard_stop = status in (401,403) or (not scoped and (wait or status in (425,429,503)))
    pressure = bool(wait or status in (401,403,408,425,429,503) or (unknown and closed))
    good = sample.get("complete") and not unknown and not pressure and 200<=status<300 and count and span
    name = row["exit"]
    width,credit,failures = row["width"],row["credit"],row["bad"]
    newest,changed = row["last_bad"],row["reduced"]
    duration = row["duration"]
    if good and elapsed and elapsed>0:
        duration = (duration+elapsed)/2 if duration else elapsed
    fresh = row["issued"]>=changed
    # A newer, successful measurement may supersede an earlier header.
    # Neither an omitted header nor an old response can relax the floor.
    replace_rate = bool(rate and good and fresh and row["deadline"] > now
                        and row["issued"] >= (row["updated"] or 0))
    local_rate = rate if replace_rate else max(row["rate"],rate)
    if good and fresh:
        failures = 0
        # Count a healthy full flight only if its first receipt came from
        # a currently saturated route. Historical peaks (e.g. before a 429)
        # cannot bootstrap a new window with no remaining demand.
        can_expand = (not row["serial"] and row["deadline"] > now and now >= row["until"]
                      and not max(row["interval"], row["spacing"], row["header_rate"],
                                  row["rate"], row["robots"], robots, rate))
        if not can_expand:
            credit = 0
        elif credit or (row["peak"] >= width and (width == 1 or db.execute(
                """SELECT count(*) FROM outlet_owners
                   WHERE exit=? AND provider=? AND deadline>?""", (name,key,now)
        ).fetchone()[0] >= width - 1)):
            credit += 1
            if credit >= width:
                # Square-root growth gives sublinear steps with immediate
                # multiplicative decrease on a new pressure episode.
                width += math.isqrt(width)
                credit = 0
    if pressure and fresh:
        failures = 1+failures if newest>=now-row["incident"] else 1
        newest = changed = now
        credit,width = 0,max(1,width//2)
    hold = wait
    if pressure and not wait:
        hold = row["delay"]*min(8,2**min(3,max(failures-1,0)))
    if status in (401,403) and not wait:
        hold = max(hold,row["quiet"])
    db.execute("""UPDATE outlet_path SET width=?,credit=?,bad=?,last_bad=?,reduced=?,
        until=max(until,?+?),rate=?,requests=requests+?,bytes=bytes+?,
        refused=refused+?,observations=observations+?,duration=?,updated=? WHERE provider=? AND exit=?""",
        (width,credit,failures,newest,changed,now,hold,local_rate,cost["requests"],cost["bytes"],
         int(pressure),count,duration,now,key,name))
    # Count separate incident waves, not a burst of already-issued siblings.
    global_wait = max(wait,hold) if hard_stop else 0
    if pressure and fresh and failures>=2 and now>=row["event"]:
        clouds=db.execute("""SELECT count(DISTINCT cloud) FROM outlet_path WHERE provider=?
            AND last_bad>=? AND bad>=2""",(key,now-row["incident"])).fetchone()[0]
        if clouds>=2:
            global_wait=max(global_wait,row["quiet"])
            db.execute("UPDATE outlet_policy SET event=? WHERE provider=?",(now+global_wait,key))
    if not scoped:
        global_wait=max(global_wait,rate,row["spacing"])
    # Header-based service limits are never multiplied by the node count.
    global_rate = row["header_rate"]
    if row["scope"] != "address" or row["current_scope"] != "address":
        global_rate = (rate if replace_rate and row["issued"] >= (row["service_updated"] or 0)
                       else max(global_rate,rate))
    global_wait=max(global_wait,global_rate)
    db.execute("""UPDATE provider_feedback SET observations=observations+?,
        robots=max(robots,?),header_rate=?,
        duration=coalesce(?,duration),delay=CASE WHEN ? THEN (delay+?)/2 ELSE delay END,
        failures=CASE WHEN ? THEN failures+1 WHEN ? THEN 0 ELSE failures END,updated=? WHERE provider=?""",
        (count,robots,global_rate,duration,bool(good),span/max(1,count),bool(pressure and global_wait),bool(good),now,key))
    total = db.execute("""SELECT sum(width) FROM outlet_path x WHERE provider=? AND
        EXISTS (SELECT 1 FROM outlet_nodes n WHERE n.exit=x.exit)""",(key,)).fetchone()[0]
    db.execute("UPDATE origin_windows SET width=?,pressure=pressure+? WHERE provider=?",
               (1 if row["serial"] else total,int(bool(pressure and fresh)),key))
    db.execute("""UPDATE providers SET next_epoch=max(next_epoch,?+max(interval,?,?)),
               busy_until=0 WHERE provider=?""",(now,max(robots,row["robots"]),global_wait,key))
    return True


def stats(db, now):
    """Per-exit counters for the portal. Use the node labels, never IPs."""
    return [list(r) for r in db.execute("""SELECT p.provider,x.exit,x.cloud,
        x.width,x.peak,x.requests,x.bytes,x.refused,x.bad,x.until,p.event,p.scope,
        (SELECT count(*) FROM outlet_owners g WHERE g.provider=x.provider AND g.exit=x.exit
         AND g.deadline>?),max(x.rate,p.spacing),p.machines,p.per_cloud,p.per_region
        FROM outlet_policy p JOIN outlet_path x USING(provider)
        WHERE x.updated IS NOT NULL OR EXISTS (SELECT 1 FROM outlet_owners g
          WHERE g.provider=x.provider AND g.exit=x.exit AND g.deadline>?)
        ORDER BY p.provider,x.exit""",(now,now))]
