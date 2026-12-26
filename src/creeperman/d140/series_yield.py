"""Incremental D140 projection of the Windows D69 series policy and D61 recent feed.

This projection has no import path into A. It reads completed review receipts, not
the raw OCR corpus, and never uses a publication year as evidence of a website.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal
import heapq
import math
import re
import time

from . import checkpoint, gate, portal, series_rollup
from .common import MIB, bind, checked, database, decode, digest, fingerprint, integer, require, save, wire

SCHEMA = """
CREATE TABLE IF NOT EXISTS progress(
 id INTEGER PRIMARY KEY CHECK(id=1), last INTEGER NOT NULL, anchor TEXT,
 cost INTEGER NOT NULL, last_cost TEXT);
INSERT OR IGNORE INTO progress VALUES(1,0,NULL,0,NULL);
CREATE TABLE IF NOT EXISTS series_waiting(
 seq INTEGER PRIMARY KEY, attempt TEXT NOT NULL, turn INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS series_turn ON series_waiting(turn,seq);
CREATE TABLE IF NOT EXISTS issues(
 batch TEXT PRIMARY KEY,seq INTEGER UNIQUE NOT NULL,version TEXT NOT NULL,
 task TEXT NOT NULL,edition TEXT NOT NULL,series TEXT NOT NULL,year INTEGER NOT NULL,
 reported REAL NOT NULL,processed REAL NOT NULL,units INTEGER NOT NULL,urls INTEGER NOT NULL,
 url_units INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS by_issue ON issues(task);
CREATE TABLE IF NOT EXISTS trials(
 id TEXT PRIMARY KEY,task TEXT NOT NULL,edition TEXT NOT NULL,series TEXT NOT NULL,
 year INTEGER NOT NULL,reported REAL NOT NULL,seconds REAL NOT NULL,terminal INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS by_document ON trials(task);
CREATE INDEX IF NOT EXISTS by_final ON trials(terminal,reported);
""" + series_rollup.SCHEMA

_INTERVAL = 5141  # Older signed pair 303995..309136, in the original 4500..8000 range.
_RECENT = 160 + 128 + 64  # D61 aggregate sample sizes before the owner split.
_YEARS = tuple(range(1996, 2002))


def _edition(task):
    source = task["edition"]
    require(task["format"] == "periodical" and task["source_id"] == "ia:" + source["id"]
            and source["year"] in _YEARS and source["series"], "different edition")
    return source["id"].casefold(), source["series"], source["year"]


def _point_totals(queue, row, series):
    # issue_time locates the first B/A-external issue-year owner. An OCR role
    # alone does not establish a literal Web URL, especially for repaired text.
    units = urls = url_units = 0
    for point in queue.execute("""SELECT p.series,p.units,
            CASE WHEN p.role='literal_web_address' THEN EXISTS(
            SELECT 1 FROM targets t JOIN origins o ON o.target=t.id
            WHERE t.hostname=p.hostname AND t.year=p.year AND o.batch=p.batch
              AND o.version=p.version AND o.line=p.line AND o.literal=1) ELSE 0 END AS explicit
            FROM issue_points p INDEXED BY issue_time
            WHERE p.processed=? AND p.batch=? AND p.version=?""",
            (row["processed"], row["batch_id"], row["version"])):
        require(point["series"] == series, "wrong series owner")
        value = integer(point["units"])
        units += value
        if point["explicit"]:
            urls += 1
            url_units += value
    return units, urls, url_units


def _review(queue, front, row, kind):
    bid, version = row["batch_id"], row["version"]
    if not row["active"]:
        return
    entry = decode(row["entry"])
    task = entry["task"]
    if task["format"] != "periodical" or entry.get("late"):
        return
    if queue.execute("SELECT 1 FROM held WHERE batch=? AND version=?", (bid,version)).fetchone():
        return
    m, receipt, result = entry["manifest"], decode(row["receipt"]), decode(row["result"])
    job = front.execute("""SELECT b.manifest,b.receipt,b.sha256,b.receipt_id,b.attempt_id,
            t.description,t.task_id,a.outcome,a.unknown,a.late,a.reported
            FROM batches b JOIN tasks t USING(task_id)
            JOIN attempts a ON a.attempt_id=b.attempt_id AND a.task_id=b.task_id
            WHERE b.batch_id=? AND b.lost IS NULL""", (bid,)).fetchone()
    require(job and job["receipt"] and decode(job["manifest"]) == m
            and decode(job["receipt"]) == receipt and decode(job["description"]) == task
            and bid == receipt["batch_id"] == m["batch_id"] == result["batch_id"]
            and result["review_version"] == version and task["data_kind"] == kind
            and job["attempt_id"] == m["attempt_id"] and job["task_id"] == m["task_id"]
            and job["receipt_id"] == receipt["receipt_id"]
            and job["sha256"] == receipt["sha256"] == m["payload_sha256"],
            "unmatched review, grant or delivery")
    if job["late"] or job["unknown"] or job["outcome"] not in ("complete","partial"):
        return
    name, series, year = _edition(task)
    return (bid, row["seq"], version, job["task_id"], name, series, year, job["reported"], row["processed"])


_ATTEMPT = """
    SELECT a.rowid seq,a.attempt_id,a.task_id,a.reported,a.outcome,a.unknown,a.late,a.elapsed_ms,
           t.description, t.state='LEASED' AND t.attempt_id=a.attempt_id AND t.lease_until>? AS live
    FROM attempts a CROSS JOIN tasks t ON t.task_id=a.task_id
"""


def _waiting(cache, limit):
    # Rotate even when the clock stands still during a multi-page replay.
    return [tuple(r) for r in cache.execute(
        "SELECT seq,attempt,turn FROM series_waiting ORDER BY turn,seq LIMIT ?", (min(limit,256),))]


def _attempts(front, previous, guard, limit, now, waiting):
    if previous:
        item = front.execute("SELECT attempt_id FROM attempts WHERE rowid=?", (previous,)).fetchone()
        require(item and item[0] == guard, "different frontier history")
    last, token = previous, guard
    pending, trials = [], []

    def stage(row):
        if row["reported"] is None:
            # Renewal updates the task deadline, not the initial grant.
            # Once ownership lapses, a subsequent report can only be late.
            if row["live"] and decode(row["description"])["format"] == "periodical":
                pending.append((row["seq"],row["attempt_id"]))
            return
        if row["late"] or row["unknown"] or row["elapsed_ms"] is None:
            return
        task = decode(row["description"])
        if task["format"] != "periodical":
            return
        name, series, year = _edition(task)
        state = row["outcome"]
        terminal = 1 if state == "complete" else -1 if state in ("blocked","terminal") else 0
        trials.append((row["attempt_id"],row["task_id"],name,series,year,row["reported"],
                       integer(row["elapsed_ms"])/1000,terminal))

    if waiting:
        expected = {seq: attempt for seq,attempt,_ in waiting}
        marks = ",".join("?" for _ in expected)
        for row in front.execute(_ATTEMPT + f" WHERE a.rowid IN ({marks})", (now,*expected)):
            require(expected.pop(row["seq"]) == row["attempt_id"], "different pending attempt history")
            stage(row)
        require(not expected, "missing pending attempt history")
    for row in front.execute(_ATTEMPT + " WHERE a.rowid>? ORDER BY a.rowid LIMIT ?", (now,previous,limit)):
        last, token = row["seq"],row["attempt_id"]
        stage(row)
    return last, token, trials, pending


def _changes(root, followup, frontier, owner, kind, position, now, limit, waiting):
    """Stage only compact, verified deltas, never entire OCR or review payloads."""
    last, old, cost, token = position
    with portal.readonly(followup) as queue:
        scope = queue.execute("SELECT value FROM identity WHERE name='annual-sources-v1'").fetchone()
        import json
        require(scope and json.loads(scope[0])[0] == kind and json.loads(scope[0])[1]["id"] == owner,
                "unbound annual projection")
        edge, anchor = queue.execute("SELECT last,anchor FROM progress").fetchone()
        current = last
        changes = []
        with portal.readonly(root/"inbox.sqlite") as box, portal.readonly(frontier) as front:
            require(last <= edge and checkpoint._anchor(box,edge) == anchor and checkpoint._anchor(box,last) == old,
                    "different projection or review history")
            for row in box.execute("""SELECT r.rowid seq,r.batch_id,r.version,r.result,i.processed,i.receipt,
                    i.entry,i.state='PROCESSED' AND i.result=r.result AS active
                    FROM reviews r JOIN incoming i USING(batch_id)
                    WHERE r.rowid>? AND r.rowid<=? ORDER BY r.rowid LIMIT ?""",(last,edge,limit)):
                changes.append((row["batch_id"], _review(queue,front,row,kind)))
                current = row["seq"]
            require(current == edge or current > last,"missing review prefix")
            cursor = checkpoint._anchor(box,current)
            stop, stamp, trials, pending = _attempts(front,cost,token,limit*2,now,waiting)
        # The two hot read views have closed before the follow-up point lookup.
        for i, (bid, issue) in enumerate(changes):
            if issue:
                key = dict(batch_id=bid, version=issue[2], processed=issue[8])
                values = _point_totals(queue, key, issue[5])
                changes[i] = (bid, (*issue, *values))
    return (current, cursor, stop, stamp), edge, changes, trials, pending


def _position(cache):
    return tuple(cache.execute("SELECT last,anchor,cost,last_cost FROM progress WHERE id=1").fetchone())


def project(path, root, followup, frontier, owner, kind, *, now, limit=1024):
    """Read bounded committed prefixes. Only a disposable local cache is written."""
    limit = integer(limit,1)
    with database(path, schema=SCHEMA) as cache:
        # This connection serves only the private series cache. Coalesce
        # random task/edition B-tree updates before they spill to the WAL.
        cache.execute("PRAGMA cache_size=-24576")
        previous = _position(cache)
        waiting = _waiting(cache, limit)
        position, edge, changes, trials, pending = _changes(
            root, followup, frontier, owner, kind, previous, now, limit, waiting)
        # No other database remains pinned while SQLite updates the private
        # cache's task/edition indices. Recheck the prefix under the write lock.
        cache.execute("BEGIN IMMEDIATE")
        bind(cache, "d140.series.v1", [kind, owner])
        require(_position(cache) == previous and _waiting(cache, limit) == waiting, "concurrent series projection")
        # Advance the scan, outstanding identities and measured costs together.
        turn = cache.execute("SELECT coalesce(max(turn),0)+1 FROM series_waiting").fetchone()[0]
        cache.executemany("DELETE FROM series_waiting WHERE seq=?", ((r[0],) for r in waiting))
        cache.executemany("INSERT INTO series_waiting VALUES(?,?,?)",
                          ((seq,attempt,turn) for seq,attempt in pending))
        awaiting = cache.execute("SELECT count(*) FROM series_waiting").fetchone()[0]
        for bid, issue in changes:
            cache.execute("DELETE FROM issues WHERE batch=?", (bid,))
            if issue:
                cache.execute("INSERT INTO issues VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", issue)
        cache.executemany("INSERT INTO trials VALUES(?,?,?,?,?,?,?,?)", trials)
        if position != previous:
            cache.execute("UPDATE progress SET last=?,anchor=?,cost=?,last_cost=?", position)
    current, _, stop, _ = position
    return dict(cursor=current, target=edge, attempt=stop, frames=current-previous[0],
                awaiting_report=awaiting, pending=current<edge or stop-previous[2]==limit*2)


def _rows(cache):
    # Count all segments once per completed edition. Include measured retries
    # in occupied seconds without turning a retry into a second edition.
    through = cache.execute("SELECT max(reported) FROM issues").fetchone()[0]
    if through is None:
        return
    seen = set()
    for row in cache.execute("""SELECT t.edition,t.series,t.year,c.seconds,t.terminal,t.reported,
            COALESCE(i.units,0) units,COALESCE(i.urls,0) urls,COALESCE(i.url_units,0) url_units
            FROM trials t JOIN (SELECT task,sum(seconds) seconds FROM trials GROUP BY task) c USING(task)
            LEFT JOIN (SELECT task,max(reported) last,sum(units) units,sum(urls) urls,sum(url_units) url_units
                       FROM issues GROUP BY task) i USING(task)
            WHERE t.terminal<>0 AND t.reported<=? AND
            ((t.terminal=1 AND i.last=t.reported) OR (t.terminal=-1 AND i.last IS NULL))
            ORDER BY t.terminal DESC,t.reported DESC,t.id""",(through,)):
        if row["edition"] not in seen:
            seen.add(row["edition"])
            yield row


def _sample(rows, previous, years, stock, now, *, interval=_INTERVAL, recent=_RECENT):
    # Windows rank_series -> recent_scores -> discovery_hints. The promotion
    # gate uses cumulative closed receipts. Only the recent delta earns rank.
    totals, counts = defaultdict(Counter), defaultdict(Counter)
    history = {s:Counter({int(y):n for y,n in order.items()}) for s,order in years.items()}
    latest, sequence = [], 0
    closed = 0
    for r in rows:
        ok, name = int(r["terminal"]>0), r["series"]
        when, u, v, urls = r["reported"],r["units"],r["url_units"],r["urls"]
        require(0 <= v <= u and r["seconds"]>=0 and (ok or not (u or urls)), "invalid closed sample")
        if ok:
            history.setdefault(name, Counter())[r["year"]] += 1
            sequence += 1
        delta = Counter(attempts=1,success=ok,url_editions=int(urls>0),capped_units=min(u,200000),
                        capped_url_units=min(v,50000),capped_urls=min(urls,8))
        totals[name].update(delta)
        if ok and sequence <= interval:
            closed = when
            counts[name].update(delta)
        elif not ok and closed and when >= closed:
            counts[name].update(delta)
        if 0 <= now-when < 86400:
            entry = (when,r["edition"],name,ok,urls,v,r["seconds"])
            if len(latest)<recent:
                heapq.heappush(latest,entry)
            elif entry>latest[0]:
                heapq.heapreplace(latest,entry)
    return _finish(previous, stock, totals, counts, history, latest, sequence, closed, interval)


def _finish(previous, stock, totals, counts, history, latest, sequence, closed, interval):
    live = defaultdict(Counter)
    for _, _, name, ok, urls, v, seconds in latest:
        live[name].update(dict(success=ok, attempts=1, urls=urls, url_units=v, seconds=seconds))
    ranking = []
    for name, delta in counts.items():
        old = previous.get(name,{})
        all_rows = totals[name]
        n = delta["success"]
        if (not re.fullmatch("[a-z0-9][a-z0-9_-]{0,80}",name)
                or name.startswith(("ia-", "fav-", "additional_", "booksbylanguage"))
                or n<3 or delta["capped_units"]<=0
                or all_rows["url_editions"]+old.get("url_editions",0)<2
                or (all_rows["success"]+old.get("success",0))*2<all_rows["attempts"]+old.get("attempts",0)):
            continue
        supply = stock.get(name,0)
        value = (delta["capped_units"]+delta["capped_url_units"])/(delta["attempts"]+30)*math.log1p(n)/(1+supply/30)
        order = sorted(_YEARS,key=lambda year:(history[name][year],-year))
        ranking.append((-value,name,order,supply))
    hints = [[s,ys,n] for _,s,ys,n in sorted(ranking)[:16]]
    return dict(data=dict(live),hints=hints,successes=sequence,closed_since=closed,
                series=len(totals),sample=len(latest),window=min(sequence,interval))


def _rolling(cache, previous, years, stock, now, *, interval=_INTERVAL, recent=_RECENT):
    totals, counts, history, sequence, closed = series_rollup.ranked(cache, interval)
    for name in counts:
        history[name].update({int(y): n for y, n in years.get(name, {}).items()})
    latest = []
    for when, edition, name, sign, urls, v, seconds in series_rollup.recent_rows(cache, now, recent):
        entry = (when, edition, name, int(sign > 0), urls, v, seconds)
        if len(latest) < recent:
            heapq.heappush(latest, entry)
        elif entry > latest[0]:
            heapq.heapreplace(latest, entry)
    return _finish(previous, stock, totals, counts, history, latest, sequence, closed, interval)


def _awards(cache, root, followup):
    """Keep verified net EED separate from unverified scheduling units."""
    by_series = defaultdict(lambda: {"host_years":0, "eed":Decimal(0)})
    with (portal.readonly(followup) as queue,
          portal.readonly(root/"authority/ledger.sqlite") as a):
        for row in queue.execute("""SELECT t.hostname,t.year,r.receipt FROM resolutions r
                                    JOIN targets t ON t.id=r.target"""):
            receipt = decode(row["receipt"])
            if not receipt["new_count"]:
                continue
            source = cache.execute("SELECT series FROM issues WHERE batch=? AND version=?",
                                   (receipt["batch"],receipt["review"])).fetchone()
            if not source:
                continue
            seen = a.execute("""SELECT weight FROM discovery_seen WHERE prior=0 AND hostname=?
                           AND year=? AND first_batch=?""",(row["hostname"],row["year"],
                                                            receipt["settlement_id"])).fetchone()
            require(seen and Decimal(seen[0]) == Decimal(receipt["net_eed"]),
                    "unmatched annual yield")
            out = by_series[source[0]]
            out["host_years"] += 1
            out["eed"] += Decimal(seen[0])
    return {s:dict(host_years=r["host_years"],eed=str(r["eed"])) for s,r in by_series.items()}


def historical(folder, owner, kind):
    config = decode((folder/"series-input.json").read_bytes())
    require(set(config) == {"authority","data_kind","sha256","size"}
            and config["authority"] == owner and config["data_kind"] == kind,"different authority")
    path = folder/("series-"+digest(config["sha256"])+".json")
    checked(path,integer(config["size"],1,16*MIB),config["sha256"])
    source = decode(path.read_bytes())
    require(source["schema"]=="d140.windows.series.v1" and source["data_kind"]==kind
            and 4500<=integer(source["cursor"])-integer(source["prior"])<=8000
            and isinstance(source["history"],dict) and isinstance(source["years"],dict)
            and sum(integer(n) for counts in source["years"].values() for n in counts.values())==source["cursor"],
            "invalid historical series summary")
    return source,config["sha256"]


def refresh(path, root, followup, frontier, limits, owner, kind, folder, *, now, limit=1024):
    result = project(path,root,followup,frontier,owner,kind,now=now,limit=limit)
    if result["pending"]:
        return dict(state="projected",**result)
    source, pin = historical(folder,owner,kind)
    # Migration and ranking touch only the disposable local cache. Never hold
    # a Frontier read transaction while building or replaying the edition index.
    with database(path, write=True) as cache:
        cache.execute("PRAGMA cache_size=-24576")
        latest = series_rollup.sync(cache)
    with portal.readonly(frontier) as front:
        stock = gate.stock(front,limits)
    with portal.readonly(path) as cache:
        progress = _position(cache)
        require((progress[0], progress[2]) == (result["cursor"], result["attempt"]),
                "concurrent series projection")
        output = _rolling(cache,source["history"],source["years"],stock,now)
        if not latest or not output["sample"]:
            return dict(state="idle",**result)
        awards = _awards(cache,root,followup)
        anchor = progress[1]
    feed = dict(schema="d140.series.feedback.v1",authority=owner,prior=pin,data_kind=kind,
                at=int(min(now,latest)),assembled=int(now),anchor=anchor,
                annual=awards,**result,**output)
    require(len(wire(feed))+1<=4*MIB, "feedback too large")
    dest = folder/"periodical-live.json"
    if dest.exists():
        old = decode(dest.read_bytes())
        if old.get("schema")==feed["schema"]:
            require(old["authority"]==owner and old["prior"]==pin and old["cursor"]<=feed["cursor"],
                    "prior publication ahead of projection")
    save(dest,feed,replace=True)
    return dict(state="published",**result,sha256=fingerprint(feed),sample=output["sample"],
                successes=output["successes"],hints=len(output["hints"]),series=output["series"],
                annual=sum(r["host_years"] for r in awards.values()))


def tick(controller):
    folder = controller.status.parent
    from .cli import Node
    front = Node(controller.fcfg)
    require(front.role=="frontier" and front.kind==controller.node.kind, "wrong frontier")
    return refresh(folder/"series.sqlite",controller.root,controller.node.path(controller.cfg["followup"]),
                   front.root/"frontier.sqlite",front.limits,controller.owner["authority"],
                   controller.node.kind,folder,now=time.time())
