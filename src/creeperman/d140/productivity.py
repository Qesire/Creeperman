"""Read-only production dashboard. Calendar days are Beijing days.

Published first credits own EED. A completed download or baseline probe has no
authority to assign it. Acquisition costs refer to reports in their own window.
The process may be restarted without maintaining a second source of truth.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
import json
import shutil
import sqlite3
import time

from . import portal
from .common import decode, require

DAY = 86400
HOUR = 3600
TARGET = "764304.464446"  # Same collection goal as scripts/d139/portal/telemetry.py.
YEARS = range(1996, 2002)


def has(db, table):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone())


def units(value):
    weight = Decimal(str(value)) * 10000
    require(weight == weight.to_integral_value(), "unrepresentable EED weight")
    return int(weight)


def clock_bounds(now):
    day = (int(now)+8*HOUR)//DAY*DAY-8*HOUR
    return {"quarter": now-900, "hour": now-HOUR, "today": day, "day": now-DAY}


def lane(provider, contract, fmt):
    if provider == "print":
        return "print"
    if provider == "ibiblio":
        return "lsm"
    if fmt == "periodical":
        return "ocr"
    if contract == "member-range-v1":
        return "member"
    if fmt in ("cdxj", "cdx"):
        return "capture"
    if contract == "reviewed-object-v1":
        return "directory"
    return "text"


def attribution(node, source, route):
    if source and source.startswith("pastinter-page-"):
        return "print"
    if source and source.startswith("ibiblio-lsm-"):
        return "lsm"
    if node and node.startswith("d140-capture:"):
        return "cdx"
    return route or "other"


def _direct_credits(db, revision):
    """Resolve only published direct batches. No raw URL or free-form label becomes a material key."""
    def columns(table):
        return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}

    details = {}
    for table, route, field in (("d140_edition_credit", "directory", "trial"),
                                ("d140_custodian_credit", "archive", "profile")):
        fields = columns(table)
        if "batch_id" not in fields:
            continue
        source = "d.source" if "source" in fields else "NULL"
        label = "d." + field if field in fields else "NULL"
        join, url = "", "NULL"
        if field == "trial" and field in fields and {"id", "url"} <= columns("discovery_nodes"):
            join, url = "LEFT JOIN discovery_nodes n ON n.id=b.node_id", "n.url"
        for batch, name, tag, original in db.execute(f"""
                SELECT d.batch_id,{source},{label},{url} FROM {table} d
                JOIN discovery_batches b ON b.id=d.batch_id
                JOIN source_reviewed_publication_batches j ON j.batch_id=b.id
                {join} WHERE b.prior=0 AND j.revision<=?""", (revision,)):
            require(batch not in details, "overlapping direct credit")
            if field == "profile":
                from .custodian_awards import PROFILES
                material = tag if tag in PROFILES else "custodian-other"
            else:
                material = "edition-other"
                if isinstance(original, str) and isinstance(tag, str):
                    from .material_routes import edition
                    material = edition(original, tag) or material
            details[batch] = name if isinstance(name, str) else None, route, material
    return details


def ledger(db, now):
    """Use a single snapshot and integer 1/10000 EED, including the old ledger only in totals."""
    bounds = clock_bounds(now)
    totals = {k: [0, 0] for k in (*bounds, "prior", "line", "all")}
    hourly = [[0, 0] for _ in range(24)]
    years = {str(y): [0, 0] for y in YEARS}

    def windows():
        return {key: [0, 0, 0] for key in (*bounds, "line")}

    awards, materials = defaultdict(windows), defaultdict(windows)

    def add(pair, n, gain):
        pair[0] += n
        pair[1] += gain

    # Credits and revision assignments are committed before publication.
    # Exclude unpublished and future revisions across all derived counters.
    last = db.execute("""SELECT revision,host_years,created FROM source_reviewed_publications
        WHERE created<=? ORDER BY revision DESC LIMIT 1""", (now,)).fetchone()
    if not last:
        return None
    details = _direct_credits(db, last[0])
    for y, prior, count, score in db.execute("""SELECT s.year,s.prior,count(*),
           sum(CAST(round(CAST(s.weight AS REAL)*10000) AS INTEGER)) FROM discovery_seen s
           JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch
           WHERE p.revision<=? GROUP BY 1,2""", (last[0],)):
        add(years[str(y)], count, score)
        add(totals["all"], count, score)
        add(totals["prior" if prior else "line"], count, score)
    require(totals["all"][0] == last[1], "ledger revision and accepted count diverged")
    latest = None
    for batch, node, qualified, n, weight, published in db.execute("""
        SELECT b.id,b.node_id,b.qualified_count,b.new_count,b.net_eed,p.created
        FROM discovery_batches b JOIN source_reviewed_publication_batches j ON b.id=j.batch_id
        JOIN source_reviewed_publications p ON p.revision=j.revision
        WHERE b.prior=0 AND p.revision<=? ORDER BY p.revision""", (last[0],)):
        source, route, material = details.get(batch, (None, None, None))
        groups = [awards[attribution(node, source, route)]]
        if material:
            groups.append(materials[material])
        score = units(weight)
        if n:
            if latest is None or latest["at"] != published:
                latest = dict(at=published, count=0, units=0)
            latest["count"] += n
            latest["units"] += score
        for name, start in {"line": 0, **bounds}.items():
            if published < start:
                continue
            if name != "line":
                add(totals[name], n, score)
            for group in groups:
                record = group[name]
                add(record, n, score)
                record[2] += qualified or 0
        if published >= now-DAY:
            add(hourly[min(23, int((published-(now-DAY))//HOUR))], n, score)
    for name in ("line", *bounds):
        require(totals[name] == [sum(row[name][j] for row in awards.values()) for j in (0, 1)],
                "source assignment does not reconcile to ledger")
    return dict(totals=totals, hours=hourly, years=years, sources=dict(awards),
                materials=dict(materials), last=latest, revision=last[0], published=last[2],
                target=TARGET, since=bounds)


class Hour:
    """Roll the per-node/source accounts by report time. A late report,
    including a grant open at the last refresh, is read exactly once.

    Use a cursor with a guard over the ID at the tip. The dashboard keeps
    reduced fields, never a task description, raw URL or evidence payload.
    """
    # Optional operator-installed partial index. The dashboard never runs DDL.
    _index = "d140_attempts_reported"

    def __init__(self):
        self.cursor = self.at = 0
        self.anchor = None
        self.groups = {}
        self.open = set()
        self.window = None
        self.indexed = False

    def collect(self, db, now, *, detach=False):
        indexed = bool(db.execute("""SELECT 1 FROM sqlite_master WHERE type='index'
            AND tbl_name='attempts' AND name=?""", (self._index,)).fetchone())
        if (self.indexed and not indexed) or (self.window is not None and now < self.window) or (self.cursor and not db.execute(
                "SELECT 1 FROM attempts WHERE rowid=? AND attempt_id=?", (self.cursor,self.anchor)).fetchone()):
            self.__init__()
        end = db.execute("SELECT rowid,attempt_id FROM attempts ORDER BY rowid DESC LIMIT 1").fetchone()
        if not end:
            return
        edge = now-HOUR
        # Baseline reports already carry the authoritative route. A NULL
        # lookup key suppresses even a random task-index seek on such rows.
        query = """SELECT a.rowid,a.reported,a.node_id,coalesce(b.provider,t.provider),
                coalesce(b.contract,json_extract(t.description,'$.contract')),
                coalesce(b.format,json_extract(t.description,'$.format')),
                a.outcome,a.reason,a.requests,a.bytes,a.elapsed_ms,a.late,a.unknown,
                b.record_count,b.dated_count,b.novel_vs_b_count,b.y_null_count,b.eligible
            FROM attempts a NOT INDEXED LEFT JOIN baseline_reports b USING(attempt_id)
            LEFT JOIN tasks t ON t.task_id=CASE WHEN b.attempt_id IS NULL THEN a.task_id END
            WHERE a.reported>=? AND """
        groups = {a:r for a,r in self.groups.items() if r[0]>=edge}
        started = time.monotonic()
        longest = fetched = reads = 0

        def absorb(result):
            nonlocal started, longest, fetched, reads
            rows = result.fetchall() if detach else result
            if detach:
                db.commit()
                longest = max(longest, time.monotonic() - started)
            reads += 1
            for r in rows:
                groups[r[0]] = tuple(r)[1:]
                fetched += 1
            if detach:
                started = time.monotonic()
                db.execute("BEGIN")

        if indexed:
            # Probe the covering, one-hour range rather than the full table.
            # A time watermark alone loses tied timestamps, delayed commits
            # and reports for long-expired grants with small rowids.
            live = db.execute(f"""SELECT rowid FROM attempts INDEXED BY {self._index}
                WHERE reported>=? AND reported<=? AND rowid<=?""", (edge, now, end[0]))
            keys = sorted(i for i, in live if i not in groups)
            pending = set()
        else:
            # The existing outstanding_worker partial index holds just open
            # grants. Track their IDs, not their payloads, even after expiry.
            pending = {i for i, in db.execute("SELECT rowid FROM attempts WHERE reported IS NULL")}
            keys = sorted(self.open - pending)
            step = 1024 if detach else max(1, end[0] - self.cursor)
            for lo in range(self.cursor, end[0], step):
                absorb(db.execute(query+"a.rowid>? AND a.rowid<=?", (edge, lo, min(lo+step,end[0]))))
        for start in range(0,len(keys),400):
            absorb(db.execute(query+"a.rowid IN (SELECT value FROM json_each(?))",
                              (edge, json.dumps(keys[start:start+400]))))
        if detach:
            require(db.execute("SELECT 1 FROM attempts WHERE rowid=? AND attempt_id=?", tuple(end)).fetchone(),
                    "dashboard attempt tail changed")
        self.scan = dict(rows=fetched, blocks=reads, max_read_ms=round(longest*1000, 2), indexed=indexed)
        self.groups, self.open, self.indexed = groups, pending, indexed
        self.cursor,self.anchor = end
        self.window = now

    def summarize(self, now):
        nodes, sources, providers = (defaultdict(Counter) for _ in range(3))
        faults = Counter()
        for row in self.groups.values():
            (when,node,provider,contract,fmt,outcome,reason,requests,size,ms,late,unknown,
             records,dated,novel,undated,eligible) = row
            if when > now or when < now-HOUR:
                continue
            key = lane(provider,contract,fmt)
            success = outcome=="complete" and not late and not unknown
            retry = outcome=="retry"
            totals = dict(attempts=1, completed=int(success), completed_5m=int(success and when>=now-300),
                          partial=int(outcome=="partial"),
                          retry=int(retry), failed=int(not success and not retry and outcome!="partial"),
                          requests=requests or 0, bytes=size or 0, unknown=int(bool(unknown)),
                          elapsed=round(ms or 0), unmeasured=int(ms is None))
            if not success and outcome!="partial":
                faults[(key,reason or outcome or "unclassified")]+=1
            if eligible:
                totals.update(samples=1,records=records or 0, dated=dated or 0,
                              novel=novel or 0,undated=undated or 0)
            for bucket in (nodes[node],sources[key],providers[provider]):
                bucket.update(totals)
                bucket["last"] = max(bucket["last"],when)
        return dict(nodes=dict(nodes),sources=dict(sources),providers=dict(providers),
                    errors=[[k,str(r)[:80],n] for (k,r),n in faults.most_common(12)])


def access(db, now):
    """A server cooldown, a measured turnaround delay and a hard floor differ."""
    feed = defaultdict(Counter)
    fmt = Counter()
    for provider,kind,shape,n in db.execute(
            "SELECT provider,format,shape,count(*) FROM published GROUP BY 1,2,3"):
        feed[provider]["ready"]+=n
        fmt[lane(provider,shape,kind)]+=n
    for key,w,peak,pressure in db.execute("SELECT provider,width,peak,pressure FROM origin_windows"):
        feed[key].update({"width":w,"peak":peak,"pressure":pressure})
    for key,n in db.execute("SELECT provider,count(*) FROM origin_grants WHERE deadline>? GROUP BY provider",
                            (now,)):
        feed[key]["inflight"]=n
    for r in db.execute("""SELECT p.provider,p.interval,f.header_rate,f.robots,f.delay,f.duration,
                         f.observations,f.failures,p.next_epoch,p.busy_until
                         FROM providers p LEFT JOIN provider_feedback f USING(provider)"""):
        floor = max(r[1] or 0,r[2] or 0,r[3] or 0)
        feed[r[0]].update({"floor":floor,"adaptive":r[4] or 0,"duration":r[5] or 0,
                            "observed":r[6] or 0,"faults":r[7] or 0,
                            "until":r[8] or 0,"busy":r[9] or 0})
    for key,lane_id,reason,count,at,window in db.execute("""
        SELECT provider,lane,reason,count(*),max(issued),
          sum(CASE WHEN issued>=? THEN 1 ELSE 0 END) FROM discovery_attempts WHERE issued<=?
          GROUP BY provider,lane,reason""",(now-HOUR,now)):
        rec=feed[key]
        rec["discoveries"]+=count
        rec["searched"]+=window
        if at>rec["latest"]:
            rec["latest"]=at
            rec["reason"]=reason or "inflight"
            rec["path"]=lane_id
    return dict(feed),dict(fmt)


def capacity(db, now):
    metrics=defaultdict(dict)
    for row in db.execute("""SELECT node,available,volume,workers,parsers,reported FROM slot_feedback s
            WHERE reported=(SELECT max(reported) FROM slot_feedback WHERE node=s.node)"""):
        metrics[row[0]].update(memory=row[1],volume=row[2],slots=row[3],parsers=row[4],at=row[5])
    for node,n in db.execute("""SELECT node_id,count(*) FROM attempts WHERE reported IS NULL
                             AND expires>? GROUP BY node_id""",(now,)):
        metrics[node]["inflight"]=n
    for node,asked,given,idle,forecast in db.execute("""SELECT node,count(*),sum(granted),
        sum(granted=0),sum(wait_reason='provider_forecast') FROM claim_samples
        WHERE at>=? AND at<=? GROUP BY node""",(now-300,now)):
        metrics[node].update(asked=asked,granted=given,empty=idle,forecast=forecast or 0)
    return dict(metrics)


def history(path, providers):
    from urllib.parse import urlsplit
    if not path.is_file():
        return {}
    by_host={h:k for k,v in providers.items() for h in v["hosts"]}
    result=defaultdict(Counter)
    with portal.readonly(path) as catalog:
        if has(catalog,"page_tasks"):
            for url,state in catalog.execute("SELECT url,state FROM page_tasks"):
                key=by_host.get(urlsplit(url).hostname)
                if key:
                    result[key][state]+=1
        if has(catalog,"catalog_flow_totals"):
            for name, searches, parsed, candidates, hits in catalog.execute("""SELECT provider,
                    sum(completed_requests),sum(parsed_responses),sum(source_candidates),sum(observation_records)
                    FROM catalog_flow_totals GROUP BY provider"""):
                if name in providers:
                    result[name].update(catalog=searches or 0,responses=parsed or 0,
                                        candidates=candidates or 0,hits=hits or 0)
        if has(catalog,"tasks"):
            for name,n in catalog.execute("SELECT provider,count(*) FROM tasks WHERE state='queued' GROUP BY provider"):
                if name in providers:
                    result[name]["queries"]=n
    return dict(result)


def directions(db):
    if not has(db, "source_arms"):
        return None
    groups=Counter()
    children=Counter()
    first=[]
    total=0
    for raw,score,sent,ready,working,reason,observed,refreshed in db.execute("""
          SELECT tags,strength,sent,waiting,working,reason,evidence,updated FROM source_arms
          WHERE waiting>0 OR working>0 ORDER BY strength DESC,sent,id"""):
        task=decode(raw)
        group=task["lane"]
        groups[group]+=ready
        children[group]+=1
        total+=1
        if len(first)<100 or children[group]<=2:
            first.append(dict(**task,score=score,sent=sent,ready=ready,working=working,why=reason,
                              facts=decode(observed),at=refreshed))
    report=db.execute("SELECT mode,revision,updated FROM source_policy WHERE id=1").fetchone()
    return dict(mode=report[0],policy=report[1],at=report[2],total=total,children=dict(children),
                ready=dict(groups),ranked=first)


def view(root, folder, cfg, now, cache=None, followup=None, *, reports=None, issues=None, stage=None):
    ledger_path = root/"authority"/"ledger.sqlite"
    if not ledger_path.is_file():
        return None
    with portal.readonly(ledger_path) as a:
        if not has(a,"source_reviewed_publications"):
            return None
        result=ledger(a,now)
    if stage:
        stage("ledger")
    if result is None:
        return None
    stats=getattr(cache,"hour",None) or Hour()
    state=folder/cfg["state"]
    with portal.readonly(state/"frontier.sqlite") as db:
        if has(db,"published") and has(db,"slot_feedback"):
            # Reader-local page cache, not a persistent pragma or a new
            # worker limit. Retain hot by_task / baseline hash-index pages
            # during a cold hour instead of evicting them between chunks.
            if not stats.cursor:
                db.execute("PRAGMA cache_size=-24576")
            stats.collect(db,now,detach=True)
            if stage:
                stage("hour")
            from .production_goals import Issued
            issued = getattr(cache, "issued", None) or Issued()
            try:
                result["issued"] = issued.collect(db, now)
            except sqlite3.Error:
                # A legacy schema without per-task indexing must not force
                # a full scan or hide independent settlement metrics.
                result["issued"] = None
            else:
                if cache is not None:
                    cache.issued = issued
            # Issuance and completion are separate event clocks. Do not
            # pin the same read snapshot through the supply statistics.
            db.commit()
            db.execute("BEGIN")
            if stage:
                stage("issued")
            result["pools"]=capacity(db,now)
            result["origins"],result["ready"]=access(db,now)
            result["directions"]=directions(db)
            if has(db,"outlet_policy"):
                from . import outlets
                result["outlets"] = outlets.stats(db,now)
            result["scans"]=[list(r) for r in db.execute("""SELECT kind,state,count(*)
                FROM carrier_scan GROUP BY 1,2""")] if has(db,"carrier_scan") else []
    if cache is not None:
        cache.hour=stats
    if stage:
        stage("supply")
    result["hour"]=stats.summarize(now)
    if stage:
        stage("funnel")
    catalog=(cfg.get("supply") or {}).get("catalog_db")
    if catalog:
        result["history"]=history(folder/catalog,cfg["frontier"].get("providers",{}))
    if stage:
        stage("catalog")
    if followup and Path(followup).is_file():
        from . import corroboration
        if corroboration.location(followup).is_file():
            try:
                result["pool"] = corroboration.snapshot(followup, ledger_path, result["revision"], now=now)
            except (OSError, ValueError, sqlite3.Error):
                result["pool_missing"] = True
        if stage:
            stage("trust")
        with portal.readonly(followup) as db:
            if has(db,"targets") and has(db,"issue_points"):
                from .issue_windows import Targets
                targets = getattr(cache, "lead_window", None) or Targets()
                result["follow"] = targets.collect(db, now)
                if cache is not None:
                    cache.lead_window = targets
                if issues is None:
                    result["series"] = [list(r) for r in db.execute("""SELECT series,count(*),
                        sum(role='literal_web_address'),sum(units) FROM issue_points
                        WHERE processed>? AND processed<=? GROUP BY series ORDER BY 3 DESC,2 DESC,1 LIMIT 20""",
                        (now-HOUR,now))]
                else:
                    result["series"] = issues["series"]
    path=state/"rpc-times.json"
    if path.is_file():
        report=decode(path.read_bytes())
        if "all" in report:
            result["rpc"]=dict(report["all"],at=report.get("at"))
    result["free"]=shutil.disk_usage(root).free
    return result
