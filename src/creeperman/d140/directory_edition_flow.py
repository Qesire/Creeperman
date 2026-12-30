"""Receipt-backed, incremental directory processing for the D140 controller.

The queue and advisory rankings are disposable. Only the existing writer
publishes credit. An interrupted run reuses its original approval identities.
"""
from __future__ import annotations

import argparse
import json
import shutil
import time
from collections import Counter, defaultdict
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

from .. import source_review
from ..locking import collector_lock
from . import (cloud, directory_editions as compiler, directory_feed, directory_prior, directory_replay,
               directory_returns, directory_watch, edition_awards, historical_review, local, portal)
from .common import database, decode, digest, fingerprint, require, save, sha, wire

DDL = """
CREATE TABLE IF NOT EXISTS jobs(
 aid TEXT PRIMARY KEY, provider TEXT, batch TEXT, family TEXT, url TEXT,
 pin BLOB, state TEXT, due REAL, tries INTEGER, detail TEXT, updated REAL);
CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY, last INTEGER);
CREATE TABLE IF NOT EXISTS daily_pass(aid TEXT PRIMARY KEY, release TEXT);
INSERT OR IGNORE INTO cursor VALUES(1,0);
CREATE INDEX IF NOT EXISTS next_job ON jobs(state,due);
CREATE TABLE IF NOT EXISTS decisions(aid TEXT PRIMARY KEY, payload BLOB, reported INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS todo(seq INTEGER PRIMARY KEY,aid TEXT UNIQUE,provider TEXT,signature TEXT);
"""
LABEL = "D140/receipt-bound-directory-automation-v1"


def permitted(family, url):
    parser = historical_review.PARSERS.get(family)
    return (family in compiler.AUTHORITY and parser is not None and
            historical_review.identify(url) == ("review_required", (parser.RECIPE,)))


def coverage(db):
    """The ledger owns proof selection. Legacy ledgers have no per-proof holds."""
    current = db.execute("SELECT 1 FROM sqlite_master WHERE type='view' AND name='discovery_covered'").fetchone()
    source = "discovery_covered" if current else "discovery_seen"
    return set(map(tuple,db.execute("SELECT year,hostname FROM " + source)))


def eligible(family, entry, year, index):
    """The edition compiler has already established family, receipt and year."""
    from .directory_pattern import direct_issue
    return direct_issue(entry,year) is None


def measure(ledger, now, since, first):
    """Use publication timestamps, positive first credit and exact decimal weights."""
    rows = ledger.execute("""SELECT s.year,s.weight,j.revision,p.created,c.source
       FROM source_reviewed_publications p JOIN source_reviewed_publication_batches j USING(revision)
       JOIN discovery_seen s ON s.first_batch=j.batch_id LEFT JOIN d140_edition_credit c USING(batch_id)
       WHERE p.created>? AND p.created<=? AND s.prior=0""", (min(now-3600,since),now)).fetchall()
    def total(seq):
        return dict(pairs=len(seq), eed=str(sum((Decimal(r[1]) for r in seq),Decimal(0))))
    return dict(at=now,hour=total([r for r in rows if r[3]>now-3600]),
                new=total([r for r in rows if r[2]>first and r[3]>since]),
                new_hour=total([r for r in rows if r[2]>first and r[3]>max(now-3600,since)]))


class Flow:
    def __init__(self, home):
        self.home = Path(home)
        self.home.mkdir(mode=0o700,parents=True,exist_ok=True)
        self.path = self.home/"flow.sqlite"
        self.cfg = decode(Path("controller.json").read_bytes())
        self.root = root = Path(self.cfg["state"])
        self.frontier = Path("state/frontier/frontier.sqlite")
        self.growth = Path("state/directory/growth/growth.sqlite")
        self.ledger = root/"authority/ledger.sqlite"
        self.approved = Path(self.cfg["controller"]["status"]).parent/"edition-approved"
        self.store = Path("private/cloud/directory-audit-dec29/originals")
        self.store.mkdir(mode=0o700,parents=True,exist_ok=True)
        self.inbox = SimpleNamespace(root=root,path=root/"inbox.sqlite",kind="recorded")
        self.pin = sha(root/"authority/frozen.json")
        self.prior = directory_prior.read(Path("state/directory/work-prior.json")).get("providers",{})
        self.hub = None
        self.settings = None
        self.reserved = set()
        require(self.cfg["data_kind"]=="recorded" and self.approved.is_dir() and
                not self.approved.is_symlink() and (root/"WRITER").is_file(), "inactive writer")
        with database(self.path, schema=DDL):
            pass

    def index(self):
        from . import cli, history
        if self.hub is None:
            node = cli.Node("frontier.json")
            hub = node.frontier()
            hub.directory_registry.refresh(hub)
            hub._learned_indexes = {}
            require(hub.require_history, "missing provider history")
            with history.inventory_databases(node.path(node.values["supply"]["history"]),
                    kind="recorded",cache=hub.path.parent/"verified-history") as (_,queue,pin):
                history.seed_provider_history(hub,queue,pin)
            self.hub = hub
        return self.hub

    def ingest(self):
        # Only the live receipt journal is authoritative. Keep a durable hole
        # for each item awaiting its complete acknowledged segment group.
        from . import directory_rulebook
        registry = decode(Path("state/directory/registry.json").read_bytes())
        hosts = {urlsplit(u).hostname for u in directory_rulebook.roots()}
        policies = dict(decode(Path("frontier.json").read_bytes())["frontier"]["providers"])
        policies.update({name:row["policy"] for name,row in registry["services"].items()})
        services = {name for name,policy in policies.items() if hosts.intersection(policy["hosts"])}
        if hasattr(self,"limited_services"):
            services = set(self.limited_services)
        with database(self.path) as db, portal.readonly(self.growth) as journal:
            last = db.execute("SELECT last FROM cursor").fetchone()[0]
            rows = journal.execute("""SELECT rowid,aid,provider,signature,objects,reviewed FROM debits
                              WHERE rowid>? ORDER BY rowid LIMIT 32768""",(last,)).fetchall()
            if rows:
                db.executemany("INSERT OR IGNORE INTO todo VALUES(?,?,?,?)",
                    [r[:4] for r in rows if r[4]==1 and r[5] is None and r[2] in services])
                db.execute("UPDATE cursor SET last=?",(rows[-1][0],))
        with database(self.path) as db:
            todo = db.execute("SELECT * FROM todo ORDER BY seq DESC LIMIT 2400").fetchall()
        pending, done = [], []
        with portal.readonly(self.frontier) as hub, portal.readonly(self.inbox.path) as box:
            for seq,aid,provider,signature in todo:
                row = hub.execute("""SELECT t.description FROM attempts a JOIN tasks t USING(task_id)
                    WHERE a.attempt_id=? AND a.outcome='complete' AND t.state='PRODUCED'
                    AND t.provider=? AND a.reported<a.expires AND NOT a.late AND NOT a.unknown""",
                    (aid,provider)).fetchone()
                if not row:
                    continue
                t = decode(row[0])
                k, url = t["origin_family"], t["source_url"]
                if not permitted(k,url) or t.get("contract")!="directory-"+k+"-v1":
                    done.append((seq,))
                    continue
                parts = directory_watch._parts(hub,aid)
                if not parts:
                    continue
                states = [box.execute("SELECT result FROM incoming WHERE batch_id=? AND state='PROCESSED'",
                                       (p["batch_id"],)).fetchone() for p in parts]
                if not all(states):
                    continue
                m = parts[0]["manifest"]
                require(m["task_id"]==t["task_id"] and m["attempt_id"]==aid, "wrong delivery")
                done.append((seq,))
                if any(decode(s[0]).get("gaps",0) for s in states):
                    pending.append((aid,provider,m["batch_id"],k,url,wire(m["binding"]["input"]),
                                    "pending",0,0,"",time.time()))
        with database(self.path,write=True) as db:
            db.executemany("INSERT OR IGNORE INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?,?)",pending)
            db.executemany("DELETE FROM todo WHERE seq=?",done)
        return len(pending)

    def update(self, job, state, detail, delay=0):
        with database(self.path,write=True) as db:
            db.execute("UPDATE jobs SET state=?,detail=?,due=?,tries=tries+1,updated=? WHERE aid=?",
                       (state,str(detail)[:245],time.time()+delay,time.time(),job["aid"]))

    def snapshot(self, job):
        return self.store/("learned-"+fingerprint(job["url"]))/"index.json"

    def acquire(self, job):
        if self.snapshot(job).is_file():
            return True
        hub = self.index()
        key = "learned-"+fingerprint(job["url"])
        hub._learned_indexes[key] = job["url"]
        hub._review_batch = key,job["batch"],decode(job["pin"])
        reader = directory_feed.Index(hub,self.store,key,job["provider"])
        try:
            if reader.review.exists():
                self.update(job,"blocked","publisher or policy")
                return False
            if reader.read(acquire=True):
                return True
            reason = getattr(reader,"wait_reason","deferred")
            delay = max(30.,float(getattr(reader,"wait",0) or 0),min(3600,30*2**min(7,job["tries"])))
            self.update(job,"pending",reason,delay)
            return False
        finally:
            hub._review_batch = None
            hub._learned_indexes.pop(key,None)

    def prepare(self, job, context):
        url, family = job["url"], job["family"]
        item = decode(self.snapshot(job).read_bytes())
        require(permitted(family,url) and item["url"]==url,"foreign directory item")
        with portal.readonly(self.frontier) as db:
            raw, proof = directory_replay.verified_page(db,item)
            parts = directory_watch._parts(db,job["aid"])
        require(proof["provider"]==job["provider"] and parts and parts[0]["batch_id"]==job["batch"],
                "different issuer or segment")
        calendar = None
        if dict(bytes=len(raw),sha256=proof["sha256"]) != decode(job["pin"]):
            if family != "philweb":
                self.update(job,"changed","original sha256 changed")
                return []
            from . import philweb_directory as awards
            day = awards.issue(url)[1]
            root = awards.ROOT if day.year >= 2000 else awards.BASE+"page/4/"
            key = "philweb" if root==awards.ROOT else "philweb-"+fingerprint(root)
            idx = Path("state/directory/indexes")
            path = next((idx/k/"index.json" for k in (key,"learned-"+fingerprint(root))
                         if (idx/k/"index.json").is_file()),None)
            require(path is not None,"missing paid calendar")
            with portal.readonly(self.frontier) as db:
                calendar = directory_replay.verified_page(db,decode(path.read_bytes()))
            require(calendar[1]["url"]==root,"wrong calendar")
        with portal.readonly(self.ledger) as db:
            seen = coverage(db)
        packets = directory_replay.packets_for(self.inbox,parts)
        try:
            plans, stats = compiler.compile_plans(packets, raw, context, self.pin, seen,
                                                 reviewer=LABEL,receipt=proof,calendar=calendar)
        except ValueError as exc:
            if calendar is None:
                raise
            self.update(job,"changed",str(exc))
            return []
        if not plans and (stats.get("baseline") or stats.get("accepted")):
            self.update(job,"covered",stats["matched"])
            return []
        if not stats.get("matched"):
            self.update(job,"unmatched","no dated listing")
            return []
        return self.stage(job,context,packets,plans,stats,seen)

    def retained_watch(self, job, ctx):
        """Try authenticated retained rows once per release, then fall back to a paid re-read."""
        from .watch_retained import Calendar
        if not hasattr(self,"watch_calendar"):
            self.watch_calendar = Calendar(self.frontier,"state/directory/indexes")
        calendar = self.watch_calendar.get(job["url"])
        if not calendar:
            return None
        with portal.readonly(self.frontier) as db:
            parts = directory_watch._parts(db,job["aid"])
        require(parts and parts[0]["batch_id"]==job["batch"],"incomplete daily receipt")
        packets = directory_replay.packets_for(self.inbox,parts)
        with portal.readonly(self.ledger) as db:
            seen = coverage(db)
        plans, stats = compiler.compile_plans(packets,None,ctx,self.pin,seen,reviewer=LABEL,
                                             receipt=None,calendar=calendar)
        if not stats["matched"]:
            return None
        if not plans:
            if stats.get("baseline") or stats.get("accepted"):
                self.update(job,"covered","paid calendar and retained entry")
                return []
            return None
        return self.stage(job,ctx,packets,plans,stats,seen)

    def stage(self, job, context, packets, plans, stats, seen):
        family = job["family"]
        selected, retained, pairs = [], [], set()
        for plan in plans:
            year = plan["spec"]["edition_year"]
            # A pending approval is neither B nor A. Persist overlapping
            # evidence separately so it cannot delay unrelated entries.
            ready, waiting = [], []
            for entry in plan["entries"]:
                pair = year,entry["selector"]["hostname"]
                if not eligible(family,entry,year,context.index):
                    retained.append(entry)
                elif pair not in pairs and pair not in seen:
                    (waiting if pair in self.reserved else ready).append(entry)
                    pairs.add(pair)
            for keep in (ready, waiting):
                if not keep:
                    continue
                proposal = dict(plan,entries=keep)
                packet = next(p for p in packets if p["job"]==plan["batch"])
                checked = edition_awards.decisions(packet,proposal,context,self.pin)
                require({(v["year"],v["hostname"]) for v in checked}==
                        {(year,e["selector"]["hostname"]) for e in keep} and
                        len(checked)==len(keep) and proposal["review_cost"]["wall_millis"]>0,
                        "non-reproducible edition")
                selected.append(proposal)
        context.index.verify_sources()
        require(sha(self.root/"authority/frozen.json")==self.pin,"policy changed")
        with database(self.path,write=True) as db:
            db.execute("INSERT INTO decisions(aid,payload) VALUES(?,?)",
                       (job["aid"],wire(dict(plans=selected,retained=retained,stats=stats))))
            db.execute("UPDATE jobs SET state=?,detail=?,updated=? WHERE aid=?",
                       ("outbox" if selected else "filtered",json.dumps(stats),time.time(),job["aid"]))
        self.reserved.update(pairs)
        return selected

    def publish(self):
        # Durable outbox precedes file publication. Retry exactly the same
        # request digest on interruption, including the measured review cost.
        with database(self.path) as db:
            rows = db.execute("""SELECT j.*,d.payload FROM jobs j JOIN decisions d USING(aid)
                             WHERE j.state='outbox'""").fetchall()
        # Rebuild temporary ownership from our actual outboxes on every
        # pass, including after restart. Never infer settlement from a lease.
        def keys(plan):
            return {(plan["spec"]["edition_year"], e["selector"]["hostname"])
                    for e in plan["entries"]}

        root = edition_awards.paths(self.inbox)
        held = self.approved.parent/"edition-held"

        def status(key):
            if (held/(key+".json")).exists():
                return "held"
            if (root/key/"settled.json").is_file():
                return "settled"
            if (self.approved/(key+".json")).is_file():
                return "active"
            return "ready"

        groups = [(job, [(fingerprint(p),p) for p in decode(job["payload"])["plans"]])
                  for job in rows]
        self.reserved.clear()
        for _, plans in groups:
            for key, plan in plans:
                if status(key) == "active":
                    self.reserved.update(keys(plan))

        requests = 0
        for job, plans in groups:
            blocked, complete = False, True
            for v, plan in plans:
                require(plan["freeze"]==self.pin and plan["spec"]["reviewer"]==LABEL,
                        "changed authority")
                path = self.approved/(v+".json")
                state = status(v)
                if state == "held":
                    blocked = True
                    continue
                if state == "settled":
                    continue
                complete = False
                if state == "ready":
                    pairs = keys(plan)
                    if not self.reserved.isdisjoint(pairs):
                        continue
                    # Even if another source has just settled, keep this
                    # independent witness. The writer alone computes first credit.
                    self.reserved.update(pairs)
                    save(path,plan)
                    requests += 1
                require(edition_awards._read_request(path)==plan,"conflicting edition outbox")
            if complete:
                self.update(job,"held" if blocked else "settled","writer receipt")
        return requests

    def feedback(self, after):
        totals, checked = defaultdict(Decimal),Counter()
        with database(self.path) as db:
            rows = db.execute("""SELECT j.aid,d.payload FROM jobs j JOIN decisions d USING(aid)
                              WHERE j.state='settled' AND d.reported=0""").fetchall()
            checked.update(dict(db.execute("""SELECT provider,count(*) FROM jobs WHERE
                state IN ('filtered','covered','unmatched','settled') GROUP BY provider""")))
        # Apply only published first credits. Keep one whole verified group per original.
        if rows:
            batches = {}
            for aid,payload in rows:
                for plan in decode(payload)["plans"]:
                    batches[plan["batch"]] = aid
            credits = [c for c in directory_returns.published(self.root,after) if c[0] in batches]
            if credits:
                prepared = directory_returns.prepare(self.growth,self.frontier,self.root,credits)
                directory_returns.apply(self.growth,prepared)
            with database(self.path,write=True) as db:
                db.executemany("UPDATE decisions SET reported=1 WHERE aid=?",[(r[0],) for r in rows])
        with portal.readonly(self.ledger) as db:
            sources = list(db.execute("""SELECT c.approval,s.weight,s.hostname FROM d140_edition_credit c
                       JOIN source_reviewed_publication_batches j USING(batch_id)
                       JOIN source_reviewed_publications p ON j.revision=p.revision
                       JOIN discovery_seen s ON s.first_batch=c.batch_id WHERE s.prior=0 AND j.revision>?""",
                       (after,)))
        names = {}
        conflicts = {}
        for key, weight, hostname in sources:
            if key not in names:
                plan = decode((edition_awards.paths(self.inbox)/digest(key)/"approved.json").read_bytes())
                names[key] = plan["entries"][0]["witness"].get("original_verification",{}).get("provider")
                if (hasattr(self,"limited_services") and names[key] in self.limited_services
                        and plan["entries"][0]["witness"]["recipe"]=="publisher-dated-links-v1"):
                    from .directory_fresh import hold_reason
                    conflicts[key]={e["selector"]["hostname"] for e in plan["entries"]
                                    if hold_reason(plan,e,names[key])}
            if names[key] and hostname not in conflicts.get(key,()):
                totals[names[key]] += Decimal(weight)
        report = {k:dict(eed=str(totals[k]),checked=checked[k]) for k in sorted(set(totals)|set(checked))}
        save(getattr(self,"results_path",Path("state/directory/edition-results.json")),dict(schema="d140.directory-prior.v1",
             providers=report),replace=True)
        return report

    def tick(self, acquire, commit, limit, since, revision, after):
        require(shutil.disk_usage(self.home).free>3000<<20,"controller reserve")
        sent = self.publish() if commit else 0
        report = self.feedback(after) if commit else {}
        added = self.ingest()
        with database(self.path) as db:
            candidates = db.execute("SELECT * FROM jobs WHERE state='pending' AND due<=?",(time.time(),)).fetchall()
            daily = db.execute("""SELECT j.* FROM jobs j WHERE state='pending' AND family='watchday'
                      AND NOT EXISTS(SELECT 1 FROM daily_pass p WHERE p.aid=j.aid AND p.release=?)
                      ORDER BY j.updated DESC LIMIT 64""",(self.rule_pin,)).fetchall() if commit else []
        # Replay paid originals first. Rotate across publishers, including cold providers.
        def rank(row):
            p = row["provider"]
            r = report.get(p,{})
            return (not self.snapshot(row).is_file(),
                    -directory_prior.quality(p,self.prior,{},r.get("eed",0),r.get("checked",0)),
                    row["tries"],-row["updated"])
        jobs = sorted(candidates,key=rank)
        settings = local._configuration(self.inbox,cloud.settings(self.root,
                        Path(self.cfg["controller"]["baseline"]),self.inbox.kind))
        started = time.monotonic()
        done = tries = 0
        cooling = set()
        replayed = 0
        if jobs or daily:
            with closing(source_review.ReviewContext(settings,Path.cwd(),self.home/"cache")) as ctx:
                freeze = decode((self.root/"authority/frozen.json").read_bytes())
                require(not ctx.diagnostics and ctx.policy_sha256==freeze["policy_sha256"]
                        and ctx.binding==freeze["authority"] and ctx.rule_version==freeze["rule_version"],
                        "different live review context")
                handled = set()
                for job in daily:
                    if (Path("PAUSE-directory").exists() or Path("STOP-directory").exists()
                            or time.monotonic()-started>70):
                        break
                    try:
                        plans = self.retained_watch(job,ctx)
                    except (OSError,ValueError,KeyError,TypeError,IndexError) as exc:
                        print("daily fallback",type(exc).__name__,str(exc)[:65],flush=True)
                        plans = None
                    with database(self.path,write=True) as db:
                        db.execute("INSERT OR REPLACE INTO daily_pass VALUES(?,?)",(job["aid"],self.rule_pin))
                    replayed += 1
                    if plans is not None:
                        handled.add(job["aid"])
                        if plans:
                            sent += self.publish()
                buckets = Counter()
                for job in jobs:
                    if job["aid"] in handled:
                        continue
                    if done>=limit or time.monotonic()-started>180:
                        break
                    if Path("PAUSE-directory").exists() or Path("STOP-directory").exists():
                        break
                    provider = job["provider"]
                    cached = self.snapshot(job).is_file()
                    if not cached and (not acquire or provider in cooling or tries>=14 or buckets[provider]>=1):
                        continue
                    try:
                        if not cached:
                            tries += 1
                            buckets[provider] += 1
                            if not self.acquire(job):
                                cooling.add(provider)
                                continue
                        done += 1
                        plans = self.prepare(job,ctx)
                        if plans and commit:
                            sent += self.publish()
                    except (ValueError,OSError,KeyError,TypeError,AttributeError,IndexError) as exc:
                        self.update(job,"error" if job["tries"]>=4 else "pending",
                                    type(exc).__name__+":"+str(exc),600)
                        cooling.add(provider)
                        print("check",job["family"],type(exc).__name__,str(exc)[:82],flush=True)
        if commit:
            sent += self.publish()
            self.feedback(after)
            from .directory_rulebook import failures
            with database(self.path) as db:
                issues = failures(db,self.rule_pin)
            save(self.home/"repairs.json",issues,replace=True)
        with database(self.path) as db:
            states = dict(db.execute("SELECT state,count(*) FROM jobs GROUP BY state"))
        with portal.readonly(self.ledger) as ledger:
            metric = measure(ledger,time.time(),since,revision)
        result = dict(ingested=added,checked=done,attempted=tries,requests=sent,states=states,
                      replayed=replayed,rules=getattr(self,"activation",None),**metric)
        save(self.home/"status.json",result,replace=True)
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--home",type=Path,required=True)
    parser.add_argument("--rule-pin")
    parser.add_argument("--acquire",action="store_true")
    parser.add_argument("--commit",action="store_true")
    parser.add_argument("--limit",type=int,default=24)
    parser.add_argument("--since",type=float,required=True)
    parser.add_argument("--revision",type=int,required=True)
    parser.add_argument("--feedback-after",type=int,required=True)
    args = parser.parse_args()
    with collector_lock(args.home/"automation"):
        flow = Flow(args.home)
        if args.commit:
            from . import directory_rulebook as rules
            program = rules.manifest()
            flow.rule_pin = args.rule_pin
            with database(flow.path,write=True) as db:
                count = rules.adopt(db,program,args.rule_pin)
            flow.activation = dict(pin=args.rule_pin,rerouted=count)
            if args.acquire:
                try:
                    directory = Path("state/directory")
                    flow.activation.update(rules.onboard(directory,program,flow.index()))
                except (ValueError,KeyError,OSError,TypeError) as exc:
                    flow.activation["discovery_error"] = type(exc).__name__+":"+str(exc)[:90]
        print(json.dumps(flow.tick(args.acquire,args.commit,args.limit,args.since,args.revision,args.feedback_after)),
              flush=True)


if __name__=="__main__":
    main()
