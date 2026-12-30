"""Submit only generated, paid, original-specific rules through the existing Frontier."""
import hashlib
import json
from contextlib import closing,contextmanager,ExitStack
from pathlib import Path
import time
import zlib
from urllib.parse import urlsplit

from .. import source_review, source_execution
from ..locking import collector_lock
from . import (cli,cloud,directory_feed,directory_forager as probes,directory_edition_flow as flow,
               directory_editions as editions,directory_pattern as patterns,directory_replay,
               historical_review as review,history,local,portal)
from .common import database,decode,fingerprint,require,save,sha,wire

H = probes.H
DB = probes.DB
FAMILY = "editionlist"
AUTHORITY = "Edition-specific directory, subject to original publication and scope review"


class Rules:
    RECIPE = patterns.RECIPE

    def __init__(self):
        self.approved = {}

    def issue(self,url):
        return url in self.approved

    def entries(self,url,body):
        rule=dict(self.approved[url])
        positions=rule.pop("verified_positions",None)
        expected=rule.pop("verified_fingerprint",None)
        entries=patterns.matches(url,body,rule)
        if positions is None:
            return entries
        allowed={tuple(p) for p in positions}
        result=[e for e in entries if tuple(e["selector"]["position"]) in allowed]
        require(len(result)==len(positions) and fingerprint(result)==expected,"changed verified subset")
        return result


def authorize(rules):
    # Process-local extension. The general edition service has no mutable host rule.
    review.PARSERS[FAMILY] = rules
    review.ROUTES[rules.RECIPE] = ("A5","review","dated-curated-site-list")
    editions.AUTHORITY[FAMILY] = AUTHORITY


def raw_at(url):
    return probes.INDEXES/("learned-"+fingerprint(url))/"index.json"


def paid(frontier,row):
    probes.check(row)
    url = row["url"]
    item = decode(raw_at(url).read_bytes())
    with portal.readonly(frontier) as db:
        raw,proof = directory_replay.verified_page(db,item)
        issued = db.execute("SELECT issued FROM discovery_attempts WHERE attempt_id=?",
                             (proof["attempt_id"],)).fetchone()[0]
    require(proof["provider"]==row["provider"] and proof["url"]==url and
            max(row["at"],row["first_seen"])<=issued,
            "unverified observation sequence")
    return raw,proof


def pretest(url,raw,rule,parser):
    """Require the native scanner to reproduce every accepted position on a second parse."""
    if not rule:
        return []
    parser.approved[url]=rule
    task = dict(schema=source_execution.SCHEMA, source_url=url,
                source_id=FAMILY+"-"+fingerprint(url)[:24],format="html",origin_family=FAMILY,
                contract="directory-"+FAMILY+"-v1",input=dict(bytes=len(raw),sha256=rule["sha256"]))
    _,data = source_execution.parse_bytes(task,raw)
    rows = review.proposals(task,raw,list(map(json.loads,data.splitlines())))
    if len(rows)!=rule["train"]+rule["holdout"]:
        # proposals() keeps only exact, unique native positions. A broken
        # reference cannot grant itself a date or veto an unrelated entry.
        if not rows:
            return []
        rule["verified_positions"]=[e["selector"]["position"] for e in rows]
        rule["verified_fingerprint"]=fingerprint(rows)
        require(parser.entries(url,raw)==rows,"unreproducible position subset")
    else:
        require(fingerprint(rows)==rule["selectors"],"native holdout failed")
    return rows


def publication_plan(plan,job):
    """Bind only new approvals to the verified publisher, document and year.

    The original-specific rule was reconstructed and matched against the
    worker's native positions before compilation. The writer preserves these
    witnesses and the numbered provider receipt in the existing award.
    """
    spec=plan["spec"]
    url=job["url"]
    year=spec["edition_year"]
    publication=plan["entries"][0]["witness"].get("publication")
    require(publication and publication.get("basis") and publication["host"]==urlsplit(url).hostname
            and spec["source_url"]==url,"no verified publication")
    for entry in plan["entries"]:
        w=entry["witness"]
        paid=w["original_verification"]
        require(w.get("publication")==publication and w["recipe"]==patterns.RECIPE
                and w["source_url"]==paid["url"]==url
                and w["input_sha256"]==paid["sha256"]==spec["input_sha256"]
                and paid["provider"]==job["provider"] and paid["attempt_id"]
                and w["original_url"]==entry["selector"]["reference"]
                and w["hostname"]==entry["selector"]["hostname"]
                and w["edition"].split("-")[0]==str(year),"mismatched publication witness")
    authority=f'{publication["host"]} / {publication["document"]} / {publication["basis"]} / {year}'
    return dict(plan,spec=dict(spec,source_authority=authority))


def enqueue(hub,queue,row,rule):
    url = row["url"]
    require(rule["publication"]["basis"] and rule["source"]==url and
            rule["publication"]["host"]==urlsplit(url).hostname,"unverified publication")
    item = dict(url=url,year=rule["edition"],index=url,index_sha256=rule["sha256"],rank=95)
    if rule.get("years"):
        item["years"]=rule["years"]
    job = directory_feed.prepare(hub,FAMILY,row["provider"],item,queue)
    require(not job[1],"has earlier history")
    task = job[0]["task_id"]
    with database(DB,write=True) as db:
        db.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)",
                   (url,time.time(),row["provider"],row["search"],row["card"]))
        db.execute("INSERT OR IGNORE INTO rules VALUES(?,?,?,?,?,?)",
            (url,rule["sha256"],sha(Path(patterns.__file__)),wire(rule),task,time.time()))
        stored = db.execute("SELECT rule,task FROM rules WHERE url=?",(url,)).fetchone()
        require(tuple(stored)==(wire(rule),task),"previous rule changed")
        stamp = db.execute("SELECT at FROM events WHERE url=?",(url,)).fetchone()[0]
    with database(hub.path,write=True) as db:
        hub.directory_registry.sync(db,hub)
        before = db.execute("SELECT enqueued FROM tasks WHERE task_id=?",(task,)).fetchone()
        require(not before or before[0]>=stamp,"prior delivery")
        accepted = hub.register(db,job)
        require(accepted["task_id"]==task and accepted["state"] in
                {"READY","LEASED","PRODUCED","DEFERRED"},"not a fresh task")
    return accepted


@contextmanager
def closing_context(owner):
    with ExitStack() as stack:
        clients = []
        def get(node):
            if not clients:
                hub = owner.index()
                _,queue,_ = stack.enter_context(history.inventory_databases(
                    node.path(node.values["supply"]["history"]),kind="recorded",
                    cache=hub.path.parent/"verified-history"))
                require(queue is not None,"missing prior receipts")
                clients.extend((hub,queue))
            return clients
        yield get


def _mentions(db):
    """Upgrade the disposable URL-only index atomically. Keep every paid revision."""
    columns = list(db.execute("PRAGMA table_info(original_mentions)"))
    legacy = columns and not any(col["name"] == "scanner" for col in columns)
    if legacy:
        db.execute("ALTER TABLE original_mentions RENAME TO previous_mentions")
    db.execute("""CREATE TABLE IF NOT EXISTS original_mentions(
               url TEXT, input_sha256 TEXT, attempt TEXT, hosts INTEGER, years INTEGER,
               positions BLOB, scanner TEXT, checksum TEXT,
               PRIMARY KEY(url,input_sha256,attempt)) WITHOUT ROWID""")
    if legacy:
        db.execute("""INSERT INTO original_mentions
                   SELECT url,input_sha256,attempt,hosts,years,positions,NULL,NULL FROM previous_mentions""")
        db.execute("DROP TABLE previous_mentions")


def observe(url,raw,proof):
    """Read the positions of this receipt only. The native replay still verifies the source."""
    require(proof["url"]==url and hashlib.sha256(raw).hexdigest()==proof["sha256"],"foreign observation")
    key = url, proof["sha256"], proof["attempt_id"]
    scanner = sha(Path(patterns.__file__))
    with database(DB,write=True) as db:
        _mentions(db)
        cached = db.execute("""SELECT positions,checksum FROM original_mentions
                           WHERE url=? AND input_sha256=? AND attempt=? AND scanner=?""",
                            (*key, scanner)).fetchone()
    if cached and hashlib.sha256(cached[0]).hexdigest() == cached[1]:
        return decode(zlib.decompress(cached[0]))
    hosts,years = patterns.observations(raw)
    data = dict(hosts=hosts,years={str(y):v for y,v in years.items()})
    indexes = zlib.compress(wire(data))
    with database(DB,write=True) as db:
        db.execute("""INSERT OR REPLACE INTO original_mentions VALUES(?,?,?,?,?,?,?,?)""",
                   (*key,len(hosts),len(years),indexes,scanner,hashlib.sha256(indexes).hexdigest()))
    return decode(zlib.decompress(indexes))


def process(owner,parser,context,candidates):
    node = cli.Node("frontier.json")
    release = sha(Path(patterns.__file__))
    with portal.readonly(owner.ledger) as db:
        prior = {tuple(r) for r in db.execute("SELECT year,hostname FROM discovery_seen")}
    with closing_context(owner) as access:
        for row in candidates:
            if probes.paused():
                break
            url = row["url"]
            try:
                raw,proof = paid(owner.frontier,row)
                observed = observe(url,raw,proof)
                rule,items = patterns.derive(url,raw,observed=observed)
                if not rule:
                    probes.update(row,"no_rule",release)
                    continue
                if not rule["publication"]["basis"]:
                    probes.update(row,"no_rule",release+":publisher_evidence_required:"+str(len(items)))
                    continue
                rows = pretest(url,raw,rule,parser)
                if not rows:
                    probes.update(row,"no_rule",release)
                    continue
                pairs = [(e["year"],e["selector"]["hostname"]) for e in rows
                         if patterns.direct_issue(e,e["year"]) is None]
                if not pairs:
                    probes.update(row,"filtered",release+":unbound or conflicting dated listing")
                    continue
                gap = [k for k in pairs if k not in prior and not context.index.contains(*k)]
                if not gap:
                    probes.update(row,"covered",release+":"+str(len(rows)))
                    continue
                context.index.verify_sources()
                result = enqueue(*access(node),row,rule)
                probes.update(row,"admitted",result["task_id"])
                print("admitted",row["provider"],rule["edition"],len(rows),len(gap),flush=True)
            except (ValueError,TypeError,OSError,KeyError,IndexError,UnicodeError,AttributeError) as exc:
                probes.update(row,"review_error",release+":"+type(exc).__name__+":"+str(exc))
                print("check failed",row["provider"],type(exc).__name__,str(exc)[:90],flush=True)


class NewFlow(flow.Flow):
    def __init__(self):
        super().__init__(H/"flow")
        self.results_path = H/"returns.json"
        self.store = probes.INDEXES
        self.rule_pin = sha(Path(patterns.__file__))

    def configure(self,parser):
        with database(DB) as db:
            self.limited_services = {name for name, in db.execute("SELECT provider FROM origins")}
            for url,raw in db.execute("SELECT r.url,r.rule FROM rules r JOIN prospects p USING(url) WHERE p.state='admitted'"):
                parser.approved[url] = decode(raw)

    def prepare(self, job, context):
        with database(DB) as db:
            row = db.execute("""SELECT p.*,o.provider,o.first_seen,r.task FROM prospects p JOIN origins o
                    USING(domain) JOIN rules r USING(url) WHERE p.url=? AND p.state='admitted'""",(job["url"],)).fetchone()
        require(row and row["provider"]==job["provider"] and job["family"]==FAMILY,"not a registered rule")
        with portal.readonly(self.frontier) as db:
            ticket = db.execute("SELECT task_id FROM attempts WHERE attempt_id=?",(job["aid"],)).fetchone()
            require(ticket and ticket[0]==row["task"],"wrong paid original")
        raw,proof=paid(self.frontier,row)
        # Pending tasks may predate publication binding. Re-assess only the
        # old positions on the same original. Never rewrite an adopted rule,
        # historical approval or already durable outbox.
        parser=review.PARSERS[FAMILY]
        old=parser.approved[job["url"]]
        if old.get("structure_version",1)<patterns.VERSION:
            keys={fingerprint([r["year"],r["selector"]]) for r in parser.entries(job["url"],raw)}
            current,rows=patterns.derive(job["url"],raw)
            kept=[r for r in rows if fingerprint([r["year"],r["selector"]]) in keys]
            if not kept or not current["publication"]["basis"]:
                self.update(job,"unmatched","legacy publication or position needs corroboration")
                return []
            parser.approved[job["url"]]=dict(current,
                verified_positions=[e["selector"]["position"] for e in kept],
                verified_fingerprint=fingerprint(kept))
            try:
                return super().prepare(job,context)
            finally:
                parser.approved[job["url"]]=old
        return super().prepare(job,context)

    def stage(self,job,context,packets,plans,stats,seen):
        bound=[publication_plan(p,job) for p in plans]
        return super().stage(job,context,packets,bound,stats,seen)


def feed(owner=None):
    owner = owner or NewFlow()
    owner.reserved.clear()
    parser = Rules()
    authorize(parser)
    owner.configure(parser)
    v = sha(Path(patterns.__file__))
    with database(DB) as db:
        candidates = db.execute("""SELECT p.*,o.provider,o.first_seen FROM prospects p JOIN origins o USING(domain)
               WHERE state='paid' OR (substr(detail,1,64)<>? AND
                 (state IN ('no_rule','covered','review_error') OR
                  (state='filtered' AND detail<>'no directory indication')))
               ORDER BY (state='paid') DESC,(instr(lower(p.url),'bookmark')>0) DESC,
                        score DESC,at DESC LIMIT 18""",(v,)).fetchall()
    if candidates:
        cfg = local._configuration(owner.inbox,cloud.settings(owner.root,
                           Path(owner.cfg["controller"]["baseline"]),owner.inbox.kind))
        with closing(source_review.ReviewContext(cfg,Path.cwd(),owner.home/"cache")) as ctx:
            active = decode((owner.root/"authority/frozen.json").read_bytes())
            require(not ctx.diagnostics and ctx.policy_sha256==active["policy_sha256"] and
                    ctx.binding==active["authority"] and ctx.rule_version==active["rule_version"],
                    "unverified live authority")
            process(owner,parser,ctx,candidates)
    config = decode((H/"initial.json").read_bytes())
    # Only replay the already paid source. No second path around provider clocks.
    result = owner.tick(False,True,20,config["at"],config["revision"],config["revision"])
    print(json.dumps(result),flush=True)
    return len(candidates)==18


def main():
    if not probes.paused():
        with collector_lock(H/"factory"):
            feed()
