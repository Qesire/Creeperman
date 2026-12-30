"""Reconcile station receipts against one immutable publication and a temporary export.

Run inside the recorded controller directory, with the station overlay first in
creeperman.d140.__path__. No network calls or mutations of production databases.
Only the protected quarantine and compact checkpoint are replaced on --save.
"""
from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from creeperman.baseline_index import BaselineIndex
from creeperman.competition_export import export
from creeperman.core import audit_binding, weights
from creeperman.d140 import directory_found as found
from creeperman.d140.directory_checkpoint import basis
from creeperman.d140.common import decode, fingerprint, require, save, sha
from creeperman.d140.portal import readonly
from frozen_reconciliation import audit


def released(home):
    versions = []
    for line in (home/"station-releases.jsonl").read_bytes().splitlines(keepends=True):
        if line.endswith(b"\n"):
            row = decode(line)
            if row["event"] == "active":
                versions.append(dict(at=row["at"], pin=row["qualification"]["pin"],
                                     tests=row["qualification"]["tests"], previous=row["previous"]))
    return versions


def _checked_station(station, frozen):
    """Keep physical work intact and recalculate only the income from accepted first receipts."""
    from creeperman.d140 import directory_engine, directory_fresh
    remove={(r["host"],r["year"]) for r in frozen["quarantine"]+frozen.get("uncredited",[])}
    approved, rejected = [], []
    for credit in station["credit_trace"]:
        if (credit["host"],credit["year"]) in remove:
            rejected.append(fingerprint(credit))
        else:
            approved.append(credit)
    if not rejected:
        return station, []
    engines = directory_engine.ENGINES
    start = station["baseline"]
    timeline = directory_fresh.windows(approved,start,station["at"])
    hours = timeline["hours"]
    require(len(hours)==len(station["hours"]), "different acceptance windows")
    for hour,work in zip(hours,station["hours"]):
        require(all(hour[k]==work[k] for k in ("start","end","closed")), "different acceptance clock")
        for field in ("channels","tasks","discovery_cohort","screening"):
            hour[field]=work[field]
        count = sum(v["receipts"] for k,v in hour["channels"].items() if k in engines)
        earned = Decimal(hour["unattended_in_hour"]["net_eed"])
        hour["resident_search_receipts_per_same_hour_eed"]=str(Decimal(count)/earned) if earned else None
        hour["transferred_out_eed"]="0"
    for credit in approved:
        if start<=credit["found"]<=credit["published"]<=station["at"]:
            h=hours[int((credit["found"]-start)//3600)]
            if credit["published"]>=h["end"]:
                h["transferred_out_eed"]=str(Decimal(h["transferred_out_eed"])+Decimal(credit["weight"]))
    return (dict(station,credit_trace=approved,net=directory_fresh.summarize(approved),
                 autonomous=directory_fresh.summarize([c for c in approved if c["engine"] in engines]),
                 **timeline),rejected)


def check_export(config, authority, pointer, station, frozen, directory):
    """Use only an existing verified baseline. A is the first-batch relation, not the input again."""
    base, review, model, cache = (Path(config[k]) for k in ("baseline","audit","model","baseline_index"))
    with BaselineIndex(base, audit_binding(review,model)[1], cache, build_if_missing=False) as index:
        index.verify_sources()
    destination = directory/"export"
    q = directory/"quarantine.json"
    q.write_text(json.dumps(frozen,default=str,sort_keys=True),encoding="utf-8")
    report = export([authority/pointer["ledger"]], base, review, model, destination,
                    baseline_index=cache, review_config=config, quarantine_path=q)
    require(report["review_policy_sha256"]==frozen["policy_sha256"] and
            report["input_sha256"]==[pointer["sha256"]], "wrong export inputs")
    keys = {(host,int(p.stem)) for p in (destination/"main").glob("*.txt")
            for host in p.read_text(encoding="ascii").splitlines()}
    held = {(r["host"],r["year"]) for r in frozen["quarantine"]}
    require(not keys.intersection(held), "quarantine leaked to main")
    require(all((r["host"],r["year"]) in keys for r in frozen.get("released",[])), "unverified release")
    model_weights = weights(model)
    for row in station["credit_trace"]:
        key = row["host"],row["year"]
        require(key in keys and Decimal(row["weight"]) == model_weights.get(key[0].rsplit(".",1)[-1],Decimal(0)),
                "missing or reweighted first credit")
    return dict(main=len(keys), held=len(held), routes=report["route_counts"],
                verified=len(station["credit_trace"]), files_sha256=hashlib.sha256(
                    json.dumps(report["files"],sort_keys=True).encode()).hexdigest())


def reconcile(station, authority, home, frozen):
    """Attach debit times and immutable identifiers without publishing raw hostnames."""
    hours=station["hours"]
    for hour in hours:
        hour["claimed_reports"]=Counter()
        hour["other_first_publications"]=Counter()
        hour["adopted_by_type"]=Counter()
        hour["approved_rules"]=0
    def window(at):
        if at is None or at<station["baseline"] or at>station["at"]:
            return None
        return hours[int((at-station["baseline"])//3600)]
    trace=[]
    counts=defaultdict(int)
    active={(r["host"],r["year"]):r for r in station["credit_trace"]}
    held={(r["host"],r["year"]) for r in frozen["quarantine"]+frozen.get("uncredited",[])}
    with readonly(authority/"ledger.sqlite") as ledger, readonly(home/"candidates.sqlite") as source, \
         readonly(Path("state/frontier/frontier.sqlite")) as frontier:
        for row in ledger.execute("""
                SELECT s.hostname,s.year,s.weight,p.created,j.revision,s.first_batch,min(r.record)
                FROM discovery_seen s JOIN source_reviewed_publication_batches j ON j.batch_id=s.first_batch
                JOIN source_reviewed_publications p ON p.revision=j.revision
                JOIN discovery_reviewed_records r ON r.batch_id=s.first_batch AND s.hostname=r.hostname AND s.year=r.year
                WHERE s.prior=0 AND j.revision>? AND j.revision<=? AND p.created<=?
                GROUP BY s.hostname,s.year""",
                (station["revision"],frozen["revision"],station["at"])):
            host,year,weight,at,rev,batch,record=row
            h=window(at)
            if not h:
                continue
            key=host,year
            if key in active:
                credit=active[key]
                require((rev,batch,at)==(credit["revision"],credit["batch"],credit["published"]) and
                        Decimal(weight)==Decimal(credit["weight"]), "first publication changed")
                counts[key]+=1
                continue
            reviewer=decode(record).get("reviewer")
            kind=("held" if key in held else "exact_cdx" if reviewer=="d140-exact-archive-v2"
                  else "printed" if reviewer=="D141/printed-site-v1" else "other")
            h["other_first_publications"][kind+"_keys"]+=1
            h["other_first_publications"][kind+"_eed"]+=Decimal(weight)
        require(all(counts[k]==1 for k in active), "first publication not unique")
        for task,created,rule in source.execute("SELECT task,created,rule FROM rules WHERE created<=?",
                                               (station["at"],)):
            h=window(created)
            if h:
                shapes=decode(rule)["shapes"]
                kind=("bookmark" if "dt/a[add_date]" in shapes else
                      "daily" if any(s.startswith("daily/") for s in shapes) else "list")
                h["approved_rules"]+=1
                h["adopted_by_type"][kind]+=1
        for at,cost in frontier.execute("""SELECT reported,cost FROM discovery_attempts
                WHERE provider GLOB 'directory-found-*' AND lane='pages' AND node_id='seeder'
                AND reported BETWEEN ? AND ?""",(station["baseline"],station["at"])):
            h=window(at)
            charge=decode(cost) if cost else {}
            h["claimed_reports"]["probe_reports"]+=1
            h["claimed_reports"]["probe_requests"]+=charge.get("requests") or 0
            h["claimed_reports"]["unknown"]+=int(bool(charge.get("unknown") or not cost))
        for c in sorted(active.values(),key=lambda r:(r["revision"],r["approval"],r["host"])):
            r=frontier.execute("""SELECT t.enqueued,a.issued,a.reported,a.attempt_id FROM batches b
                   JOIN attempts a ON a.attempt_id=b.attempt_id AND a.task_id=b.task_id
                   JOIN tasks t ON t.task_id=a.task_id
                   WHERE t.task_id=? AND b.batch_id=? AND a.outcome='complete' AND a.late=0 AND a.unknown=0""",
                   (c["task"],decode((authority/"edition-reviews"/c["approval"]/"approved.json").read_bytes())["batch"])).fetchone()
            require(r and c["found"]<=r[0]<=r[1]<=r[2]<=c["published"], "unbound delivery times")
            def digest(n):
                return sha(home/"cards"/f"{n:04d}.json") if n is not None else None
            trace.append(dict(first_search=c["first_search"],first_card_sha256=digest(c["first_search"]),
                search=c["search"],search_card_sha256=digest(c["search"]),position=c["card"],found=c["found"],
                approval=c["approval"],source_sha256=c["source_sha256"],channel=c["engine"] or "peers",
                task=c["task"],registered=r[0],issued=r[1],reported=r[2],attempt=r[3],
                batch=c["batch"],revision=c["revision"],published=c["published"],weight=c["weight"],
                year=c["year"],same_hour=window(c["found"]) is window(c["published"])))
    return trace


def checkpoint(*,persist=False,scratch=None):
    owner=found.NewFlow()
    home=found.H
    authority=owner.root/"authority"
    pointer=decode((authority/"current-reviewed.json").read_bytes())
    freeze=sha(authority/"frozen.json")
    station_raw=(home/"fresh.json").read_bytes()
    station=decode(station_raw)
    # Pin only the immutable file being exported. Publisher turnover must
    # not change the contents under the reader or discard a completed audit.
    # A hard link uses the same blocks and is removed with this scratch dir.
    with TemporaryDirectory(dir=scratch or home) as tmp:
        src=authority/pointer["ledger"]
        require(src.resolve().parent==authority.resolve() and not src.is_symlink()
                and src.name==pointer["ledger"],"unsafe publication name")
        link=Path(tmp)/src.name
        link.hardlink_to(src)
        require(sha(link)==pointer["sha256"],"changed publication file")
        # A release from the independent writer may postdate the last 90s
        # periodic measurement. Read a matching view, without rewriting history.
        with readonly(authority/"ledger.sqlite") as db:
            latest=db.execute("SELECT created FROM source_reviewed_publications WHERE revision=?",
                              (pointer["revision"],)).fetchone()
        require(latest,"publication timestamp unavailable")
        if station["at"]<latest[0]:
            from creeperman.d140 import directory_fresh
            from creeperman.d140.common import wire
            station=directory_fresh.report(persist=False)
            station_raw=wire(station)+b"\n"
        frozen=audit(station=station,snapshot=(pointer,link))
        require(frozen["ledger_sha256"]==pointer["sha256"]
                and frozen["program"]==station["program"]==sha(home/"program.json"), "different checkpoint snapshots")
        observed_basis=basis(station)
        station, excluded=_checked_station(station,frozen)
        config=found.local._configuration(owner.inbox,found.cloud.settings(
            owner.root,Path(owner.cfg["controller"]["baseline"]),owner.inbox.kind))
        result=check_export(config,Path(tmp),pointer,station,frozen,Path(tmp))
    trace=reconcile(station,authority,home,frozen)
    series={k:station[k] for k in ("baseline","at","hours","program","knowledge_sha256","delivery","net",
            "autonomous","previous_knowledge","states","outstanding_plans","searches","automatic_streak")}
    series.update(schema="d141.growth-checkpoint.v1", authority=pointer["authority"],freeze=freeze,
                  basis=observed_basis, export=result, revision=pointer["revision"],
                  evidence_generation=frozen["evidence_generation"], excluded_credit=excluded,
                  verified_credit_sha256=fingerprint(station["credit_trace"]),
                  ledger_sha256=pointer["sha256"],releases=released(home),peer_channel=station.get("peer_channel"),
                  station_sha256=hashlib.sha256(station_raw).hexdigest(),trace=trace)
    current=decode((authority/"current-reviewed.json").read_bytes())
    require(sha(authority/"frozen.json")==freeze and current["authority"]==pointer["authority"] and current["revision"]>=pointer["revision"]
            and (current["revision"]>pointer["revision"] or current==pointer)
            and station["program"]==sha(home/"program.json"), "publication changed or program advanced")
    # A historical observation may guide ranking. Never label it as a live export.
    series["superseded_at_completion"]=current!=pointer
    series["deferred_plans"]=station.get("deferred_plans",0)
    if persist:
        save(home/"frozen-audit.json",json.loads(json.dumps(frozen,default=str)),replace=True)
        save(home/"growth-checkpoint.json",json.loads(json.dumps(series,default=str)),replace=True)
    return series


if __name__=="__main__":
    import argparse
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--save",action="store_true")
    print(json.dumps(checkpoint(persist=cli.parse_args().save),default=str))
