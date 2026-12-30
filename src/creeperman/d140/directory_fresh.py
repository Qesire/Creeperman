"""New publisher accounting. A new fetch of a known domain never counts here."""
from collections import Counter,defaultdict
from decimal import Decimal
import json
from functools import lru_cache
from pathlib import Path
import time
from urllib.parse import urlsplit
from . import directory_outcomes as outcomes, pacing

from ..locking import collector_lock
from . import directory_attribution as attr,directory_feedback as feedback,directory_forager as probes,portal
from .common import decode,fingerprint,require,save,sha

H = probes.H
INDEX = probes.engine.INDEX
FRONTIER = Path("state/frontier/frontier.sqlite")
AUTHORITY = Path("state/consumer/authority")


def summarize(credits):
    return dict(host_years=len(credits), net_eed=str(sum((Decimal(c["weight"]) for c in credits),Decimal(0))),
                publishers=len({c["domain"] for c in credits}))


def windows(credits,start,now):
    """Only fully elapsed, disjoint hours are eligible for a streak."""
    records = []
    streak = hands_off = peak = 0
    for n in range(int((now-start)//3600)+1):
        lo,hi = start+3600*n,start+3600*(n+1)
        rows = [c for c in credits if lo<=c["published"]<hi and c["published"]<=now]
        fresh = [c for c in rows if lo<=c["found"]<=c["published"]]
        automatic = [c for c in fresh if c["engine"] in probes.engine.ENGINES]
        closed = now>=hi
        if closed:
            streak = streak+1 if Decimal(summarize(fresh)["net_eed"])>0 else 0
            hands_off = hands_off+1 if Decimal(summarize(automatic)["net_eed"])>0 else 0
            peak = max(peak,streak)
        records.append(dict(start=lo,end=hi,closed=closed,all_new=summarize(rows),
                            found_in_hour=summarize(fresh),unattended_in_hour=summarize(automatic),
                            delayed=summarize([c for c in rows if c["found"]<lo]),
                            peers_in_hour=summarize([c for c in fresh if c.get("peer")]),
                            assisted_in_hour=summarize([c for c in fresh if c["engine"] not in probes.engine.ENGINES
                                                        and not c.get("peer")])))
    return dict(hours=records,streak=streak,automatic_streak=hands_off,peak=peak)


def trace(now,initial,*,update_history=False):
    # First search appearance is fixed across unsuccessful candidates and resubmissions.
    earlier = probes.prior_domains()
    actions,accepted = [],{}
    peer_tasks,peer_links,peer_stats = {},{},{}
    pending_parents={}
    with portal.readonly(probes.DB) as db:
        wanted={row[0] for row in db.execute("SELECT search FROM events")}
        states=dict(db.execute("SELECT state,count(*) FROM prospects GROUP BY state"))
        peer_index=None
        from . import directory_peers
        initialized=bool(db.execute("SELECT 1 FROM sqlite_master WHERE name='peer_links'").fetchone())
        if initialized:
            peer_links={r["domain"]:dict(r) for r in db.execute("SELECT * FROM peer_links")}
            peer_stats=dict(domains=len(peer_links),states=dict(db.execute(
                "SELECT state,count(*) FROM prospects WHERE search IS NULL GROUP BY state")),
                scans=db.execute("SELECT count(*) FROM peer_scans WHERE digest IS NOT NULL").fetchone()[0])
            for site,obs in directory_peers.first_observations(db).items():
                if site not in peer_links or obs["first_seen"] < peer_links[site]["first_seen"]:
                    peer_links[site]=obs
        unscanned = not initialized or db.execute("""SELECT 1 FROM prospects p LEFT JOIN peer_scans s ON s.parent=p.url AND s.version=?
                WHERE p.search IS NOT NULL AND p.state IN ('paid','no_rule','covered','admitted')
                AND s.digest IS NULL LIMIT 1""",(directory_peers.SCAN,)).fetchone()
        if unscanned or None in wanted:
            peer_index=directory_peers.PeerSearch(H,INDEX,db,now=now,domain=probes.domain,
                                                  measure=(earlier,wanted))
            first,cards,per_search,engines = peer_index.totals
        else:
            first,cards,per_search,engines = outcomes.card_totals(
                probes.engine.bound_cards(H,INDEX),earlier,probes.domain,wanted)
        outcomes.cohorts(db,per_search)
        if unscanned:
            with portal.readonly(FRONTIER) as hub:
                pending_parents=directory_peers.unscanned(db,hub,peer_index,initialized=initialized)
        peer_stats.update(pending_publishers=len(pending_parents),pending_tasks=[])
        for r in db.execute("""SELECT e.*,o.domain,o.first_seen,r.task,r.sha,r.rule,p.at AS discovered
                 FROM events e JOIN origins o USING(provider) JOIN prospects p USING(url)
                 JOIN rules r USING(url) WHERE p.state='admitted' ORDER BY e.at"""):
            tag = r["domain"]
            if tag in earlier or r["provider"] in initial["providers"]:
                continue
            if r["search"] is None:
                try:
                    with portal.readonly(FRONTIER) as hub:
                        link=directory_peers.verify_link(H,INDEX,db,hub,dict(r,at=r["discovered"]),
                                                         now=now,domain=probes.domain,index=peer_index)
                    require(initial["at"]<=link["first_seen"]<=r["discovered"]<=r["first_seen"]<=r["at"]<=now,
                            "peer event time mismatch")
                except (OSError,ValueError,TypeError,KeyError,IndexError):
                    peer_stats.setdefault("unverified_tasks",[]).append(r["task"])
                    continue
                peer_tasks[r["task"]]=dict(r,peer=link)
                continue
            card = cards[r["search"]][r["card"]]
            require(probes.address(card)==r["url"] and probes.domain(urlsplit(r["url"]).hostname)==tag
                    and initial["at"]<=first[tag][0]<=r["discovered"]<=r["at"]<=now,
                    "discovery identity mismatch")
            if tag in peer_links and peer_links[tag]["first_seen"]<=first[tag][0]:
                # A later, genuine engine hit cannot reclassify a publisher
                # initially supplied by another directory.
                peer_tasks[r["task"]]=dict(r,peer=peer_links[tag])
                continue
            item = {k:r[k] for k in ("provider","search","card","url")}
            if r["url"]!=card["url"]:
                item.update(https_probe=True,card_url=card["url"])
            actions.append(dict(at=r["at"],approved=[item]))
            accepted[r["task"]] = dict(r)
    history = INDEX/"search-history.json"
    before = history.read_bytes()
    data = decode(before)
    searches = data["searches"]
    if pending_parents:
        for task,event in accepted.items():
            tag=event["domain"]
            if (first[tag][2] in probes.engine.ENGINES and searches[event["search"]]["engine"] in probes.engine.ENGINES
                    and any(site!=tag and at<=first[tag][0] for site,at in pending_parents.items())):
                peer_stats["pending_tasks"].append(task)
                event["peer_pending"]=True
    feedback.verified(searches,actions,H/"cards")
    with portal.readonly(FRONTIER) as src:
        result = attr.attribute(src,searches,actions,initial=initial["providers"],
                                now=now,direct_tasks=list(accepted))
    if update_history and searches!=result["searches"]:
        require(before==history.read_bytes(),"search history changed during attribution")
        save(history,dict(data,searches=result["searches"]),replace=True)
    sources = {k:v["objects"] for s in result["searches"] for k,v in
               s["attribution"]["providers"].items()}
    # Only direct, native/supplemental search cards reach the search journal.
    # The peer channel rejoins here for physical task and ledger accounting.
    accepted.update(peer_tasks)
    peer_stats["admissions"]=len(peer_tasks)
    stats = dict(searches=len(searches),cards=dict(engines),states=states,
                 peer_channel=peer_stats,
                 per_search=per_search, outstanding_plans=len(probes.engine.outstanding(searches)),
                 deferred_plans=len(probes.engine.deferred(searches)),
                 admissions=len(accepted),received=sum(sources.values()),providers=sum(n>0 for n in sources.values()))
    return first,accepted,searches,stats


def _literal(year,selector):
    return (year,selector["hostname"],selector["reference"],tuple(selector["position"]))


@lru_cache(maxsize=48)
def _recheck(url,source_hash,provider):
    # Approved editions and paid originals are immutable. Recompute the scope
    # under the running parser after each upgrade without changing old receipts.
    from . import directory_found as found,directory_replay,directory_pattern
    item=decode(found.raw_at(url).read_bytes())
    with portal.readonly(FRONTIER) as db:
        raw,proof=directory_replay.verified_page(db,item)
    require(proof["url"]==url and proof["sha256"]==source_hash and
            proof["provider"]==provider,"different paid source for scope audit")
    parsed=directory_pattern.qualified_entries(url,raw)
    return frozenset(_literal(e["year"],e["selector"]) for e in parsed)


def hold_reason(plan,entry,provider):
    from .directory_pattern import direct_issue
    reason=direct_issue(entry,plan["spec"]["edition_year"])
    if reason:
        return reason
    spec=plan["spec"]
    keys=_recheck(spec["source_url"],spec["input_sha256"],provider)
    if _literal(spec["edition_year"],entry["selector"]) not in keys:
        return "current_entry_scope_not_reproduced"


def credited(initial,first,accepted,searches,now,holds=None,*,pending=None):
    if not accepted:
        return []
    policy=decode((AUTHORITY/"frozen.json").read_bytes())["policy_sha256"]
    pointer=decode((AUTHORITY/"current-reviewed.json").read_bytes())
    with portal.readonly(AUTHORITY/"ledger.sqlite") as a:
        rows = list(a.execute("""SELECT c.approval,c.batch_id,s.hostname,s.year,s.weight,j.revision,p.created,
              json_extract(r.record,'$.review_policy_sha256')
              FROM discovery_seen s JOIN d140_edition_credit c ON c.batch_id=s.first_batch
              LEFT JOIN discovery_reviewed_records r ON r.batch_id=s.first_batch
                  AND r.hostname=s.hostname AND r.year=s.year
              JOIN source_reviewed_publication_batches j ON j.batch_id=c.batch_id
              JOIN source_reviewed_publications p ON p.revision=j.revision
              WHERE s.prior=0 AND j.revision>? AND j.revision<=? AND p.created BETWEEN ? AND ?
                AND c.source LIKE 'editionlist-%'""",(initial["revision"],pointer["revision"],initial["at"],now)))
    out,used,plans = [],set(),{}
    with portal.readonly(FRONTIER) as d:
        for key,batch,host,year,weight,rev,published,bound in rows:
            if key not in plans:
                folder = AUTHORITY/"edition-reviews"/key
                if not (folder/"settled.json").is_file():
                    continue
                plan = decode((folder/"approved.json").read_bytes())
                note = decode((folder/"settled.json").read_bytes())
                require(fingerprint(plan)==key==note["approval"] and note["settlement"]==batch and
                        note["batch"]==plan["batch"],"different credit")
                ticket = d.execute("""SELECT t.task_id,t.enqueued,t.provider,a.issued,a.reported,
                               json_extract(t.description,'$.source_url') AS url,r.bytes
                       FROM batches b JOIN attempts a ON a.attempt_id=b.attempt_id
                       JOIN tasks t ON a.task_id=t.task_id JOIN document_receipts r
                         ON r.attempt_id=a.attempt_id AND r.task_id=t.task_id
                       WHERE b.batch_id=? AND a.outcome='complete' AND a.requests>0 AND r.bytes>0
                       AND json_extract(r.binding,'$.url')=json_extract(t.description,'$.source_url')
                       AND a.late=0 AND a.unknown=0 AND a.reported<a.expires AND t.state='PRODUCED'
                       AND t.recovery_of IS NULL""",(plan["batch"],)).fetchone()
                if not ticket or ticket[0] not in accepted:
                    continue
                r = accepted[ticket[0]]
                require(r["at"]<=ticket[1]<=ticket[3]<=ticket[4]<=published
                        and r["provider"]==ticket[2] and r["url"]==ticket[5]==plan["spec"]["source_url"]
                        and r["sha"]==plan["spec"]["input_sha256"],"first-credit trace mismatch")
                plans[key]=(r,plan)
            r,plan = plans[key]
            require(year==plan["spec"]["edition_year"] and (host,year) not in used and
                    sum(e["selector"]["hostname"]==host for e in plan["entries"])==1,
                    "ambiguous new directory award")
            used.add((host,year))
            row=next(e for e in plan["entries"] if e["selector"]["hostname"]==host)
            reason=hold_reason(plan,row,r["provider"]) if bound==policy else "review_policy_not_bound"
            if reason:
                if holds is not None:
                    holds.append(dict(host=host,year=year,revision=rev,weight=str(weight),publisher=r["domain"],
                                      reason=reason,approval=key,batch=batch,source_sha256=plan["spec"]["input_sha256"]))
                continue
            detail={}
            if r.get("peer"):
                discovered=r["peer"]["first_seen"]
                source_query=effective=None
                detail=dict(peer=r["peer"])
            else:
                discovered,source_query,source_engine = first[r["domain"]]
                effective=searches[r["search"]]["engine"]
                if source_engine not in probes.engine.ENGINES or effective not in probes.engine.ENGINES:
                    effective="connected"
            if r.get("peer_pending"):
                if pending is None:
                    continue
                detail.update(peer_pending=True)
                effective=None
            target = pending if r.get("peer_pending") else out
            target.append(dict(published=published,revision=rev,domain=r["domain"],found=discovered,
                       first_search=source_query,engine=effective,search=r["search"],card=r["card"],
                       weight=str(weight),year=year,host=host,approval=key,batch=batch,
                       task=r["task"],source_sha256=plan["spec"]["input_sha256"],**detail))
    return out


def delivery(db,approved,now,online_s=None):
    """Show actual direct tasks. Budget availability does not promise a compatible idle worker."""
    states,blocked=Counter(),Counter()
    ready_due=budgeted=claimed=0
    used,available=set(),set()
    for key in approved:
        row=db.execute("""SELECT state,not_before,requests_max,bytes_max,provider
                       FROM tasks WHERE task_id=?""",(key,)).fetchone()
        if not row:
            continue
        state,due,requests,size,name=row
        states[state]+=1
        if db.execute("SELECT 1 FROM attempts WHERE task_id=? LIMIT 1",(key,)).fetchone():
            claimed+=1
        if state!="READY":
            continue
        if due>now:
            blocked["not_before"]+=1
            continue
        ready_due+=1
        policy,window,count,volume,pace,busy=db.execute(
                "SELECT policy,window,requests,bytes,next_epoch,busy_until FROM providers WHERE provider=?",
                (name,)).fetchone()
        rule=decode(policy)
        current=int(now//rule["window_seconds"])
        if current<window:
            blocked["clock"]+=1
            continue
        if current>window:
            count=volume=0
        left=pacing.ceiling(rule,"requests")-count
        if online_s is None:
            online_s=decode(Path("frontier.json").read_bytes())["frontier"]["discovery"]["online_s"]
        hint=db.execute("""SELECT remaining FROM provider_allowance WHERE provider=?
                        AND (reset_at>? OR (reset_at IS NULL AND updated>=?))""",
                        (name,now,now-online_s)).fetchone()
        if hint:
            left=min(left,hint[0])
        if left<requests or size>pacing.ceiling(rule,"bytes")-volume:
            blocked["requests" if left<requests else "bytes"]+=1
            continue
        if name in used:
            blocked["same_provider"]+=1
            continue
        used.add(name)
        budgeted+=1
        if max(pace or 0,busy or 0)>now:
            blocked["pacing"]+=1
        else:
            available.add(name)
    return dict(states=dict(states),claimed=claimed,ready_due=ready_due,with_quota=budgeted,
                origin_ready=len(available),blocked=dict(blocked))


def report(*,persist=True):
    initial = decode((H/"initial.json").read_bytes())
    with collector_lock(H/"search",wait=True):
        now=time.time()
        first,approved,queries,stats=trace(now,initial,update_history=persist)
    holds,pending=[],[]
    credits=credited(initial,first,approved,queries,now,holds,pending=pending)
    known=H/"knowledge-hosts.json"
    prior = set()
    if known.exists():
        knowledge = decode(known.read_bytes())
        require(knowledge["schema"]=="d141.historical-hosts.v1" and knowledge["sources"],
                "unknown historical publisher index")
        prior = {probes.domain(h) for h in knowledge["hosts"]}
    preexisting=[c for c in credits if c["domain"] in prior]
    credits=[c for c in credits if c["domain"] not in prior]
    prior_only=prior-probes.prior_domains()
    for site,(_,i,_) in first.items():
        if site in prior_only:
            stats["per_search"][str(i)]["new_domains"]-=1
    # A previous publisher can deliver a valid new edition without becoming
    # evidence that a query discovers new publishers. Count each domain once.
    for item in stats["per_search"].values():
        item["new_admissions"]=0
    counted=set()
    for record in approved.values():
        site=record["domain"]
        if site in prior or site in counted or record.get("peer") or record.get("peer_pending"):
            continue
        i=record["search"]
        if first[site][2] in probes.engine.ENGINES and queries[i]["engine"] in probes.engine.ENGINES:
            stats["per_search"][str(i)]["new_admissions"]+=1
            counted.add(site)
    timeline=windows(credits,initial["at"],now)
    with portal.readonly(FRONTIER) as db:
        direct=delivery(db,approved,now)
        outcomes.activity(timeline["hours"],queries,stats["per_search"],approved,db,credits,
                          probes.engine.ENGINES,now)
    by_source,by_search,by_shape = defaultdict(list),defaultdict(list),defaultdict(list)
    types={k:decode(r["rule"])["shapes"] for k,r in approved.items()}
    for c in credits:
        by_source[c["domain"]].append(c)
        if not c.get("peer"):
            by_search[str(c["search"])].append(c)
        shape=types[c["task"]]
        family=("bookmarks" if "dt/a[add_date]" in shape else
                "calendar" if any(s.startswith("daily/") for s in shape) else "links")
        c["format"]=family
        by_shape[family].append(c)
    out=dict(at=now,program=sha(H/"program.json"),knowledge_sha256=sha(known) if known.exists() else None,
             previous_knowledge=summarize(preexisting),baseline=initial["at"],revision=initial["revision"],**stats,net=summarize(credits),
             autonomous=summarize([c for c in credits if c["engine"] in probes.engine.ENGINES]),
             peer_credits=summarize([c for c in credits if c.get("peer")]),
             peer_pending=summarize(pending),peer_pending_trace=pending,
             excluded_published=holds,delivery=direct,credit_trace=credits,
             by_publisher={k:summarize(rows) for k,rows in by_source.items()},
             by_search={k:summarize(rows) for k,rows in by_search.items()},
             by_format={k:summarize(rows) for k,rows in by_shape.items()},
             rolling_hour=summarize([c for c in credits if c["published"]>now-3600]),
             unattended_by_format={k:summarize([c for c in rows if c["engine"] in probes.engine.ENGINES])
                                   for k,rows in by_shape.items()},
             same_hour_by_format={k:summarize([c for c in rows if c["engine"] in probes.engine.ENGINES
                                               and outcomes.same_hour(c,initial["at"])])
                                  for k,rows in by_shape.items()},
             **timeline)
    if persist:
        save(H/"fresh.json",out,replace=True)
    print(json.dumps(dict(searches=len(queries),net=out["net"],automatic_streak=out["automatic_streak"],
                          outstanding=stats["outstanding_plans"])),flush=True)
    return out


def main():
    with collector_lock(H/"metrics"):
        report(persist=True)
