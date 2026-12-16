"""Source-only archival collection. Verify plaintext offsets before durable commit. No target host access."""
from pathlib import Path
import msvcrt,sqlite3,zlib,time,hashlib,json,shutil,collections,sys,os,re,concurrent.futures

import policy62
if __name__=='__main__':policy62.low_priority()

import merge,broad,cycle
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'discovery14'))
import archive_lane
from creeperman.recall_memory import SortedHosts,slots,available,verified_keys
def read_json(path):return json.loads(path.read_bytes())
from continue_ocr import explicit,atomic
from merge import encode,key,eed,HOST_RE
G=cycle.dir
spool=G/'discovery'
def remote_ids():
    # D24, D33 and D46 also extract just this function via ast. Keep it self-contained.
    # Only decoded, immutable IDs survive. Always reopen and hash every assignment.
    previous=getattr(remote_ids,'_verified52',{})
    current={}
    def verified(path,seal,error,extension=False):
        raw=path.read_bytes()
        digest=hashlib.sha256(raw).hexdigest()
        expected=path.stem if extension else seal.read_text().strip()
        if digest!=expected or (extension and path.is_symlink()):
            raise ValueError(error)
        rows=previous.get(digest)
        if rows is None:
            rows=tuple(r['id'].casefold() for r in map(json.loads,raw.splitlines()))
        current[digest]=rows
        return rows
    p=Path(__file__).resolve().parents[1]/'discovery17/assigned.jsonl'
    if not p.is_file():
        remote_ids._verified52={}
        return set()
    ids=set(verified(p,p.with_suffix('.sha256'),'cloud assignment changed'))
    other=p.with_name('aws-assigned.jsonl')
    if other.exists():
        ids.update(verified(other,other.with_suffix('.sha256'),'AWS assignment changed'))
    directory=p.parents[1]/'discovery20/reserve/released'
    for shard in directory.glob('*.jsonl'):
        extra=verified(shard,None,'cloud extension changed',True)
        if not extra or len(set(extra))!=len(extra) or ids.intersection(extra):
            raise ValueError('overlapping cloud extension')
        ids.update(extra)
    # Publish only after the entire set passes. Return a new set, never cached membership.
    remote_ids._verified52=current
    return ids

from creeperman.recall_lifecycle import SourceLedger
from creeperman.recall_velocity import select, web_priority, mixed_batch, title_rank
from creeperman.recall_editions import date_warnings,publication_year
def warnings(r):
    return date_warnings(r['edition'],r['year'],r.get('publication',''),r.get('volume',''))
bonus=collections.Counter()
import itertools
from creeperman.recall_density import clustered
def rank_edition(obs):
    nearby=clustered(obs)
    for r in obs:
        k=key(r)
        if r.get('support_only') or warnings(r):continue
        if k in nearby or not archive_lane.usable_hint(r):
            bonus[r['series']]-=int(merge.weight(k)*10000)
        else:observe(r)
    return len(nearby)
def observe(r):
    if not r.get('support_only') and not warnings(r):
        web_priority(bonus,r,int(merge.weight(key(r))*10000))
def _local_batch52():
    """Reuse the pure ID/series match, keeping every live ranking input and order."""
    from functools import lru_cache
    from types import FunctionType
    from creeperman import recall_velocity as policy
    # Only the audited affinity implementation depends exclusively on these two fields.
    try:
        if hashlib.sha256(Path(policy.__file__).read_bytes()).hexdigest()!='e83b3289f74d2cf71c50cdd94ae82ea76700ff6bd5a734ebd1c54ca67f3491a0':
            return policy.mixed_batch
    except (OSError,TypeError):
        return policy.mixed_batch
    score=policy.affinity
    @lru_cache(maxsize=32768)
    def by_title(ident,series):
        return score((ident,series))
    # Rebind the two unmodified functions only in this worker. The imported module
    # and other users keep the original functions. Never cache a row or batch.
    scope=dict(vars(policy),affinity=lambda row:by_title(row[0],row[1]))
    scope['select']=FunctionType(policy.select.__code__,scope)
    return FunctionType(policy.mixed_batch.__code__,scope)

_choose52=_local_batch52()
def select_batch(candidates,learning,limit):
    return _choose52(candidates,learning,bonus,limit)
from creeperman.recall_flow import AdaptiveWindow
from ocr_availability import MetadataCooldown, observe as observe_fetch
from creeperman.recall_catalog import read_timeout
from creeperman.recall_refresh import TOPICS,query,merge_page
from worker_recovery import read_attempts, RetrySchedule, run_lanes, REFUSALS
recover=set()
addition={}
def catalogues(schedule,topics):
    # Keep previous issue plans immutable. The live queue only receives validated new ids.
    skip=set(schedule)
    local=Path(__file__).resolve().parent
    skip.update(x[0] for x in json.loads((local/'periodicals/schedule.json').read_bytes()))
    skip.update(x.stem[3:] for x in (local/'dirs').glob('ia_*.txt'))
    skip.update(x.name[:-9] for x in (local/'periodicals').glob('*.ocr.json'))
    for k in json.loads((local/'released.json').read_bytes()):
        if k.startswith('dirs\\ia_'):skip.add(k.rsplit('\\',1)[-1][3:-4])
        if k.startswith('periodicals\\'):skip.add(k.rsplit('\\',1)[-1][:-4])
    reports=json.loads((spool/'live-catalogues.json').read_bytes()) if (spool/'live-catalogues.json').exists() else {}
    for topic in topics:
        if (G/'stop').exists() or cycle.index.stop.is_set():return
        label='q_live_'+topic
        cycle.index.local.read_seconds=22
        cycle.index.local.failure=''
        try:
            raw=cycle.index.cached(label,query(topic))
            if raw is not None:
                receipt=json.loads((G/(label+'.json')).read_bytes())
                rows=merge_page(topic,raw,receipt,skip)
                docs=json.loads(raw)['response']['docs']
                for _,_,m in rows:m['resource_title']=title_rank(docs[m['doc_index']].get('title',''))
                addition.update((r[0],r) for r in rows)
                skip.update(r[0] for r in rows)
                page=json.loads(raw)['response']
                reports[topic]=dict(receipt,unique=len(rows),received=len(page['docs']),found=page['numFound'])
                atomic(spool/'live-catalogues.json',encode(reports))
                print('EXPAND',topic,len(rows),len(addition),flush=True)
            else:print('QUERY',topic,cycle.index.local.failure,flush=True)
        except Exception as err:print('QUERY_ERROR',topic,type(err).__name__,flush=True)
        yield topic

plan_cache={}
def plan():
    # Cache only the four signed inputs. New catalogue pages are applied immediately.
    sources=[G/(x+'.json') for x in ('schedule','extra_schedule','extended_schedule','catalogue_schedule')]
    sources.append(spool/'catalogue-index.json')
    token=tuple((p.stat().st_size,p.stat().st_mtime_ns) if p.exists() else None for p in sources)
    if token in plan_cache:return plan_cache[token] | addition
    out={}
    for name in ['schedule','extra_schedule','extended_schedule','catalogue_schedule']:
        p=G/(name+'.json')
        if not p.exists():continue
        raw=p.read_bytes()
        if name=='catalogue_schedule':
            if val(raw)!=json.loads((spool/'catalogue-index.json').read_bytes())['sha256']:
                raise ValueError("changed query plan")
        for r in json.loads(raw):
            if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]*',r[0]) or r[0].endswith('.'):continue
            out.setdefault(r[0],r)
    plan_cache.clear()
    plan_cache[token]=out
    return out | addition
def val(b):
    return hashlib.sha256(b).hexdigest()
from creeperman.recall_crosscheck import issue_rows
from creeperman.recall_buffer import EvidencePool
index65_live=None
def member65(y,h):
    if index65_live is not None:return index65_live.contains(y,h)
    return merge.lookup(merge.maps[y],h)[1]
def tokens(b,r,known):
    return issue_rows(b,r,known,member65,explicit,broad.rx,broad.labels,HOST_RE)

def ingest(ledger,row,known,elapsed,learning):
    name,series,_=row
    if ledger.has(name):
        ledger.release(name)
        return
    f=G/(name+'.ocr')
    data=json.loads(f.with_suffix('.meta').read_bytes())['metadata']
    if publication_year(data.get('date')) is None:
        print('DATE_UNCLEAR',name,flush=True)
        return 'date_unclear'
    b,_,_,r=next(broad.blocks(f))
    if not r['source_url'].startswith('https://archive.org/download/'+name+'/') or r['date_url']!='https://archive.org/metadata/'+name:
        raise ValueError('URL does not match edition')
    r.update(series=series,publication=str(data.get('title','')),verified='sha256+literal_offset',
             rule='literal-publication-v2',seconds=round(elapsed,3))
    if data.get('volume'):r['volume']=str(data['volume'])[:96]
    if warnings(r):
        r.update(flags=warnings(r),year_evidence_for_target=False)
    if 'query_sha256' in row[2]:
        r.update(catalogue_sha256=row[2]['query_sha256'],catalogue_row=row[2]['doc_index'])
    if name in recover:r['transport_recovery']=True
    pending=set()
    class Known:
        def __contains__(self,k):return k in known or k in pending
        def add(self,k):pending.add(k)
    obs=list(tokens(b,r,Known()))
    r['support_count']=len(obs)-len(pending)
    r['net_units']=int(merge.D(eed(pending))*10000)
    ledger.commit(name,r,obs)
    known.update(pending)
    if warnings(r):bonus[r['series']]-=r['net_units']
    repeats=rank_edition(obs)
    if repeats:print('DENSE',name,repeats,flush=True)
    if elapsed:
        info=learning.setdefault(series,dict(issues=0,eed=0,seconds=0))
        info['seconds']=info.get('seconds',info['issues']*5)+elapsed
        info['issues']+=1
        info['eed']=float(info['eed'])+r['net_units']/10000
def issue_totals(ledger):
    """Read a consistent SourceLedger summary, reusing a fully released prefix.

    A completed commit inserts one issue, n observations and updates freed once.
    Never persist counters. A new connection, external writer, rollback, pending
    release, changed tail identity or unexpected write count forces a full scan.
    """
    db=ledger.db
    previous=getattr(ledger,'_ocr_totals_v1',None)
    ledger._ocr_totals_v1=None
    nested=db.in_transaction
    db.execute('SAVEPOINT ocr_summary')
    try:
        version=db.execute('PRAGMA data_version').fetchone()[0]
        changes=db.total_changes
        high=db.execute('SELECT coalesce(max(rowid),0) FROM issues').fetchone()[0]
        def stamp(rowid):
            return db.execute('SELECT id,n,sha,finished,size,freed,meta FROM issues WHERE rowid=?',
                              (rowid,)).fetchone()
        def scan(after,initial):
            n,amount,x,free,units,support=initial
            sql='SELECT size,n,freed,meta FROM issues'
            rows=db.execute(sql) if after is None else db.execute(sql+' WHERE rowid>? ORDER BY rowid',(after,))
            for size,obs,released,raw in rows:
                info=json.loads(raw)
                n+=1
                amount+=size
                x+=obs
                free+=released
                units+=info['net_units']
                support+=info.get('support_count',0)
            return n,amount,x,free,units,support
        current=None
        if previous and not nested:
            conn,epoch,writes,last,tail,old=previous
            if (conn is db and epoch==version and high>=last and changes>=writes
                    and stamp(last)==tail):
                if high==last and changes==writes:
                    current=old
                elif high>last:
                    delta=scan(last,old)
                    if (delta[0]-old[0]==high-last and delta[1]==delta[3]
                            and changes-writes==2*(high-last)+delta[2]-old[2]):
                        current=delta
        if current is None:
            current=scan(None,(0,0,0,0,0,0))
        if not nested and high>0 and current[1]==current[3]:
            token=(db,version,changes,high,stamp(high),current)
        else:
            token=None
    finally:
        db.execute('RELEASE SAVEPOINT ocr_summary')
    ledger._ocr_totals_v1=token
    return current

def stats(ledger,learning):
    n,amount,x,free,units,support=issue_totals(ledger)
    state=dict(issues=n,bytes=amount,keys=x-support,observations=x,supports=support,eed=f'{units/10000:.4f}',released=free,at=int(time.time()),source_base='cumulative, read verified-cloud.json for the last published cursor')
    try:
        with EvidencePool(spool/'corroboration.sqlite3',timeout=0.5) as pool:
            drained=pool.sync_ocr(ledger.db)
            state['pool_cursor']=drained['cursor']
            state['pool_batch_added']=drained['added']
            state['pool_batch_changed']=drained['changed']
            atomic(spool/'buffer.json',encode(dict(pool.summary(),at=state['at'])))
    except Exception as exc:
        # Durable receipts are in source-ledger. Retry from the last committed cursor.
        print('POOL_RETRY',type(exc).__name__,str(exc)[:96],flush=True)
    atomic(spool/'stream.json',encode(state))
    atomic(spool/'learned.json',encode(learning))
    print('STREAM',state,flush=True)
def freeze(ledger):
    raw=b''.join(encode(r) for r in ledger.rows() if not r.get('support_only'))
    sha=val(raw)
    file='observations-'+sha[:16]+'.jsonl'
    atomic(spool/file,raw)
    atomic(spool/'latest.json',encode(dict(keys=len(raw.splitlines()),sha256=sha,file=file,at=int(time.time()),snapshot='stream_sqlite')))
    print('frozen',file,len(raw.splitlines()))
def fetch(row,refresh_digest=None):
    start=time.monotonic()
    cycle.index.local.read_seconds=read_timeout(row[0] in recover)
    cycle.index.local.failure=''
    try:cycle.fetch.get_ocr(row,refresh_digest=refresh_digest,collector=True)
    except Exception as err:print('FETCH',row[0],type(err).__name__,flush=True)
    return time.monotonic()-start,cycle.index.local.failure
"""Injected into the Windows collector. Keep expired negative reviews finite without excluding them."""
def thin106(learning,promoted):
    # Only observed outcomes count. Keep independently productive URL series,
    # unfamiliar sources and small pilots. A single score does not rescue
    # thousands of barren attempts.
    out=set()
    for series,h in learning.items():
        n=h.get('issues',0)+h.get('misses',0)
        if n>=100 and float(h.get('eed',0))<.01*n and series not in promoted:
            out.add(series)
    return out

def focus106(pool,thin,misses,retries,now,flow):
    # Rows remain in the immutable plan and can recover through new samples.
    # Old negative probes don't count as usable supply, even when now due.
    usable=[];cold=[];expired=[]
    for row in pool:
        k,series,_=row
        if series in thin:
            cold.append(row)
        elif k in misses.events and k not in retries.timeouts and now>=misses.events[k]['at']+86400:
            expired.append(row)
        else:usable.append(row)
    flow.update(usable106=len(usable),cold106=len(cold),negative106=len(expired),
                series106=len({x[1] for x in usable}))
    return usable,cold,expired

def probe106(cold,now,flow):
    if not cold or now<flow.get('next_probe106',0):return []
    # Rotate across weak series, preserving a low-cost chance to recover.
    names=sorted({r[1] for r in cold})
    i=flow.get('probes106',0)
    pick=names[i%len(names)]
    rows=[r for r in cold if r[1]==pick]
    flow.update(next_probe106=now+120,probes106=i+1)
    return [rows[(i//len(names))%len(rows)]]

def choose52(pool,slots,misses,retries,now,state,choose,rank,sample):
    # The caller already enforced readiness, verified assignment, holds and retry eligibility.
    # Due transport retries retain full access to normal scheduling.
    expiries=misses.events
    old={k:v['at'] for k,v in expiries.items()
         if k not in retries.timeouts and now>=v['at']+86400}
    normal=pool
    probe=[]
    if old:
        normal=[];due=[]
        for row in pool:
            (due if row[0] in old else normal).append(row)
        if len(normal)<slots:
            normal=pool
        elif due:
            state['batches_with_backlog']+=1
            # One place per four full batches while there is a supply of new work.
            # Retain both transport retry positions, including on short final batches.
            if slots==10 and state['batches_with_backlog']%4==0:
                taken={x[0].casefold() for x in normal}
                candidate=min((r for r in due if r[0].casefold() not in taken),
                              key=lambda r:(old[r[0]],r[0]),default=None)
                if candidate is not None:probe=[candidate]
        state['last_expired']=len(due)
    else:state['last_expired']=0
    retry=choose([x for x in normal if x[0] in retries.timeouts],min(2,slots))
    selected=rank(normal,retry,slots-len(probe),sample,choose)+probe
    if len(selected)>slots or len({x[0].casefold() for x in selected})!=len(selected):
        raise ValueError('duplicate or overflow in selected work')
    state['expired_selected']+=sum(x[0] in old for x in selected)
    state['selected']+=len(selected)
    state['batches']+=1
    return selected

def main(ledger):
    if sys.argv[1]=='freeze':
        freeze(ledger)
        return
    handle=(spool/'collector.lock').open('a+b')
    handle.seek(0)
    msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
    handoff=G/'stop'
    if os.path.lexists(handoff):return
    workers=policy62.ceiling(policy62.reading(),active=False)
    if not workers:return 75
    window=policy62.Control()
    capacity=window.capacity
    def pressure():
        return capacity()==0
    merge.maps={year: SortedHosts(Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')/(str(year)+'.txt')) for year in range(1996,2002)}
    merge.lookup=lambda source,host:source.lookup(host)
    try:
        receipt=read_json(spool/'verified-cloud.json')
        version=receipt['version']
        if not re.fullmatch('export[0-9]+',version):raise ValueError('bad snapshot')
        summary=read_json(merge.P/'ledger/summary.json')
        feed=read_json(merge.W/'guardrail/cross/feed/summary.json')
        known=verified_keys(merge.P/'ledger/all.csv',summary,feed,receipt)
        if receipt!=read_json(spool/'verified-cloud.json'):return 76
    except (FileNotFoundError,ValueError,KeyError) as exc:
        print('WAIT_FOR_CSV',str(exc),flush=True)
        return 76
    print('LOW_MEMORY',len(known),workers,available(),flush=True)
    ledger.resume()
    from incoming64 import SeriesYears
    years91=SeriesYears(ledger.db)
    for rowid,b in ledger.db.execute('select rowid,meta from issues order by rowid'):
        prior=json.loads(b)
        years91.seed(rowid,prior)
        if warnings(prior):bonus[prior['series']]-=prior['net_units']
    repeated=0
    for _,edition in itertools.groupby(ledger.rows(),key=lambda a:a['edition']):
        if pressure():return 75
        rows=list(edition)
        known.update(map(key,rows))
        repeated+=rank_edition(rows)
    print('DENSE_HISTORY',repeated,flush=True)
    history=spool/'learned.json'
    learning=json.loads((history if history.exists() else G/'yield.json').read_bytes())
    schedule=plan()
    # Load verified live catalogues before replaying local files, including compact date editions.
    cached=[t for t in TOPICS if (G/('q_live_'+t)).is_file() and (G/('q_live_'+t+'.json')).is_file()]
    list(catalogues(schedule,cached))
    import ocr_supplement
    reserve = ocr_supplement.Reserve()
    try:
        extra, sample = ocr_supplement.load(plan(), remote_ids())
        addition.update(extra)
        print('SUPPLEMENT33',len(extra),len(sample),flush=True)
    except (OSError, ValueError, TypeError, KeyError, ImportError) as err:
        sample = ()
        print('SUPPLEMENT33_SKIPPED',type(err).__name__,flush=True)
    from reserve63 import load63
    assigned63=remote_ids()
    chosen63=load63(plan(),assigned63,(k for k, in ledger.db.execute('select id from issues')))
    addition.update(chosen63)
    print('RESERVE63',len(chosen63),flush=True)
    from promote64 import Promote64
    from incoming64 import Feed
    promoter64=Promote64()
    from creeperman.recall_recent_yield import RecentYield
    recent67=RecentYield(ocr_supplement,learning)
    incoming=Feed()
    incoming.years91=years91
    addition.update(promoter64.restore(plan(),assigned63,(k for k, in ledger.db.execute('select id from issues')),G))
    incoming.update(addition,plan(),assigned63,{k for k, in ledger.db.execute('select id from issues')},time.time(),boot=True)
    del assigned63,chosen63
    schedule=plan()
    lane=archive_lane.Lane(cycle.index)
    lane.max_expanded=64*2**20
    attempts=G/'attempts.jsonl'
    events=read_attempts(attempts)
    log=G/'20261212-160615.log'
    logs=log.read_text(encoding='utf8',errors='ignore').splitlines() if log.is_file() else []
    retries=RetrySchedule(events,logs)
    misses=MetadataCooldown(G,events)
    recover.clear()
    now=time.time()
    recover.update(k for k in retries.timeouts if retries.ready(k,now))
    print('SCHEDULE',len(schedule),'retry timeouts',len(recover),flush=True)
    def commit(row,seconds):
        try:
            status=ingest(ledger,row,known,seconds,learning)
            if status=='date_unclear':retries.blocked.add(row[0])
            return status
        except Exception as e:
            print('RETAIN',row[0],type(e).__name__,str(e)[:90],flush=True)
    for i,p in enumerate(sorted(G.glob('*.ocr')),1):
        if p.stem in schedule:
            commit(schedule[p.stem],0)
            if i%50==0:stats(ledger,learning)
    stats(ledger,learning)
    paused=False
    def stopped():
        nonlocal paused
        if pressure():paused=True
        return paused or cycle.index.stop.is_set() or os.path.lexists(handoff) or shutil.disk_usage(G).free<=512*2**20
    refresh=iter(())  # D64 new pages always pass through the common allocation registry.
    def run_fetch(row):
        if row[1]=='__public_posts__':return lane.fetch(row[2])
        return fetch(row,misses.refresh_digest(row[0],time.time()))
    remaining=int(sys.argv[1])
    flow52=dict(batches=0,batches_with_backlog=0,expired_selected=0,selected=0,
                before_commit=0,commit_overlap_window_ms=0,selection_ms=0)
    dispatch52={'ready':False}
    from scale65 import safe_pool
    # The single writer appends issues; reload on an external writer or rewind.
    from closed65 import LedgerIds
    committed65=LedgerIds(ledger.db)
    def choices():
        nonlocal remaining
        while remaining>0 and not stopped():
            topic=next(refresh,None)
            if stopped():return
            pick_start=time.perf_counter()
            phase90=[pick_start]
            done=committed65.snapshot()
            now=time.time()
            remote=remote_ids()
            phase90.append(time.perf_counter())
            current64=plan()
            incoming.update(addition,current64,remote,done,now)
            pool=[x for k,x in current64.items() if k not in done and k.casefold() not in remote and retries.ready(k,now) and misses.ready(k,now)]
            phase90.append(time.perf_counter())
            current_scores=recent67.current() or {}
            promoter64.refill(addition,current64,pool,remote,done,retries,misses,now,current_scores)
            thin=thin106(learning,current_scores)
            pool=safe_pool(pool,done,retries.active,remote)
            pool,cold,expired=focus106(pool,thin,misses,retries,now,flow52)
            phase90.append(time.perf_counter())
            if not stopped() and window.limit>0 and (incoming.proc is not None or now>=incoming.next):
                incoming.poll(pool,now,policy62.auxiliary(policy62.reading()),done)
            phase90.append(time.perf_counter())
            if len(pool) < 800 and not reserve.empty and not stopped():
                refill = promoter64.fallback(reserve,plan(),remote,done)
                if refill:
                    addition.update(refill)
                    fresh=safe_pool([x for k,x in refill.items() if retries.ready(k,now) and misses.ready(k,now)],done,retries.active,remote)
                    pool.extend(x for x in fresh if x[1] not in thin)
                    print('RESERVE33',len(refill),len(pool),flush=True)
            # Offer a small, bounded sample of newly allocated series, retaining old pilots.
            extra64=incoming.sample(pool,learning)
            # Existing expired probes keep their original eligibility and cap
            # when backed by fresh work. No burst of expired negatives on empty.
            if len(pool)>=10:pool.extend(expired)
            elif not pool and expired and now>=flow52.get('next_negative106',0):
                pool.append(expired[0])
                flow52['next_negative106']=now+60
            trial=probe106(cold,now,flow52) if remaining>1 else []
            if trial:pool.extend(trial)
            # The ranker handles up to ten items per decision, independently of active HTTP slots.
            phase90.append(time.perf_counter())
            batch=choose52(pool,min(10,remaining),misses,retries,now,flow52,
                           lambda candidates,limit:select_batch(candidates,learning,limit),
                           recent67.select_due,tuple(r[0] for r in trial)+tuple(sample)+extra64)
            phase90.append(time.perf_counter())
            flow52['selection_ms']+=round((time.perf_counter()-pick_start)*1000)
            costs90=[round(1000*(y-x)) for x,y in zip(phase90,phase90[1:])]
            flow52['last_pick_ms']=costs90
            if sum(costs90)>2000:print('PICK90',int(now),costs90,flush=True)
            if not batch:
                news=lane.pop()
                if news:
                    remaining-=1
                    yield news
                    continue
                if topic is not None:continue
                return
            for j,row in enumerate(batch):
                if capacity()>=3 and j==0:
                    news=lane.pop()
                    if news:yield news
                retries.active.add(row[0])
                if row[0] in retries.timeouts:recover.add(row[0])
                remaining-=1
                dispatch52['ready']=j+1<len(batch)
                yield row
                dispatch52['ready']=False
    next89=0.
    def heartbeat89(idle=False):
        nonlocal next89
        now=time.monotonic()
        if now>=next89:
            next89=now+2.
            with window.lock:
                active=capacity()
                state=window.status()
                if idle:state.update(pending=0,live=0,waiting=0)
            atomic(spool/'capacity.json',encode(dict(at=int(time.time()),worker=os.getpid(),
                limit=state['transport_limit'],capacity=active,policy61=state,index65=index65_live.status(),
                recent_errors=sum(window.recent),attempts=i,flow52=flow52,cooled_ids=len(misses.skipped),
                supply_wait=idle)))
    def waiting89():
        heartbeat89(True)
        return stopped()
    dispatch52.update(supply87=incoming.arrived87,choices87=choices,heartbeat89=heartbeat89)
    def cycles64():
        while remaining>0 and not stopped():
            yield from run_lanes(choices,run_fetch,stopped,capacity,lane,lambda:remaining,dispatch52=dispatch52)
            if remaining<=0 or stopped() or window.limit==0:return
            # run_lanes has drained all the in-flight work. This is a supply wait only.
            print('D64_WAIT',int(time.time()),incoming.lo,flush=True)
            incoming.idle87(lane,waiting89)
    global index65_live
    from index65 import Index
    index65_live=Index(merge.maps,window.spare)
    window.index=index65_live
    with attempts.open('ab') as output:
        i=0
        for row,(elapsed,failure) in cycles64():
            if row[1]=='__public_posts__':
                if failure in REFUSALS:window.observe(failure)
                lane.busy=False
                continue
            if failure=='cancelled65':
                retries.active.discard(row[0])
                recover.discard(row[0])
                continue
            i+=1
            if i==1:index65_live.start()
            name,series,_=row
            failure,negative_sha=observe_fetch(window,G,name,failure)
            heartbeat89()
            if (G/(name+'.ocr')).exists():
                # Only refill a normal slot from the *already selected* batch after observing transport.
                # No new catalogue calls, no second writer, no credit during the early handoff.
                resume=dispatch52.get('resume')
                overlap=not failure and dispatch52['ready'] and resume is not None and resume()
                if overlap:
                    flow52['before_commit']+=1
                    t52=time.perf_counter()
                status=commit(row,elapsed)
                if overlap:
                    flow52['commit_overlap_window_ms']+=round((time.perf_counter()-t52)*1000)
                if status and not failure:failure=status
            if not ledger.has(name):
                info=learning.setdefault(series,dict(issues=0,eed=0,seconds=0))
                info['seconds']=info.get('seconds',info['issues']*5)+elapsed
                info['misses']=info.get('misses',0)+1
            event=dict(id=name,series=series,at=int(time.time()),complete=ledger.has(name),seconds=round(elapsed,3),rule='parallel-v14',capacity=capacity(),failure=failure,recovery=name in recover,catalogue='query_sha256' in row[2])
            if negative_sha:event['metadata_sha256']=negative_sha
            output.write(encode(event))
            output.flush()
            retries.record(event)
            misses.record(event)
            recover.discard(name)
            if i%10==0:stats(ledger,learning)
    index65_live.close()
    index65_live=None
    window.index=None
    paused=paused or pressure()
    stats(ledger,learning)
    print('DONE',int(time.time()),'limit',cycle.index.stop.is_set(),'pressure',paused,flush=True)
    if window.limit==0 or os.path.lexists(handoff) or shutil.disk_usage(G).free<=512*2**20:return
    if paused and not cycle.index.stop.is_set():return 75
    if remaining==0 and not cycle.index.stop.is_set() and not os.path.lexists(handoff) and shutil.disk_usage(G).free>512*2**20:
        return 77
if __name__=='__main__':
    try:
        with SourceLedger(G) as ledger:sys.exit(main(ledger))
    finally:
        if index65_live is not None:index65_live.close()




