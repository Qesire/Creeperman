"""Read-only Windows OCR catch-up for the existing independent receipt-audit-v3 lane."""
import contextlib, json, hashlib, sys, time, sqlite3, zlib, gzip, collections, re
from decimal import Decimal as D
from pathlib import Path

if not __debug__: raise RuntimeError('Checks require ordinary Python')
P=Path(__file__).resolve().parent
W=P.parents[1]
Q=W/'discovery6'
OUT=P/'stage'
sys.path[:0]=[str(Q),str(W/'discovery27')]
from round27 import decision,prev,sha,pack,keep,need
from filename_policy import binding,rules
from merge import key,eed,HOST_RE,read,weight
from creeperman.recall_checkpoint import anchor,checkpoint
from creeperman.recall_crosscheck import witness
from creeperman.recall_buffer import pack as witness_pack,unpack
from creeperman.recall_intake import annotated
from creeperman.recall_memory import SortedHosts
G=Path('G:/Creeperman/work/periodical-collector-20261212')
S=G/'discovery'
START,END=10853,15302
START_SIG='6b6beb5f94f7cec5cf3ee7b5583ee9e7365e8a6a2bded45cdb43fb347a660456'
END_SIG='167d7df4e0dfdd97a23f0d93141846b077c1fdbbcf42e36249b841efdbabd452'
Z5_END,Z5_SIG=START,START_SIG
PREFIX='ocr33'
PARENT='db954d69d4303e21af2c8038652f6894fbdd1a530aa9fb901d91ef574a4885f7'
Z5='b749e62eabd677418cbef0fac97649df49e34737aa5fa1942a3ac66f28624090'
B=Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')

def load(p):return json.loads(p.read_bytes())
def ro(p):
    x=sqlite3.connect(p.resolve(strict=True).as_uri()+'?mode=ro',uri=True,timeout=12)
    x.execute('pragma cache_size=-4096')
    return x

def verify_source(src,audit,pool):
    v=load(S/'verified-cloud.json')
    need(v['label']=='z4' and v['version']=='export38' and v['snapshot']==PARENT and v['cursor']==8439 and anchor(src,8439)==v['anchor'],'historical cursor')
    m=load(S/'slice-z5.json')
    need(m==load(Q/'z5/producer.json') and m['start']==8439 and m['previous']==PARENT and m['cursor']==Z5_END and m['anchor']==anchor(src,Z5_END)==Z5_SIG and anchor(src,START)==START_SIG and anchor(src,END)==END_SIG,'slice anchor')
    need((S/m['file']).is_file() and sha((S/m['file']).read_bytes())==m['sha256']==sha((Q/'z5/original.jsonl').read_bytes()),'z5 source')
    need(audit.execute("select value from anchors where name='parent'").fetchone()==(PARENT,),'parent')
    need(audit.execute('select c.n,b.n,b.body_sha from cloud_batch c join verified_batch b using(digest) where digest=?',(Z5,)).fetchone()==(12842,12842,Z5),'z5 receipt')
    dig=hashlib.sha256()
    old=set()
    with gzip.open(W/'cloud'/(Z5+'.jsonl.gz'),'rb') as cloud:
        for a,b in zip(read(Q/'z5/records.jsonl'),cloud,strict=True):
            need(json.loads(b)==dict(a,status='unreviewed',evidence=a.get('evidence','dated_reference')),'z5 payload')
            old.add(key(a))
            dig.update(b)
    need(len(old)==12842 and dig.hexdigest()==Z5,'z5 cloud digest')
    cursor,sign=pool.execute("select cursor,anchor from progress where source='ocr'").fetchone()
    need(cursor>=END and anchor(src,cursor)==sign,'pool cursor')
    old.update(key(r) for f in ('inputs/reviewed.jsonl','evidence/annual.jsonl') for r in read(W/'submit/batch'/f))
    return old

def windows(src,target=2500):
    start=START
    n=0
    for rid,count in src.execute('select rowid,n from issues where rowid>? and rowid<=? order by rowid',(START,END)):
        n+=count
        if n>=target or rid==END:
            yield start,rid,n
            start=rid;n=0

def verify_pool(pool,row,tally):
    w=witness(row)
    if not w: raise ValueError('missing pool witness')
    token=hashlib.sha256(witness_pack(w)).digest()
    data=pool.execute('select data from receipts where year=? and hostname=? and identity=?',(*key(row),token)).fetchone()
    if data:
        need(unpack(data[0],token)==w,'pool receipt')
    else:
        # A pre-v2 tag is not the identity of a source. Compare every other
        # field from the digest-verified witness and reapply today's rule.
        def identity(v):return {k:x for k,x in v.items() if k not in ('file_rule','file_exclusion_reason')}
        old=pool.execute('select identity,data from receipts where year=? and hostname=?',key(row)).fetchall()
        need(any(identity(unpack(b,d))==identity(w) for d,b in old),'unknown pool receipt')
        tally['retagged_pool_source']+=1
    return pool.execute('select artifacts,channels,urls,identical from state where year=? and hostname=?',key(row)).fetchone()

def admissible(row):
    """An independent observation still has to pass every per-source check."""
    h=row['hostname']
    return bool(HOST_RE.fullmatch(h) and '.' in h and not rules.file_reason(row,h)
                and not decision(dict(annotated(row),year_evidence_for_target=False)))

def frozen_rows(lo,hi,prior,isolated=None,repair=False):
    with contextlib.closing(ro(G/'source-ledger.sqlite3')) as db:
        db.execute('create temp view issues as select rowid as rowid,* from main.issues where rowid<='+str(int(hi)))
        db.execute('pragma query_only=ON')
        upper,rows=checkpoint(db,prior,lo,isolated=isolated,replay_only=repair,
                              admissible=admissible if isolated is not None else None)
        need(upper==hi,'upper bound')
        return rows

def extract(*,recheck=False,repair=False,manual=None):
    t=time.monotonic()
    OUT.mkdir(exist_ok=True)
    tally=collections.Counter()
    result={'start':START,'end':END,'anchor':END_SIG,'parent':PARENT,'after':Z5,'packets':{},'scope':'Windows OCR only. Unreviewed. Do not advance the full export cursor.',**binding()}
    with contextlib.ExitStack() as ctx:
        def db(p):
            x=ctx.enter_context(contextlib.closing(ro(p)))
            x.execute('pragma query_only=on')
            return x
        src=db(G/'source-ledger.sqlite3')
        audit=db(S/'windows-audit-v1/audit.sqlite3')
        pool=db(S/'corroboration.sqlite3')
        held={} if recheck else None
        old=verify_source(src,audit,pool,held) if recheck else verify_source(src,audit,pool)
        if recheck:
            result.update(support_review='isolated-source-v1',held_count=len(held),repair=repair)
            need(not (set(held)&old),'accepted key in quarantine')
        result['audit_boundary']=audit.execute("select max(rowid) from cloud_batch").fetchone()[0]
        seen=set()
        base={y:ctx.enter_context(contextlib.closing(SortedHosts(B/f'{y}.txt')))for y in range(1996,2002)}
        byseries=collections.defaultdict(collections.Counter)
        for i,(lo,hi,n) in enumerate(windows(src)):
            lab=f'{PREFIX}{i+1:02d}'
            rows=frozen_rows(lo,hi,seen,held,repair)
            reason=collections.Counter()
            accepted=[];blocked=[];index=[]
            tally['observations']+=n
            tally['checkpoint_rows']+=len(rows)
            refs={item:(rid,digest)for rid,item,digest in src.execute('select rowid,id,sha from issues where rowid>? and rowid<=?',(lo,hi))}
            need(len(refs)==hi-lo,'missing issue')
            for j,row in enumerate(rows,1):
                k=key(row)
                y,h=k
                need(k not in seen and k==(row['year'],row['hostname']) and 1996<=y<=2001 and row['verified']=='sha256+literal_offset' and (recheck or not row.get('support_only')),'checkpoint identity')
                if row.get('support_only'):tally['reconsidered']+=1
                need(row['source_url'].startswith('https://archive.org/download/'+row['edition']+'/') and row['date_url']=='https://archive.org/metadata/'+row['edition'] and row['locator']==row['source_file']+':byte:'+str(row['byte_offset']) and all(re.fullmatch('[a-f0-9]{64}',row[x])for x in ('sha256','date_sha256')),'locator')
                state=verify_pool(pool,row,tally)
                tally['pool_receipts']+=1
                rid,signature=refs[row['edition']]
                why=rules.file_reason(row,h)
                if not why and not HOST_RE.fullmatch(h):why='invalid_hostname'
                if not why and (k in old or audit.execute('select 1 from parent_keys where y=? and h=?',k).fetchone()):why='prior_exclusion'
                if not why and base[y].lookup(h)[1]:why='baseline'
                r=dict(annotated(row),year_evidence_for_target=False,source_row=f'{OUT.relative_to(W).as_posix()}/{lab}/source.jsonl#{j}')
                if not why:why=decision(r)
                if not why and manual:why=manual.get(sha(pack(row)))
                index.append(pack(dict(rowid=rid,issue_receipt=signature,offset=row['byte_offset'],sha256=row['sha256'],receipt_sha=sha(pack(row)))))
                if why:
                    if recheck:held.setdefault(k,rid)
                    else:seen.add(k)
                    blocked.append(dict(r,quarantine_reason=why))
                    reason[why]+=1
                    if recheck:tally['isolated']+=1
                    continue
                seen.add(k)
                accepted.append(r)
                tally['accepted']+=1
                units=int(weight(k)*10000)
                tally['units']+=units
                tally['literal']+=bool(row.get('literal_url'))
                tally['literal_units']+=units if row.get('literal_url') else 0
                if state:
                    tally['multiple']+=1
                    tally['cross']+=int(state[1]>1)
                    tally['same_url_cross']+=int(state[3]>0)
                hits=audit.execute('select source_url,locator,sha256 from local_sightings where y=? and h=?',k).fetchall()
                if hits:
                    tally['partial_seen_keys']+=1
                    if (row['source_url'],row['locator'],row['sha256']) in hits:
                        raise ValueError('already mirrored Windows receipt')
                byseries[row['series']]['weight_units']+=units
                byseries[row['series']]['literal']+=int(bool(row.get('literal_url')))
                byseries[row['series']]['rows']+=1
            loc=OUT/lab
            loc.mkdir(exist_ok=True)
            body=b''.join(map(pack,accepted))
            index_blob=b''.join(index)
            quarantine=b''.join(map(pack,blocked))
            keep(loc/'source.jsonl',index_blob)
            keep(loc/'records.jsonl',body)
            if quarantine:keep(loc/'quarantine.jsonl',quarantine)
            result['packets'][lab]=dict(lo=lo,hi=hi,observations=n,checkpoint=len(rows),rows=len(accepted),excluded=reason,
                records_sha=sha(body),quarantine_sha=sha(quarantine),source_sha=sha(index_blob),lo_anchor=anchor(src,lo),hi_anchor=anchor(src,hi))
            print(lab,lo,hi,n,len(rows),len(accepted),dict(reason),flush=True)
        expected=src.execute('select coalesce(sum(n),0) from issues where rowid>? and rowid<=?',(START,END)).fetchone()[0]
        need(len(seen)+(tally['isolated'] if recheck else 0)==tally['checkpoint_rows']==tally['pool_receipts'] and tally['observations']==expected,'source totals')
        need(anchor(src,END)==END_SIG and load(S/'verified-cloud.json')['snapshot']==PARENT,'cursor moved')
        result['totals']=tally
        result['byseries']=dict(sorted(byseries.items(),key=lambda kv:-kv[1]['weight_units']))
        keep(OUT/'source.json',pack(result))
        print('DONE',round(time.monotonic()-t,2),dict(tally),flush=True)

if __name__=='__main__':extract()
