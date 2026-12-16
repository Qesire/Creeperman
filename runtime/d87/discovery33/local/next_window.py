"""Advance the separate Windows receipt chain only after a verified read-back.
No provider access. --stage creates a new local directory, --install pins local audit inputs.
"""
import argparse,runpy
import prepare as src
import delivery as out
from prepare import W,Q,S,G,Path,load,anchor,ro,sha,need,keep,contextlib,pack
import receipt_audit as audit
from creeperman.core import canonical
from collections import Counter
from creeperman.recall_intake import pin_once

ROOT=src.P
FIRST=src.START
FIRST_END=src.END
PREFIX=src.PREFIX
INPUT_CHECK=src.verify_source

def empty_proof(folder,lo,hi,expected):
    """Replay every source receipt. A zero count alone cannot move a boundary."""
    need(hi>lo>=FIRST_END and folder==ROOT/f'after-{lo}' and not folder.is_symlink(),'bad empty window')
    need(not any((folder/name).exists() for name in ('release.json','publish.sh','delivered.json',
        'cloud.txt','cloud.txt.manifest.json')),'conflicting regular publication')
    bounds=load(folder/'bounds.json')
    label=f'wocr{lo}x01'
    stage=folder/'stage'
    f=stage/label
    need(not stage.is_symlink() and not f.is_symlink() and not (f/'receipts.json').exists(),'untrusted empty folder')
    raw=(stage/'source.json').read_bytes()
    s=src.json.loads(raw)
    need((s['start'],s['end'],s['anchor'],s['parent'],s['after'])==(lo,hi,expected,src.PARENT,src.Z5)
         and set(s['packets'])=={label} and all(s[k]==v for k,v in src.binding().items()),'empty binding')
    pkt=s['packets'][label]
    need(pkt['rows']==0 and s['totals'].get('accepted',0)==0 and not s['byseries']
         and (f/'records.jsonl').read_bytes()==b'' and pkt['records_sha']==sha(b''),'nonempty batch')
    with contextlib.ExitStack() as ctx:
        def db(path):return ctx.enter_context(contextlib.closing(ro(path)))
        source=db(G/'source-ledger.sqlite3')
        pool=db(S/'corroboration.sqlite3')
        low_sig=anchor(source,lo)
        need(bounds==dict(lo=lo,hi=hi,lo_anchor=low_sig,hi_anchor=expected) and anchor(source,hi)==expected,'empty anchors')
        ready,marker=pool.execute("select cursor,anchor from progress where source='ocr'").fetchone()
        need(ready>=hi and anchor(source,ready)==marker,'unverified pool prefix')
        issues=source.execute('select rowid,id,n,sha,finished from issues where rowid>? and rowid<=? order by rowid',(lo,hi)).fetchall()
        need(len(issues)==hi-lo and all(row[0]==lo+i and row[2]>=0 for i,row in enumerate(issues,1)),'missing issue')
        refs={item:(idx,d) for idx,item,n,d,t in issues}
        n=sum(row[2] for row in issues)
        # checkpoint checks contiguous observation sequences and the SHA-256 of
        # every compressed issue payload, including supports and zero-row issues.
        held=None
        if 'support_review' in s:
            need(s['support_review']=='isolated-source-v1' and not s['repair'],'empty review version')
            held={}
            previous=window_history(lo,held)
            if held:
                previous.update(INPUT_CHECK(source,db(S/'windows-audit-v1/audit.sqlite3'),pool))
                for k in previous:held.pop(k,None)
            need(s['held_count']==len(held),'empty review changed')
        rows=src.frozen_rows(lo,hi,set(),held)
        need((pkt['lo'],pkt['hi'],pkt['lo_anchor'],pkt['hi_anchor'])==(lo,hi,low_sig,expected)
             and pkt['observations']==s['totals']['observations']==n
             and pkt['checkpoint']==s['totals']['checkpoint_rows']==len(rows)
             and s['totals'].get('pool_receipts',0)==len(rows),'empty counts')
        counters=Counter();excluded=Counter();indices=[];isolated=[]
        # Also verify corroboration-only receipts omitted by checkpoint.
        matched=0
        for blob, in source.execute('select o.data from issues i join observations o on i.id=o.id where i.rowid>? and i.rowid<=?',(lo,hi)):
            src.verify_pool(pool,src.json.loads(src.zlib.decompress(blob)),counters)
            matched+=1
        need(matched==n,'unverified pool observations')
        if rows:
            evidence=db(S/'windows-audit-v1/audit.sqlite3')
            prior=INPUT_CHECK(source,evidence,pool)
            prior.update(window_history(lo))
            indexes={}
        for j,row in enumerate(rows,1):
            k=src.key(row);y,h=k
            need(row['verified']=='sha256+literal_offset' and (held is not None or not row.get('support_only'))
                 and k==(row['year'],row['hostname']) and 1996<=y<=2001,'empty source identity')
            rid,digest=refs[row['edition']]
            why=src.rules.file_reason(row,h)
            if not why and not src.HOST_RE.fullmatch(h):why='invalid_hostname'
            if not why and (k in prior or evidence.execute('select 1 from parent_keys where y=? and h=?',k).fetchone()):
                why='prior_exclusion'
            if not why:
                if y not in indexes:indexes[y]=ctx.enter_context(contextlib.closing(src.SortedHosts(src.B/f'{y}.txt')))
                if indexes[y].lookup(h)[1]:why='baseline'
            r=dict(src.annotated(row),year_evidence_for_target=False,source_row=f'{stage.relative_to(W).as_posix()}/{label}/source.jsonl#{j}')
            why=why or src.decision(r)
            need(why,'eligible observation in empty window')
            excluded[why]+=1
            indices.append(pack(dict(rowid=rid,issue_receipt=digest,offset=row['byte_offset'],sha256=row['sha256'],receipt_sha=sha(pack(row)))))
            isolated.append(pack(dict(r,quarantine_reason=why)))
        need(dict(excluded)==pkt['excluded'] and sum(excluded.values())==len(rows),'empty review mismatch')
        for name,entries,sig in [('source',indices,'source_sha'),('quarantine',isolated,'quarantine_sha')]:
            ref=f/(name+'.jsonl')
            body=ref.read_bytes() if name=='source' or ref.exists() else b''
            need(body==b''.join(entries) and sha(body)==pkt[sig],'changed empty trace')
        kind='no_observations' if not n else ('no_candidates' if not rows else 'all_excluded')
        return dict(version='windows-empty-v1',kind=kind,**bounds,issues=len(issues),
                    issues_sha=sha(pack(issues)),observations=n,verified_pool=matched,candidates=len(rows),excluded=excluded,
                    source=sha(raw),records=0,submitted=False,**src.binding())

def close_empty(folder,bounds):
    note=empty_proof(folder,bounds['lo'],bounds['hi'],bounds['hi_anchor'])
    pin_once(folder/'empty.json',pack(note))
    need(load(folder/'empty.json')==note,'empty receipt write failed')
    print('empty',note['kind'],note['lo'],note['hi'],flush=True)

def verify_closed(folder,lo,hi,expected):
    empty=folder/'empty.json'
    if empty.exists() or empty.is_symlink():
        need(not empty.is_symlink() and empty.read_bytes()==pack(empty_proof(folder,lo,hi,expected)),'invalid empty receipt')
        return True
    m=folder/'cloud.txt.manifest.json'
    if not m.is_file():
        return False
    spec=load(m)
    readout=folder/'cloud.txt'
    need(spec['readout']==readout.relative_to(W).as_posix() and spec['readout_sha']==sha(readout.read_bytes()),'different readout')
    z=audit.records(readout)
    tld=audit.audit.ROOT/'config/iana_tlds_2026-12-02.txt'
    binding=audit.audit_identity(m,tld)
    target=W/'guardrail'/audit.AUDIT_VERSION/sha(canonical(binding))
    if not (target/'audit.json').is_file():
        return False
    audit.verify_cache(target,binding,z['snapshot'])
    offer=load(folder/'release.json')
    payload=folder/'stage/source.json'
    need(offer['source']==sha(payload.read_bytes()),'source changed')
    staged=load(payload)
    need(staged['start']==lo and staged['end']==hi and staged['anchor']==expected,'window mismatch')
    packets=staged['packets']
    need(set(packets)==set(spec['groups'])==set(z['receipt_proof'])==set(offer['packets']),'incomplete receipt set')
    boundary=lo
    for label,pkt in packets.items():
        proof=z['receipt_proof'][label]
        proposal=offer['packets'][label]
        need(pkt['lo']==boundary and pkt['hi']>boundary and pkt['rows']==proof['n']==proposal['rows']
             and proposal['digest']==proof['digest'] and proposal['records_sha']==pkt['records_sha'],'incomplete packet')
        boundary=pkt['hi']
    checked=sum(pkt['checkpoint'] for pkt in packets.values())
    if staged.get('version')=='partial-cdx-v1':
        need(lo==0 and checked==hi==staged['totals']['accepted'] and not spec['isolated']
             and all(x['rows']==x['checkpoint'] for x in packets.values()),'incomplete CDX receipt')
    else:
        need(staged['totals']['checkpoint_rows']==checked,'checkpoint count')
    need(boundary==hi and spec['rows']==checked,'incomplete range')
    return True

def cap_rows(db,lo,hi,maximum):
    n=0
    for rid,rows in db.execute('select rowid,n from issues where rowid>? and rowid<=? order by rowid',(lo,hi)):
        if n and n+rows>maximum:return rid-1
        n+=rows
    return hi

def select(srcdb,limit,rows=3200,committed=None):
    lo,hi=FIRST,FIRST_END
    folder=ROOT
    while True:
        end_sig=anchor(srcdb,hi)
        if not verify_closed(folder,lo,hi,end_sig) and not (committed and committed(folder,lo,hi,end_sig)):
            return 'pending',folder,lo,hi
        lo=hi
        folder=ROOT/f'after-{lo}'
        if folder.is_symlink():raise ValueError('invalid next window')
        if (folder/'bounds.json').exists():
            b=load(folder/'bounds.json')
            hi=b['hi']
            need(b['lo']==lo and b['lo_anchor']==end_sig and hi>lo and b['hi_anchor']==anchor(srcdb,hi),'changed cursor')
            continue
        with contextlib.closing(ro(S/'corroboration.sqlite3'))as pool:
            ready,pin=pool.execute("select cursor,anchor from progress where source='ocr'").fetchone()
        need(ready>=lo and anchor(srcdb,ready)==pin,'pool not caught up')
        hi=cap_rows(srcdb,lo,min(ready,lo+limit),rows)
        return ('idle' if hi==lo else 'available'),folder,lo,hi

def history(lo,isolated=None):
    # Always read prior packet bodies by their immutable digest. Do not assume
    # a support-only marker suppresses every duplicate across restarts.
    old=set()
    boundary=FIRST
    while boundary<lo:
        folder=ROOT if boundary==FIRST else ROOT/f'after-{boundary}'
        payload=folder/'stage/source.json'
        release=src.load(folder/('empty.json' if (folder/'empty.json').exists() else 'release.json'))
        need(src.sha(payload.read_bytes())==release['source'],'changed window')
        staged=src.load(payload)
        need(staged['start']==boundary and boundary<staged['end']<=lo,'history gap')
        for label,pkt in staged['packets'].items():
            f=folder/'stage'/label/'records.jsonl'
            need(src.sha(f.read_bytes())==pkt['records_sha'],'different historical records')
            old.update(src.key(r) for r in src.read(f))
            if isolated is not None and pkt['quarantine_sha']!=sha(b''):
                q=f.with_name('quarantine.jsonl')
                idx=f.with_name('source.jsonl')
                raw=idx.read_bytes()
                need(sha(q.read_bytes())==pkt['quarantine_sha'] and sha(raw)==pkt['source_sha'],'changed quarantine')
                entries=raw.splitlines()
                for row in src.read(q):
                    ref,num=row['source_row'].rsplit('#',1)
                    need(ref==idx.relative_to(W).as_posix() and 1<=int(num)<=len(entries),'quarantine locator')
                    item=src.json.loads(entries[int(num)-1])
                    need(pkt['lo']<item['rowid']<=pkt['hi'] and item['offset']==row['byte_offset']
                         and item['sha256']==row['sha256'],'quarantine index')
                    isolated.setdefault(src.key(row),item['rowid'])
        boundary=staged['end']
    need(boundary==lo,'noncontiguous')
    if isolated is not None:
        for k in old:isolated.pop(k,None)
    return old

def window_history(lo,isolated=None):
    """Overlay the sealed repair, leaving the original chronological chain reproducible."""
    old=history(lo,isolated)
    if lo>=15325:
        root=W/'discovery34/repair'
        need(verify_closed(root,10853,15325,'ce4617bdaba6ecc8e6d61a4e56ada2cb6264ce2c7675ce85ab83557a53f3998b'),
             'missing independent recovery audit')
        body=(root/'stage/review3401/records.jsonl').read_bytes()
        need(sha(body)=='49f3c0e3ebcdce6b45ab5d59074f88ca5ea42a9e056220adf9963a719ffe739c','changed recovery')
        for line in body.splitlines():
            k=src.key(src.json.loads(line))
            old.add(k)
            if isolated is not None:isolated.pop(k,None)
    return old

def configure(p,bounds):
    lo,hi=bounds['lo'],bounds['hi']
    need(hi>lo>=FIRST_END and p==ROOT/f'after-{lo}','invalid next window')
    for module in (src,out):
        module.P=p
        module.OUT=p/'stage'
        module.START, module.END=lo,hi
        module.START_SIG,module.END_SIG=bounds['lo_anchor'],bounds['hi_anchor']
        module.PREFIX=f'wocr{lo}x'
    def verify(source,evidence,pool,isolated=None):
        old=INPUT_CHECK(source,evidence,pool)
        old.update(window_history(lo,isolated))
        if isolated is not None:
            for k in old:isolated.pop(k,None)
        return old
    src.verify_source=verify
    # A bounded small window has one owned digest, even across retries.
    def one(db):
        n=db.execute('select sum(n) from issues where rowid>? and rowid<=?',(lo,hi)).fetchone()[0]
        yield lo,hi,n
    src.windows=one

def run():
    ap=argparse.ArgumentParser()
    ap.add_argument('--limit',type=int,default=800)
    mode=ap.add_mutually_exclusive_group()
    mode.add_argument('--stage',action='store_true')
    mode.add_argument('--install',action='store_true')
    mode.add_argument('--manifest',action='store_true')
    args=ap.parse_args()
    need(0<args.limit<=5000,'invalid limit')
    with contextlib.closing(ro(G/'source-ledger.sqlite3')) as db:
        status,p,lo,hi=select(db,args.limit)
        print(status,p,'range',lo,hi)
        if status=='idle':return
        if p==ROOT:
            if args.stage or args.install or args.manifest:raise ValueError('verify the initial batch first')
            return
        bounds=dict(lo=lo,hi=hi,lo_anchor=anchor(db,lo),hi_anchor=anchor(db,hi))
        if not (args.stage or args.install or args.manifest):return
        if args.stage:
            if (p/'release.json').is_file():
                print('already staged')
                return
            p.mkdir(exist_ok=True)
            keep(p/'bounds.json',pack(bounds))
        else:
            need(status=='pending' and load(p/'bounds.json')==bounds,'no pending batch')
    configure(p,bounds)
    if args.stage:
        if not (p/'stage/source.json').exists():src.extract(recheck=True)
        if not out.inputs()['totals'].get('accepted'):
            close_empty(p,bounds)
            return
        out.build()
        out.check()
        runpy.run_path(str(ROOT/'gate.py'))
    elif args.install:out.install()
    elif args.manifest:out.manifest('cloud.txt')
if __name__=='__main__':run()
