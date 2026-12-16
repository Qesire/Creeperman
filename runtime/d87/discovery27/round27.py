"""Validate and freeze observations. Never promote a date on a carrier into a website year."""
from pathlib import Path
import sys,json,collections,re
BASE=Path(__file__).resolve().parent
W=BASE.parent
sys.path.insert(0,str(W/'discovery26'))
import intake as prev
from intake import Q, M, keep, pack, need, sha, witness, EvidencePool, LEDGER, SortedHosts, B
from creeperman.recall_crosscheck import group_witnesses
sys.path.insert(0,'G:/Creeperman/scripts')
import audit_recall_evidence as audit
TLDS={z.lower() for z in (audit.ROOT/'config/iana_tlds_2026-12-02.txt').read_text('ascii').splitlines() if z and not z.startswith('#')}
PINNED={
    'debq27':'94c35b5ecd0b573f161e5944589e7a99129ae13b009c744050ce6583be932e32',
    'sitesq27':'fc1a56226a0301ef8397ed1fadef76047bab0cc8180257841c332696f13f2f72',
    'guide27':'efbbd725634af3e77052c18abd31c7eb8f415120f383444c331b482a444c1a85',
    'posth0303':'a83d33f558bb9d0c9c4013ef6cd7ad2a499de8675e9ca0d3c2811c109b4c86bf',
    'posth1803':'aa6818ddcc74ce1430c6cee5b6ea3a67205dd04c7c9c251c8f7788feb071eef5'}

def decision(r):
    name=r['hostname']
    code,reasons=audit.assess(name,r['year'],r,TLDS)
    why=prev.reason(r)
    if not why and code in ('hostname_quarantine','outside_core_or_undated','semantic_review'):
        why=code
    return why

def sources():
    yield 'debq27', BASE/'deb/records.jsonl', 'debian26'
    yield 'sitesq27', BASE/'deb/sites-records.jsonl', 'sites26'
    yield 'guide27', BASE/'guide/records.jsonl', 'guide'
    for i in (3,18):
        path=W/'discovery25/posts'/f'received-{i:02}-03/records.jsonl'
        yield f'posth{i:02}03', path, 'post'

def prepare(label,p,kind):
    raw=p.read_bytes()
    need(sha(raw)==PINNED[label],'unexpected input digest')
    ref=p.with_name('h-receipts.jsonl' if kind=='post' else p.name.replace('records','input'))
    if kind=='post':
        a=json.loads((p.parent/'summary.json').read_bytes())
        need(a['records_sha256']==sha(raw) and a['sources_sha256']==sha(ref.read_bytes()) and
             a['plan']==sha((p.parent.parent/'h-plan.jsonl').read_bytes()),'usenet digest')
    allrows=[];approved=[];quarantine=[]
    for n,(r,x) in enumerate(zip(map(json.loads,raw.splitlines()),map(json.loads,ref.read_bytes().splitlines()),strict=True),1):
        need(r==dict(x,source_row=r['source_row']) and r['source_row'].removeprefix('../')==ref.relative_to(W).as_posix()+'#'+str(n),'source row changed')
        h,y=r['hostname'],r['year']
        need(r['year_evidence_for_target'] is False and type(y)is int and 1996<=y<=2001 and
             r['year_basis'] and r['locator'] and r['field_date'] and re.fullmatch('[0-9a-f]{64}',r['sha256']),'descriptor')
        if kind in ('debian26','sites26'):
            w=prev.check(kind,r,{'salsa.debian.org'})
        elif kind=='guide':
            w=prev.check(label,r,{'dlib.org','www.dlib.org'})
            need(str(y) in r['field_date'] and '/dlib/' in r['source_url'],'guide date')
        else:
            w=witness(r)
            need(w and r['source_family']=='usenet_archive_post' and r['group'] in a['groups'] and
                r['source_url'].startswith('https://archive.org/download/usenet-') and
                r['field_date'].startswith(str(y)) and h in r['raw_token'].lower(),'post descriptor')
        allrows.append(w)
        why=decision(r)
        if why:quarantine.append(dict(r,quarantine_reason=why))
        else:approved.append(r)
    for year in sorted({x['year'] for x in allrows}):
        b=SortedHosts(B/(str(year)+'.txt'))
        try:need(not any(b.lookup(x['hostname'])[1]for x in allrows if x['year']==year),'B overlap')
        finally:b.close()
    return sha(raw),allrows,approved,quarantine

def freeze(output):
    samples={label:prepare(label,p,kind) for label,p,kind in sources()}
    for label,(d,ws,rs,qs) in samples.items():
        print(label,d,len(ws),len(rs),len(qs))
    if not output:return
    released={};allkeys=set();multi=collections.Counter()
    with EvidencePool(LEDGER)as pool:
        pool.db.execute('PRAGMA cache_size=-4096')
        for label,(d,ws,rs,qs) in samples.items():
            if ws:print(label,pool.put('merge:'+d,iter(ws)))
            allkeys.update((r['year'],r['hostname'])for r in rs)
        for y,h in allkeys:
            g=group_witnesses(pool.rows(y,h))
            multi['materials']+=int(g['artifacts']>=2)
            multi['cross']+=int(g['cross'])
            multi['same_url']+=int(bool(g['same_url_cross']))
    for label,(d,ws,rs,qs) in samples.items():
        if not ws:continue
        prev.build(label,d,ws,rs,qs)
        if rs:released[label]=(None,d,None)
    prev.RULES.update(released)
    if released:keep(BASE/'publish.sh',prev.batch(list(released)))
    info=dict(inputs={k:dict(source_sha=d,witnesses=len(ws),accepted=len(rs),isolated=len(qs))for k,(d,ws,rs,qs)in samples.items()},
              accepted_keys=len(allkeys),cross=multi,cloud=list(released))
    keep(BASE/'intake.json',pack(info))
    print(info)
if __name__=='__main__':
    need(sys.argv[1:] in ([],['--publish-script']),'arguments')
    freeze(bool(sys.argv[1:]))
