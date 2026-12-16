from pathlib import Path
from collections import Counter
import json,sys,re
from urllib.parse import urlsplit
P=Path(__file__).resolve().parent
W=P.parent
sys.path.insert(0,str(W/'discovery27'))
from round27 import prev,decision,pack,sha,keep,need,witness,EvidencePool,LEDGER,SortedHosts,B,Q,group_witnesses
from creeperman.recall_file_filter import file_reason
from email.utils import parsedate_to_datetime
RULES={'mail30':('mail','48fa6dfd57ca91315ac71762ab7ad5d5eb7283880b4b20e8a8e1fa4054c8f554',{'www.ietf.org'})}
MONTH_SHA='997943fae6d98d11c894df52233c23b005b9578cff4b8d46f0d5cd9820c4ec3a'
# An explicit local release pin opts both intake and reporting into the second label.
# nested30.json = {"folder":"nested","sha256":"<source_rows sha256>","origins":["archive.org"]}
NESTED=P/'nested30.json'
if NESTED.is_file():
    config=json.loads(NESTED.read_bytes())
    folder=config.get('folder','nested')
    need(re.fullmatch(r'[A-Za-z0-9_-]+',folder) and (P/folder).resolve().parent==P,'nested release folder')
    need(isinstance(config['origins'],list) and config['origins'] and all(isinstance(h,str) and re.fullmatch('[a-z0-9.-]+',h)
         for h in config['origins']) and re.fullmatch('[0-9a-f]{64}',config['sha256']),'nested release pin')
    RULES['nested30']=(folder,config['sha256'],set(config['origins']))

def verified_mail(r,months):
    stamp=parsedate_to_datetime(r['raw_date']).date()
    uri=r['source_url']
    month=stamp.isoformat()[:7]
    need(stamp.isoformat()==r['field_date'] and stamp.year==r['year'] and
         uri==r['date_url'] and re.fullmatch('https://www[.]ietf[.]org/ietf-ftp/ietf-mail-archive/(sip|wrec|pint)/'+month+'([.]mail)?',uri),'message month')
    need(months.get(uri)==(r['sha256'],r['source_bytes']) and r['sha256']==r['date_sha256'],'month hash')
    need(r['section_start']<=r['date_offset']<r['byte_offset']<r['section_end']<=r['source_bytes']
         and r['locator']=='byte:'+str(r['byte_offset']) and r['date_locator']=='byte:'+str(r['date_offset'])
         and r['message_sha256']==r['source_section_sha256'] and re.fullmatch('[0-9a-f]{64}',r['message_sha256']),'message scope')

def joined_rows(folder,mail=False):
    root=P/folder
    ref=root/'input.jsonl'
    if mail:
        manifest=(root/'sources.json').read_bytes()
        need(sha(manifest)==MONTH_SHA,'month inventory')
        months={r['url']:(r['sha256'],r['size'])for r in json.loads(manifest)}
    raw=[]
    for file in (ref,root/'excluded.jsonl'):
        if not mail and file!=ref and not file.exists():continue
        if file==ref:
            published=(root/'records.jsonl').read_bytes().splitlines()
        lines=file.read_bytes().splitlines()
        if file==ref:need(len(published)==len(lines),'records count')
        for n,line in enumerate(lines,1):
            x=json.loads(line)
            need('source_row'not in x,'source_row already set')
            if file!=ref:need(x.get('quarantine_reason'),'unlabelled exclusion')
            if file==ref and mail:need('quarantine_reason'not in x,'preisolated input')
            r=dict(x,source_row=file.relative_to(W).as_posix()+'#'+str(n))
            if file==ref:need(json.loads(published[n-1])==r,'source row')
            if mail:verified_mail(r,months)
            raw.append(pack(r))
    return b''.join(raw)

def source_rows(k):
    return joined_rows(RULES[k][0],mail=k=='mail30')

def check(k):
    need(re.fullmatch('[d-z][a-z0-9]*',k),'inbox label')
    folder,d,origins=RULES[k]
    raw=source_rows(k)
    need(sha(raw)==d and raw,'release differs')
    accepted=[];blocked=[];ws=[]
    for r in map(json.loads,raw.splitlines()):
        y,h=r['year'],r['hostname']
        need(urlsplit(r['source_url']).hostname in origins and r['year_evidence_for_target'] is False and
             type(y)is int and 1996<=y<=2001 and str(y)in str(r['field_date']) and r['locator'],'source identity')
        w=witness(r)
        need(w and w['source']==r['source_url'] and w['kind']!='unknown','missing witness')
        if k=='mail30':
            need(w['kind']=='discussion' and w['message_sha256']==r['message_sha256'],'message witness')
        # Record-oriented exclusions. Another observation of the same key remains eligible.
        file_why=file_reason(r,h)
        why=r.get('quarantine_reason') or file_why or decision(r)
        if not why:
            prev.check(k,r,origins)
            accepted.append(r)
        else:blocked.append(dict(r,quarantine_reason=why))
        ws.append(w)
    for year in sorted({row['year'] for row in accepted}):
        b=SortedHosts(B/f'{year}.txt')
        try:need(not any(b.lookup(r['hostname'])[1]for r in accepted if r['year']==year),'baseline match')
        finally:b.close()
    return d,ws,accepted,blocked

def stage(publish=False):
    prepared={k:check(k)for k in RULES}
    report={'sources':{k:dict(raw=len(ws),isolated=len(q),intake=len(rows),keys=len({(r['year'],r['hostname'])for r in rows}))
              for k,(d,ws,rows,q)in prepared.items()}}
    print(report)
    if not publish:return
    need(all(rows for d,ws,rows,q in prepared.values()),"empty publishable batch")
    keys=set()
    with EvidencePool(LEDGER)as pool:
        pool.db.execute('PRAGMA cache_size=-4096')
        for k,(d,ws,rows,q)in prepared.items():
            print(k,pool.put('merge:'+d,iter(ws)))
            need(pool.put('merge:'+d,iter(ws))['replay'],'replay')
            keys.update((r['year'],r['hostname'])for r in rows)
        totals=Counter()
        for y,h in keys:
            detail=group_witnesses(pool.rows(y,h))
            totals['multi']+=int(detail['artifacts']>=2)
            totals['cross']+=int(detail['cross'])
            totals['cross_same_url']+=int(bool(detail['same_url_cross']))
    report.update(pool=totals,unique=len(keys))
    for k,args in prepared.items():prev.build(k,*args)
    prev.RULES.update(RULES)
    keep(P/'publish.sh',prev.batch(list(RULES)))
    keep(P/'intake.json',pack(report))
    print(totals)
if __name__=='__main__':
    if sys.argv[1:] not in ([],['--stage']):raise SystemExit('expected no arguments or --stage')
    stage(sys.argv[1:]==['--stage'])
