"""Validate dated discovery receipts before any host/year merging. Do not produce annual entries."""
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit
import sys, os, json, re, gzip, hashlib, subprocess
from archives import BASE, keep, pack, sha
from creeperman.recall_memory import SortedHosts
from creeperman.recall_buffer import EvidencePool
from creeperman.recall_crosscheck import witness
from creeperman.core import weights
WORK=BASE.parent
Q=WORK/'discovery6'
LEDGER=Path('G:/Creeperman/work/periodical-collector-20261212/discovery/corroboration.sqlite3')
B=Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')
M=weights(WORK/'submit/batch/inputs/q2_tld_top_langs.json')
RULES={
 'journal26':('mirror/records','6134753b31959b752188fdd5b8babc8dd4bd496c3f4afc571b324db6456d2fdd',{'ftp.dei.uc.pt','cran.r-project.org'}),
 'debian26':('web/records','3fee628ae1706af8118909adc48023c55fe92aed16ae49309ba9915e8a1627f4',{'salsa.debian.org'}),
 'sites26':('web/sites-records','065eb4ce4a62e1aa75d0c8337367a271926cc615f0e911c30ca78eebd71a0833',{'salsa.debian.org'}),
 'events26':('bsd/records','7da4bd64f5a253886a783a3b20318e7f485f3e9b8e112a0e888c6a3814d83500',{'www.netbsd.org','www.openbsd.org'}),
 'wiki26':('wiki/records','b90fc43b776c2d23f25e680651cb9ee33aa5b8a965258efbe7e3384babeed977',{'dumps.wikimedia.org'}),
 'wikiback26':('jan/records','d8bf5e1e39237be07d321774348576715e49e4409c30b8666b7360fe25e66370',{'dumps.wikimedia.org'}),
}
RISK={'possible_rehosted_vendor_product','rolling_manual_link','anchor_label_differs_from_href'}
def need(test,text):
    if not test:raise ValueError(text)
def check(label,r,hosts):
    h,y=r['hostname'],r['year']
    need(r['year_evidence_for_target'] is False and type(y)is int and 1996<=y<=2001,'year')
    need(r.get('status','unreviewed')=='unreviewed' and r['year_basis'] and r.get('locator') and r.get('source_family'),'scope')
    need(h==h.lower() and h in r['raw_token'].lower() and '.' in h,'observed token')
    need(re.fullmatch('[a-f0-9]{64}',r['sha256']) and urlsplit(r['source_url']).hostname in hosts,'source')
    w=witness(r)
    need(w and w['source']==r['source_url'],'missing witness')
    if label=='sites26':
        need(not w['url'] and not r.get('literal_url') and not r.get('url') and r['role']=='native_http_site'
             and r['raw_field'].split(':',1)[1].strip().lower()==h and r['http_method_field'].lower().endswith('-http')
             and r['http_path'].startswith('/') and r['http_path_offset']>=0,'native HTTP fields')
    elif r.get('literal_url'):
        need(w['url']==r['literal_url'] and urlsplit(w['url']).hostname==h,'URL differs')
    else:need(r.get('role')=='literal_web_address' and label in ('wikiback26','wiki26'),'missing URL')
    if label in ('debian26','sites26'):
        need(r['source_url']=='https://salsa.debian.org/api/v4/projects/27155/repository/archive.tar.gz?sha='+r['commit_sha']
             and r['field_date'].startswith(str(y)) and r.get('member_sha256'),'commit')
    if label in ('wiki26','wikiback26'):
        need(r['field_date'].startswith('2001-') and y==2001 and r.get('date_locator') and w['origin_issue']=='wikipedia-usemod-2001','revision')
    if label=='events26':
        need(str(y) in r['field_date'] and r.get('source_section_sha256'),'official dated section')
    return w
def reason(r):
    if r.get('quarantine_reason'):return r['quarantine_reason']
    if 'possible_retrospective_cdn_substitution' in r.get('flags',[]):return 'possible_retrospective_cdn_substitution'
    if r['hostname'].rsplit('.',1)[1] not in M:return 'unmodelled_suffix'
def prepare(label):
    sub,digest,hosts=RULES[label]
    f=BASE/(sub+'.jsonl')
    src=f.with_name(f.name.replace('records','input'))
    raw=f.read_bytes()
    need(sha(raw)==digest and len(raw)>0,'wrong release')
    rows=[]; witnesses=[];quarantine=[];keys=set()
    for n,(r,x) in enumerate(zip(map(json.loads,raw.splitlines()),map(json.loads,src.read_bytes().splitlines()),strict=True),1):
        need(r==dict(x,source_row=src.relative_to(WORK).as_posix()+'#'+str(n)),'source row changed')
        w=check(label,r,hosts)
        keys.add((r['year'],r['hostname']))
        why=reason(r)
        if why:quarantine.append(dict(r,quarantine_reason=why))
        else:rows.append(r)
        witnesses.append(w)
    for year in sorted({y for y,h in keys}):
        b=SortedHosts(B/(str(year)+'.txt'))
        try:need(not any(b.lookup(h)[1]for y,h in keys if y==year),'B overlap')
        finally:b.close()
    return digest,witnesses,rows,quarantine
def build(label,digest,witnesses,rows,quarantine):
    folder=Q/label
    folder.mkdir(exist_ok=True)
    if quarantine:keep(folder/'quarantine.jsonl',b''.join(map(pack,quarantine)))
    if not rows:return
    data=b''.join(map(pack,rows))
    keep(folder/'records.jsonl',data)
    env=dict(os.environ,CREEPERMAN_INBOX_LABEL=label,CREEPERMAN_INBOX_SHA=sha(data))
    subprocess.run([sys.executable,'-B','-X','utf8',str(WORK/'cloud/pace-inbox.py'),'discovery6/'+label+'/records.jsonl'],check=True,env=env)
    raw=b''.join(pack(dict(r,status='unreviewed',evidence=r.get('evidence','dated_reference')))for r in rows)
    d=sha(raw)
    need(gzip.decompress((WORK/'cloud'/(d+'.jsonl.gz')).read_bytes())==raw and d in (folder/'push.sh').read_text(),'cloud payload')
    kept={(r['year'],r['hostname']) for r in rows}
    report=dict(digest=d,rows=len(rows),keys=len(kept),source_sha=digest,records_sha=sha(data),in_pool=len(witnesses),
        literal=sum(bool(r.get('literal_url'))for r in rows),quarantined=len(quarantine),push_sha=sha((folder/'push.sh').read_bytes()),
        annual_website_evidence=0,possible_link_update=sum(bool(set(r.get('flags',[]))&RISK) for r in rows))
    keep(folder/'receipts.json',pack(report))
    print(label,len(kept),'outside',len(rows),'rows',len(quarantine),'quarantined')
def batch(labels):
    # The individual verified upload bodies share a single scan and one receiver check.
    full=''
    receipts=[]
    for i,label in enumerate(labels):
        p=Q/label
        offer=json.loads((p/'receipts.json').read_bytes());dig=offer['digest']
        buf=(p/'push.sh').read_bytes()
        need(sha(buf)==offer['push_sha'] and offer['source_sha']==RULES[label][1],'stale publisher')
        head,rest=buf.decode().split('cd "$prod/recall/inbox"\n')
        part,footer=rest.split('cd "$prod"\n')
        if i==0:header,tail,first=head,footer,dig
        need(header==head and tail.replace(first,dig)==footer and dig not in receipts,'incompatible publishers')
        full+=part
        receipts.append(dig)
    combined=header+'cd "$prod/recall/inbox"\n'+full+'cd "$prod"\n'+tail.replace(repr([first]),repr(receipts))
    need(all(combined.count(d)==3 for d in receipts),'batch verification')
    return combined.encode()
def main(labels,name):
    need(all(re.fullmatch('[d-z][a-z0-9]*',k) for k in labels),'unsupported inbox label')
    checked={k:prepare(k) for k in labels}
    keyset=set()
    with EvidencePool(LEDGER)as pool:
        pool.db.execute('PRAGMA cache_size=-8192')
        for label,(digest,allrows,rows,quarantine)in checked.items():
            print(label,pool.put('merge:'+digest,iter(allrows)))
            keyset.update((r['year'],r['hostname'])for r in rows)
        stats=Counter()
        for key in keyset:
            row=pool.db.execute('SELECT channels,urls,identical FROM state WHERE year=? AND hostname=?',key).fetchone()
            if row:
                stats['multiple']+=1;stats['cross']+=int(row[0]>1);stats['same_url']+=int(row[2]>0)
        print('distinct retained',len(keyset),'conditional before cloud',sum(M[h.rsplit('.',1)[-1]] for y,h in keyset),'cross check',dict(stats))
    for k,v in checked.items():build(k,*v)
    keep(BASE/(name+'.sh'),batch([k for k in labels if checked[k][2]]))
if __name__=='__main__':
    labels=list(RULES)
    if sys.argv[1:]==['--validate']:
        for k in labels:
            d,ws,rows,q=prepare(k);print(k,len(ws),len(rows),len(q))
    elif not sys.argv[1:]:main(labels,'directory')
    else:raise SystemExit('unexpected arguments')
