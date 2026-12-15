"""Build an auditable, offline working batch. No settlement writes or network calls."""
from __future__ import annotations
import argparse,hashlib,json,gzip,io,csv,mmap,re,collections,os
from pathlib import Path
from urllib.parse import urlsplit
from decimal import Decimal
from datetime import datetime
from contextlib import nullcontext

YEARS=tuple(range(1996,2002))
RULE=re.compile(r'(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}\Z')
def enc(x):
    return (json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False)+'\n').encode()
def digest(path):
    with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def read(p):
    return json.loads(p.read_bytes())
def lines(p):
    return [json.loads(b) for b in p.read_bytes().splitlines() if b]
def write(p,rows):
    p.write_bytes(b''.join(enc(r) for r in rows))
def txt(p,values):
    p.write_bytes(b''.join((v+'\n').encode('ascii') for v in sorted(set(values))))
def gate(h,tld):
    if not isinstance(h,str) or h!=h.strip().lower() or len(h)>253 or not RULE.fullmatch(h):
        return 'invalid_hostname'
    if re.fullmatch(r'www\.[a-z]+',h):return 'www_single_label'
    parts=h.split('.')
    if parts[-1] not in tld:return 'terminal_tld_not_listed'
    for i in range(2,len(parts)//2+1):
        if parts[-i:]==parts[-2*i:-i]:return 'repeated_terminal_suffix'
    return ''
def annual_years(mask):
    return [y for y in YEARS if mask & (1<<(y-1996))]
def lookup(mm,h):
    """Return the exact raw insertion offset in a frozen lower-case LF sorted file."""
    target=h.encode('ascii')
    lo,hi=0,len(mm)
    while lo<hi:
        mid=(lo+hi)//2
        i=mm.rfind(b'\n',lo,mid)+1
        if i<lo:i=lo
        j=mm.find(b'\n',mid)
        j=len(mm) if j<0 else j
        got=mm[i:j].rstrip(b'\r')
        if got==target:return i,True
        if got<target:lo=j+1
        else:hi=i
    return lo,False
def mix(src,expected,hs,out):
    """Verified baseline hash binds the prior normalization, uniqueness and sorting audit."""
    if expected['status']!='OK' or any(expected[f] for f in ['normalized_order_inversions','adjacent_duplicates','invalid_records']):
        raise ValueError("fresh full baseline audit required")
    if src.stat().st_size!=expected['bytes']:raise ValueError('size mismatch')
    with src.open('rb') as fd,mmap.mmap(fd.fileno(),0,access=mmap.ACCESS_READ) as mm:
        points=[]
        for h in sorted(set(hs)):
            off,exists=lookup(mm,h)
            if exists:raise ValueError(f'baseline overlap: {h}')
            points.append((off,(h+'\n').encode('ascii')))
        if points!=sorted(points):raise ValueError('insertion order')
        base=hashlib.sha256()
        merged=hashlib.sha256()
        start=0
        temp=out.with_suffix('.tmp') if out else None
        with (temp.open('wb') if temp else nullcontext()) as stream:
            for off,b in points+[(len(mm),b'')]:
                for pos in range(start,off,4<<20):
                    buf=mm[pos:min(off,pos+(4<<20))]
                    base.update(buf)
                    merged.update(buf)
                    if stream:stream.write(buf)
                if b and off==len(mm) and mm[-1:]!=b'\n' and start!=off:b=b'\n'+b
                merged.update(b)
                if stream:stream.write(b)
                start=off
        if base.hexdigest()!=expected['sha256']:raise ValueError('baseline fingerprint mismatch')
        if temp:
            if digest(temp)!=merged.hexdigest():raise ValueError('merged file verification failed')
            os.replace(temp,out)
        return merged.hexdigest()
def csvout(path,rows):
    if not rows:return
    with path.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=rows[0])
        w.writeheader()
        for r in rows:
            w.writerow({k:("'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@')) else v) for k,v in r.items()})
def build(root,baseline,merged=None):
    raw=root/'inputs'
    evidence=root/'evidence'
    reports=root/'reports'
    for d in (evidence,reports,root/'extended_years',root/'review',root/'candidates'):
        d.mkdir(exist_ok=True,parents=True)
    audit=read(raw/'baseline_summary.json')
    if baseline.name!=audit['baseline']:raise ValueError('wrong baseline')
    if merged:
        merged.mkdir(parents=True,exist_ok=True)
        if baseline.resolve()==merged.resolve() or merged.resolve()==root.resolve():raise ValueError('choose a separate merge directory')
    model=raw/'q2_tld_top_langs.json'
    if digest(model)!=audit['model_sha256']:raise ValueError('wrong English model')
    m=json.loads(model.read_bytes(),parse_float=Decimal)
    weights={str(t).lower():Decimal(str(v))/100 for t,lang,v in zip(m['tld'],m['lang'],m['perc_of_tld'],strict=True) if t and lang=='eng'}
    if len(weights)!=audit['model_english_tld_count']:raise ValueError('weight table mismatch')
    tlds={s.lower() for s in (raw/'iana.txt').read_text().splitlines() if not s.startswith('#')}
    snapshot=json.load(gzip.open(raw/'snapshot.json.gz'))
    binding=snapshot['snapshot']['baseline_binding']
    if snapshot['snapshot']['baseline']!=baseline.name:raise ValueError('snapshot mismatch')
    active={}
    exclude=[]
    def reject(h,y,reason,source,line,ref):
        exclude.append(dict(hostname=h,year=y,scope='year' if y else 'candidate',reason=reason,source=source,
                            locator=str(line),normalization='lowercase exact host, retained separately',reference=ref))
    candidates=[]
    def add(x):
        h=x['hostname'];y=x['year']
        if y not in YEARS or gate(h,tlds):raise ValueError('bad evidence key')
        if not all(x.get(k) for k in ('source','locator','date_basis','source_sha256','method')):raise ValueError(('provenance',h))
        if not re.fullmatch('[a-f0-9]{64}',x['source_sha256']):raise ValueError('malformed checksum')
        active.setdefault((y,h),x)
    loc={(x['year'],x['hostname']):x for x in lines(raw/'locators.jsonl')}
    raw_a=lines(raw/'reviewed.jsonl')
    allowed=set((x['year'],x['hostname']) for x in lines(raw/'legacy_export_membership.jsonl'))
    if len(raw_a)!=snapshot['reviewed']:raise ValueError('reviewed count changed')
    for n,r in enumerate(raw_a,1):
        h=r['hostname'];y=r['year'];k=(y,h)
        if r['authority']!=binding or r['validation_status']!='verified_web_year':raise ValueError('authority mismatch')
        if k not in allowed or gate(h,tlds) or r.get('evidence',{}).get('year_evidence_for_target') is False:
            reject(h,y,gate(h,tlds) or 'reviewer_explicit_target_year_false_or_export_excluded','reviewed.jsonl',n,r['evidence_id'])
            candidates.append(dict(hostname=h,year=y,source='legacy',reason='annual_export_withheld',locator=r['record_locator'],receipt=f'reviewed.jsonl#{n}'))
            continue
        z=loc.get(k,{})
        ref=z.get('source_url') or r.get('source_url') or z.get('source_file') or r.get('original_url')
        add(dict(year=y,hostname=h,group='reviewed_'+r['evidence_type'],source=ref,
                 source_file=z.get('source_file') or 'reviewed.jsonl',source_sha256=r['source_sha256'],
                 locator=r['record_locator'],date_basis=r['date_semantics'],method=r['reason'],
                 original_url=r.get('original_url'),reference=f'inputs/reviewed.jsonl#{n}',review='legacy_local_export'))
    classes=collections.Counter()
    for f in sorted((raw/'archive').glob('*.json')):
        rec=read(f)
        if rec['endpoint']!='cdx':continue
        classes[rec['outcome']]+=1
        if not rec.get('matches'):continue
        body=f.with_suffix('.body')
        if digest(body)!=rec['sha256']:raise ValueError('CDX payload changed')
        for i,line in enumerate(read(body)[1:],1):
            if len(line)!=5:continue
            stamp,url,code,mime,sha1=line
            if (not re.fullmatch('[0-9]{14}',stamp) or urlsplit(url).hostname!=rec['hostname']
                    or int(stamp[:4])!=rec['year'] or urlsplit(url).scheme not in ('http','https')):continue
            datetime.strptime(stamp,'%Y%m%d%H%M%S')
            if not (code=='200' and mime=='text/html'):continue
            add(dict(year=rec['year'],hostname=rec['hostname'],group='new_cdx',source=rec['request_url'],
                     source_file='inputs/archive/'+body.name,source_sha256=rec['sha256'],locator=f'CDX array index {i}',
                     date_basis=f'Wayback UTC {stamp}',method='Exact original URL host and capture year, HTTP 200 text/html',
                     original_url=url,reference='inputs/archive/'+body.name+f'#{i}',review='local_capture_check'))
    proposals=[]
    for n,r in enumerate(lines(raw/'directory_evidence.jsonl'),1):
        h=r['hostname'];year=r['year'];a=r['date_evidence']
        if (urlsplit(r['original_url']).hostname or '').removesuffix('.')!=h or r['href_host']!=h or int(a['date'][:4])!=year:
            raise ValueError(('directory binding',h))
        if (year,h) in active:continue
        if (r['authority']=='IANA / ICANN root-whois' and a['basis']=='iana_page_updated'
                and 'URL for registration services' in r['entry_title']
                and r['entry_structure_test']=='exact_selector_reproduced_wrong_position_rejected'
                and r['original_url'].startswith(('http://','https://'))):
            add(dict(year=year,hostname=h,group='new_iana_web_directory',source=r['source_url'],
                     source_file=r['member'],source_sha256=r['sha256'],locator=f"{r['member']}:L{r['line']}",
                     date_basis=a['page']['raw']+' at '+a['locator'],method='IANA dated service web URL directory, exact href. No registration date inference.',
                     original_url=r['original_url'],reference=f'inputs/directory_evidence.jsonl#{n}',review='local_directory_check'))
        elif (r['authority']=='The Debian Bookmark Collection' and a['basis']=='bookmarks_version_changelog'
              and r['entry_structure_test']=='exact_selector_reproduced_wrong_position_rejected'
              and r['member_date'][:4]==str(year) and r['entry_title'] and r['category']
              and r['original_url'].startswith(('http://','https://'))):
            add(dict(year=year,hostname=h,group='new_debian_bookmarks',source=r['source_url'],
                     source_file=r['member'],source_sha256=r['sha256'],locator=r['record_locator'],
                     date_basis='Debian Bookmarks '+a['date']+' '+a['locator']+' plus contemporaneous member '+r['member_date'][:10],
                     method='Exact href, title and category. Literal spelling preserved. '+str(r['flags']),
                     original_url=r['original_url'],reference=f'inputs/directory_evidence.jsonl#{n}',review='proposed_directory_only'))
        else:proposals.append(r)
    for n,r in enumerate(lines(raw/'consultants.jsonl'),1):
        h=r['hostname'];year=r['year']
        if (urlsplit(r['original_url']).hostname!=h or urlsplit(r['original_url']).scheme not in ('http','https')
            or r['member_date'][:4]!=str(year) or r['publication_date'][:4]!=str(year)
            or r['directory_field'].strip().rstrip(':') not in ('Company URL','URL') or not r['title']):
            raise ValueError(('Consultants HOWTO directory binding',h))
        add(dict(year=year,hostname=h,group='new_consultants_directory',source=r['source_url'],
                 source_file=r['member'],source_sha256=r['sha256'],locator=r['locator'],
                 date_basis='Consultants HOWTO '+r['publication_date']+' '+r['version']+' line 3 and tar member '+r['member_date'][:10],
                 method='Dated consultant listing. Exact '+r['directory_field']+' field under numbered entry. Literal spelling preserved.',
                 original_url=r['original_url'],reference=f'inputs/consultants.jsonl#{n}',review='proposed_directory_only'))
    write(root/'review'/'dated_directory.jsonl',proposals)
    blocked={(r['year'],r['hostname']) for r in lines(raw/'exceptions.jsonl')}
    blocked.update((r['year'],r['hostname']) for r in proposals if 'split_label_and_unusual_suffix' in r['flags'])
    for j,r in enumerate(snapshot['rows'],1):
        h=r['hostname'];y=r['year'];x=r['first']
        source=x.get('source_family') or x.get('placement') or x.get('evidence') or x.get('kind') or 'other'
        ref=r['batch_digest']+'/'+str(r['line'])
        if (y,h) in active:
            reject(h,y,'moved_to_preliminary_annual',source,x.get('locator'),ref)
            continue
        reason=gate(h,tlds)
        if (y,h) in blocked:reason='extraction_artifact_or_unverified_target'
        if reason:
            reject(h,y,reason,source,x.get('locator'),ref)
            continue
        candidates.append(dict(hostname=h,year=y,source=source,reason='unresolved_year' if not y else 'year_hint_only',
                               locator=x.get('locator'),receipt=ref))
    eligible={};known=set()
    for y,h in active:known.add(h)
    blocked_names={h for _,h in blocked}
    for x in candidates:
        h=x['hostname']
        if gate(h,tlds) or h in blocked_names:
            reject(h,x['year'],'quarantine',x['source'],x['locator'],x['receipt'])
        elif h not in known:eligible.setdefault(h,x)
    byyear={}
    checked=sorted({h for _,h in active})
    baseline_hosts=set()
    known_in_b=set()
    for a in audit['years']:
        y=a['year'];file=baseline/f'{y}.txt'
        hs=sorted(h for yr,h in active if yr==y)
        with file.open('rb') as fp,mmap.mmap(fp.fileno(),0,access=mmap.ACCESS_READ) as mm:
            for h in sorted(eligible.keys()-known_in_b):
                if lookup(mm,h)[1]:known_in_b.add(h)
            baseline_hosts.update(h for h in checked if lookup(mm,h)[1])
        computed=mix(file,a,hs,(merged/f'{y}.txt') if merged else None)
        txt(root/f'{y}.txt',hs)
        increment=sum((weights.get(h.rsplit('.',1)[-1],Decimal(0)) for h in hs),Decimal(0))
        b=Decimal(a['equivalent_english_domains'])
        byyear[y]=dict(count=len(hs),baseline_count=a['unique_valid_domains'],baseline_eed=str(b),
                       overlap=0,increment=str(increment),merged_eed=str(b+increment),
                       merged_count=len(hs)+a['unique_valid_domains'],merged_sha256=computed)
    pool=eligible.keys()-known_in_b
    txt(root/'candidate_pool.txt',pool)
    for r in candidates:
        h=r['hostname']
        if h in known or h in known_in_b:
            reject(h,r['year'],'known_in_annual_or_baseline_other_year',r['source'],r['locator'],r['receipt'])
    write(root/'candidates'/'year_hints.jsonl',candidates)
    write(root/'review'/'exclusions.jsonl',exclude)
    flat=[];stats=collections.defaultdict(list);candidate_stats=collections.Counter()
    for h in pool:candidate_stats[eligible[h]['source']]+=1
    for i,k in enumerate(sorted(active),1):
        x=active[k].copy()
        x['id']=f'E{i:04}';x['weight']=str(weights.get(k[1].rsplit('.',1)[-1],Decimal(0)))
        stats[x['group']].append(Decimal(x['weight']))
        flat.append(x)
    write(evidence/'annual.jsonl',flat)
    csvout(evidence/'annual.csv',flat)
    csvout(reports/'source_yield.csv',[dict(group=k,annual=len(stats[k]),local_increment=str(sum(stats[k])),
           extended=0,candidate_only=candidate_stats[k]) for k in sorted(set(stats)|set(candidate_stats))])
    inc=sum(Decimal(x['increment']) for x in byyear.values())
    base=sum(Decimal(x['baseline_eed']) for x in byyear.values())
    report=dict(baseline=baseline.name,annual_count=len(active),unique_hosts=len(checked),
                new_hosts=len(set(checked)-baseline_hosts),years=byyear,baseline_eed=str(base),
                local_increment=str(inc),local_merged=str(base+inc),local_growth_percent=str(inc*100/base),
                minimum=str(base/100),shortfall=str(max(0,base/100-inc)),local_minimum_reached=inc>=base/100,
                confirmed_increment=None,confirmed_percentage=None,official_receipt=None,
                extended_count=0,extended_baseline=None,extended_approved_net=None,combined_official_net=None,
                candidate_count=len(pool),candidate_weight=str(sum(weights.get(h.rsplit('.',1)[1],0) for h in pool)),
                rejected_or_rerouted=len(exclude),cdx_sample=classes,directory_review=len(proposals),
                by_source={k:[len(v),str(sum(v))] for k,v in stats.items() if v})
    csvout(reports/'review_groups.csv',[dict(year=x['year'],hostname=x['hostname'],group=x['group'],
            evidence_id=x['id'],weight=x['weight'],review=x['review'],source=x['source'],
            reference=x['reference'],year_basis=x['date_basis']) for x in flat])
    (reports/'reconciliation.json').write_bytes(enc(report))
    (root/'extended_years'/'manifest.json').write_bytes(enc(dict(rows=0,years=[],official_score=None)))
    print(json.dumps({k:v for k,v in report.items() if k!='years'},ensure_ascii=False))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('root',type=Path)
    ap.add_argument('baseline',type=Path)
    ap.add_argument('--merged',type=Path)
    o=ap.parse_args()
    build(o.root,o.baseline,o.merged)

