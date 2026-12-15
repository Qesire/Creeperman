"""Limited, restartable Wayback CDX year checks against exact candidate hosts."""
from pathlib import Path
from urllib.parse import urlsplit
import datetime,hashlib,json,time,re,sys,argparse,os,gzip
import requests

def plan(src, state):
    items=json.load(gzip.open(src))["rows"]
    pool={}
    for rec in items:
        r=rec["first"]
        y=rec["year"]
        h=rec["hostname"]
        if not y or not 1996<=y<=2001 or not re.fullmatch(r"[a-z0-9.-]+\.[a-z]{2,63}",h):
            continue
        if not h.endswith(('.fi','.gov','.com','.net','.org','.edu','.uk','.ca','.au','.fr','.de','.nl','.it','.us','.ie','.ch','.es','.dk','.hu','.nz','.jp','.be','.at','.cz','.br','.se','.no','.pt')):
            continue
        if h.startswith("www.") and h.count(".")<2:
            continue
        if rec["reviewed_mask"] & (1<<(y-1996)) or rec["baseline_mask"] & (1<<(y-1996)):
            continue
        # Prefer dated, identified URLs and then unrepresented names.
        fam=r.get('source_family','')
        bucket=('directory' if fam=='debian_bookmark_collection' or r.get('directory_field')
                else 'new_grant' if fam=='traficom' and not rec['baseline_mask']
                else 'new_case' if fam.startswith(('icann','wipo')) and not rec['baseline_mask']
                else 'new_url' if not rec['baseline_mask'] and r.get('role')=='href'
                else 'later_case' if fam.startswith('icann')
                else 'other')
        k=(h,y)
        if k not in pool:
            pool[k]=dict(hostname=h,year=y,bucket=bucket,receipt=rec['batch_digest']+'/'+str(rec['line']),
                         weight=float(rec['weight_if_approved']))
    classes=['new_url','new_grant','new_case','directory','later_case','other']
    by={k:[] for k in classes}
    for v in pool.values():
        by[v['bucket']].append(v)
    for b in by.values():
        b.sort(key=lambda v:(-v['weight'],hashlib.sha256(str(v).encode()).hexdigest()))
    return [by[k][i] for i in range(max(map(len,by.values()))) for k in classes if len(by[k])>i]


def run(src,state,budget,delay):
    state.mkdir(exist_ok=True,parents=True)
    cooldown=state/'endpoint.retry_after'
    if cooldown.exists() and int(cooldown.read_text())>time.time():
        print('endpoint cooling down until UTC', datetime.datetime.fromtimestamp(int(cooldown.read_text()),datetime.timezone.utc))
        return
    s=requests.Session()
    s.headers['User-Agent']='Creeperman-Historical-Archive-Research/1.0 (year evidence)'
    attempts=bad=0
    for item in plan(src,state):
        h,y=item['hostname'],item['year']
        ident=hashlib.sha256(f'{h}/{y}'.encode()).hexdigest()[:24]
        path=state/(ident+'.json')
        entry=json.loads(path.read_bytes()) if path.exists() else {**item,'pages':[]}
        if entry.get('state') in ('matched','finished') or entry.get('retry_after',0)>time.time():
            continue
        while attempts<budget:
            params={'url':h,'matchType':'host','from':y,'to':y,'fl':'timestamp,original,statuscode,mimetype,digest',
                    'filter':'original:https?://'+re.escape(h)+'(?::[0-9]+)?(?:/.*)?','output':'json',
                    'limit':50,'showResumeKey':'true'}
            if entry.get('resume'):params['resumeKey']=entry['resume']
            url=requests.Request('GET','https://web.archive.org/cdx/search/cdx',params=params).prepare().url
            n=len(entry['pages'])
            row={'url':url,'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'hits':[]}
            entry['state']='pending'
            attempts+=1
            try:
                resp=s.get(url,timeout=(6,18),allow_redirects=False)
                row['status']=resp.status_code
                if resp.status_code!=200:raise ValueError('non_200')
                data=resp.json()
                if not isinstance(data,list) or (data and data[0]!=params['fl'].split(',')):raise ValueError('header')
                response=state/(ident+f'.{n}.body')
                response.write_bytes(resp.content)
                row.update(file=response.name,sha256=hashlib.sha256(resp.content).hexdigest())
                more=None
                for i,line in enumerate(data[1:],1):
                    if not line:continue
                    if len(line)==1:
                        more=line[0]
                        continue
                    stamp,orig,status,mime,digest=line
                    if (re.fullmatch(str(y)+r'\d{10}',stamp) and urlsplit(orig).hostname==h
                            and urlsplit(orig).scheme in ('http','https') and not urlsplit(orig).username):
                        datetime.datetime.strptime(stamp,'%Y%m%d%H%M%S')
                        row['hits'].append(dict(index=i,timestamp=stamp,original=orig,status=status,
                                                mime=mime,digest=digest))
                if more and more==entry.get('resume'):raise ValueError('stalled_cursor')
                if len(data)>=51 and not more:row['page_boundary_uncertain']=True
                entry['resume']=more
                entry['state']=('matched' if row['hits'] else 'next' if more else
                                'pending' if row.get('page_boundary_uncertain') else 'finished')
                bad=0
            except (requests.RequestException,ValueError,TypeError) as exc:
                row['error']=type(exc).__name__
                bad+=1
            entry['pages'].append(row)
            if entry['state']=='pending':entry['retry_after']=int(time.time()+3600)
            tmp=path.with_suffix('.tmp')
            tmp.write_text(json.dumps(entry,sort_keys=True),encoding='utf8')
            os.replace(tmp,path)
            if row['hits'] or attempts%20==0:print(attempts,h,y,entry['state'],len(row['hits']),flush=True)
            if row.get('status') in (403,429) or bad>=3:
                pause=3600
                if row.get('status') in (403,429,503):
                    retry=resp.headers.get('Retry-After','')
                    if retry.isdecimal():pause=max(pause,int(retry))
                marker=state/'endpoint.retry_after.tmp'
                marker.write_text(str(int(time.time()+pause)),encoding='ascii')
                os.replace(marker,cooldown)
                print('endpoint cooldown',row.get('status'),bad)
                return
            if attempts>=budget:return
            time.sleep(delay)
            if entry['state']!='next':break


if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('snapshot',type=Path)
    a.add_argument('state',type=Path)
    a.add_argument('--budget',type=int,default=48)
    a.add_argument('--delay',type=float,default=2.0)
    o=a.parse_args()
    if o.budget<1 or o.delay<1.5:a.error('use a positive batch and a cautious delay')
    run(o.snapshot,o.state,o.budget,o.delay)

