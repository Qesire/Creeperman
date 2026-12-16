"""Independent archival origins. One lane per verified provider, no redirects or target visits."""
from pathlib import Path
import collections,concurrent.futures as cf,hashlib,io,json,os,re,sqlite3,sys,time
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin,urlsplit
import requests
from bs4 import BeautifulSoup
from protego import Protego
UA='PeriodicalHistory'
UNT='texashistory.unt.edu'
IW='iwparchives.jp'
SC='scout.wisc.edu'
ED='files.eric.ed.gov'
GI='www.govinfo.gov'
GAO='/content/pkg/GAOREPORTS-GGD-97-86S/html/GAOREPORTS-GGD-97-86S.htm'
LW='lwn.net'
DL='www.dlib.org'
GAO2='/content/pkg/GAOREPORTS-GAO-01-147R/html/GAOREPORTS-GAO-01-147R.htm'
ERIC96={'417916':'1998-03-00','439703':'2000-04-00','437072':'1999-11-00','428003':'1998-00-00','433567':'1999-08-00','454525':'2001-00-00','430584':'1999-07-00'}
ST='web.stanford.edu'
TR='www.cs.trinity.edu'
UB='www.acsu.buffalo.edu'
STBASE='/group/swain/nsflibnews/'
SEEDS={
 ST:[STBASE+'index.html',STBASE+'1999/stan991115.html',STBASE+'2001/stan011214.html',STBASE+'2001/stan010718.html'],
 TR:['/~rjensen/book99b.htm']+['/rjensen/Webjen/book01q'+str(i)+'.htm' for i in range(1,5)],
 UB:['/~ulcjh/bh199rr.html'],
 LW:['/archives/','/1999/1202/bigpage.php3','/1999/1021/bigpage.php3','/1999/1223/bigpage.php3','/1999/1230/bigpage.php3','/1999/1111/bigpage.php3','/2000/0127/bigpage.php3','/2001/0524/bigpage.php3'],
 DL:['/back.html','/dlib/december99/12clips.html'],
 UNT:['/ark:/67531/metapth1410650/'],
 IW:['/internet-magazine','/internet-magazine/bnpdf199709032'],
 SC:['/report/past','/report/1997/1003'],
 ED:['/fulltext/ED425338.pdf','/fulltext/ED415048.pdf']+['/fulltext/ED'+k+'.pdf'for k in ERIC96],GI:[GAO,GAO2]}
YEAR=r'(?:199[6-9]|200[01])'
PATH={
 ST:re.escape(STBASE)+r'(?:index\.html|'+YEAR+r'/stan\d{6}\.html)',
 TR:r'/(?:~rjensen/book99b|rjensen/Webjen/book01q[1-4])\.htm',
 UB:r'/~ulcjh/bh199rr\.html',
 UNT:r'/ark:/67531/metapth[0-9]+/(?:urls\.txt)?',
 IW:r'(?:/internet-magazine(?:/bnpdf'+YEAR+r'\d{5})?|/wp-content/themes/twentytwelve/bn/pdf/im'+YEAR+r'\d\d[-a-zA-Z0-9_]+\.pdf)',
 SC:r'/report/(?:past(?:\?page=\d{1,3})?|'+YEAR+r'/\d{4}/?)',
 ED:r'/fulltext/ED(?:425338|415048|'+'|'.join(ERIC96)+r')\.pdf',GI:re.escape(GAO)+'|'+re.escape(GAO2),
 LW:r'/(?:archives/|(?:199[89]|200[01])/\d{4}/(?:bigpage\.php3)?)',
 DL:r'/(?:back\.html|dlib/[a-z]{3,10}(?:9[6-9]|0[01])/\d{2}(?:clips|contents)\.html)'}
ROOT=Path(__file__).resolve().parent
W=ROOT.parent if ROOT.name=='discovery6' else ROOT.parents[1]
sys.path.insert(0,str(W/'discovery6'))
DATA=W/'discovery92/data'
sha=lambda b:hashlib.sha256(b).hexdigest()
def allowed(h,url):
    return h in PATH and url.startswith('https://'+h+'/') and bool(re.fullmatch(PATH[h],url[len(h)+8:]))
def delay(header,now):
    try:return max(0,int(header))
    except (TypeError,ValueError):
        try:return max(0,parsedate_to_datetime(header).timestamp()-now)
        except (TypeError,ValueError,OverflowError,AttributeError):return 0
def reason(status,headers,body):
    if status in (401,403,407,451):return 'denied'
    if status in (408,425,429,503) or status>=500 or 'Retry-After' in headers:return 'pressure'
    if any(str(headers.get(k,'')).strip()=='0' for k in ('RateLimit-Remaining','X-RateLimit-Remaining')):return 'quota'
    s=body[:8192].lower()
    if not s.startswith(b'%pdf') and any(t in s for t in (b'captcha-delivery',b'cf-chl-',b'checking your browser',b'too many requests',b'rate limit exceeded',b'please slow down',b'please try again later',b'unusual traffic',b'access denied',b'just a moment...',b'verify you are human')):return 'challenge'
    return ''
def init(db):
    db.executescript("""
    create table if not exists jobs(url text primary key,h text,parent text,stamp text,priority integer,state text default 'queued',attempts integer default 0,received integer,digest text,detail text,bytes integer,ms integer);
    create index if not exists ready on jobs(h,state,priority);
    create table if not exists providers(h text primary key,due real default 0,gap real default 1,failures integer default 0,status text default '',robots text,expires real default 0,latency real default 0);
    create table if not exists evidence(year integer,hostname text,url text,digest text,stamp text,locator text,literal text,kind text,units integer,primary key(year,hostname,url));
    create table if not exists responses(h text,url text,at real,status integer,duration real,bytes integer,reason text);
    create table if not exists parents(url text,parent text,primary key(url,parent));
    """)
    with db:
        db.execute("update jobs set state='queued',detail='heading replay' where h=? and state='parse_review' and detail='ValueError missing Scout date' and attempts=1",(SC,))
        db.execute("update jobs set state='restricted_pending' where h=? and url like '%.pdf' and state='queued' and exists(select 1 from jobs where h=? and detail='ValueError restricted PDF')",(IW,IW))
        # Revisit only parse misses, once, on the existing provider clock.
        db.execute("update jobs set state='queued',detail='wider issue date' where h=? and state='parse_review' and detail='ValueError missing LWN issue date' and attempts=1",(LW,))
        db.execute("""update jobs set state='queued',detail='retry corrected parser'
            where state='parse_review' and attempts=1 and ((h=? and detail='ValueError Invalid IPv6 URL')
            or (h=? and detail='ValueError mismatched Stanford issue'))""",(LW,ST))
        for h,paths in SEEDS.items():
            db.execute('insert or ignore into providers(h)values(?)',(h,))
            for path in paths:enqueue(db,h,'https://'+h+path,'seed','',0)
def enqueue(db,h,u,parent,stamp,priority):
    if not allowed(h,u):return
    db.execute('insert or ignore into jobs(url,h,parent,stamp,priority)values(?,?,?,?,?)',(u,h,parent,stamp,priority))
    db.execute('insert or ignore into parents values(?,?)',(u,parent))
def receipt(h,url,stamp,b):
    """Return only real catalogue links and independently dated evidence."""
    jobs=[];parts=[];kind='catalogue'
    def add(u,s='',p=5):
        try:link=urljoin(url,u).split('#')[0]
        except ValueError:return
        if allowed(h,link) and link!=url:jobs.append((link,s,p))
    if url.endswith('.pdf'):
        if not b.startswith(b'%PDF-'):raise ValueError('invalid PDF')
        from pypdf import PdfReader
        pdf=PdfReader(io.BytesIO(b))
        if pdf.is_encrypted:
            from pypdf.constants import UserAccessPermissions
            if not ((pdf.user_access_permissions or 0) & UserAccessPermissions.EXTRACT):
                raise ValueError('restricted PDF')
        if len(pdf.pages)>(460 if h==ED else 150):raise ValueError('long PDF')
        if h==ED:
            first=' '.join((x.extract_text() or '') for x in list(pdf.pages)[:3])
            ed=url[-10:-4]
            if ed in ERIC96:
                full=ERIC96[ed]
                if 'ED'+ed not in re.sub(r'\s+','',first[:1500]) or full not in first[:1500]:raise ValueError('missing dated ERIC cover')
                stamp=full.split('-00')[0]
            elif url.endswith('/ED415048.pdf'):
                if not re.search(r'(?i)Nov(?:ember)?\s+0?3,?\s+1997|1997-11-03|3\s+Nov\s+97',first):raise ValueError('missing ERIC date')
                stamp='1997-11-03'
            else:
                if not re.search(r'(?i)Feb(?:ruary)?[ .,-]+1998|1998[- /]02',first):raise ValueError('missing ERIC publication date')
                stamp='1998-02'
        elif not stamp or '/im'+stamp[:4]+stamp[5:7] not in url:raise ValueError('issue mismatch')
        kind='pdf-text'
        for i,x in enumerate(pdf.pages,1):
            parts.append((f'page:{i}',x.extract_text() or ''))
    elif url.endswith('urls.txt'):
        if not stamp or b'<html' in b[:1000].lower():raise ValueError('bad derived list')
        kind='derived-urls'
        parts=[('line:'+str(i),v.strip()) for i,v in enumerate(b.decode('utf8').splitlines(),1)]
    else:
        doc=BeautifulSoup(b,'lxml')
        title=doc.title.get_text(' ',strip=True) if doc.title else ''
        links=[a.get('href','')for a in doc.find_all('a',href=True)]
        if h==GI:
            text=doc.get_text(' ',strip=True)
            code,day,stamp=('GAO/GAO-01-147R','10/20/2000','2000-10-20') if url.endswith(GAO2) else ('GAO/GGD-97-86S','06/01/1997','1997-06-01')
            if code not in text[:4000] or day not in text[:4000]:raise ValueError('no GAO publication date')
            kind='official-list';parts=[('text',text)]
        if h in (ST,TR,UB):
            import datetime
            text=doc.get_text(' ',strip=True)
            if h==ST and url.endswith('index.html'):
                if 'Sci-Tech Library Newsletter' not in text:raise ValueError('unexpected archive')
                for x in links:add(x)
            else:
                if h==ST:
                    m=re.fullmatch(r'(\d{4})/stan(\d{6})\.html',url.split(STBASE)[1])
                    dt=datetime.datetime.strptime(m[2],'%y%m%d')
                    longdate=re.search(str(dt.year)+r'\s+'+dt.strftime('%B')+r'\s+0?'+str(dt.day)+r'\b',text[:1700],re.I)
                    shortdate=re.search(r'Newsletter\s+0?'+str(dt.month)+r'/0?'+str(dt.day)+'/'+dt.strftime('%y')+r'\b',title,re.I)
                    if str(dt.year)!=m[1] or 'Sci-Tech Library Newsletter' not in text[:1200] or not (longdate or shortdate):
                        raise ValueError('mismatched Stanford issue')
                    stamp=dt.date().isoformat()
                elif h==UB:
                    if '1999 Midwinter Meeting' not in text[:1400] or 'January 29, 1999' not in text[:1400]:
                        raise ValueError('unverified meeting date')
                    stamp='1999-01-29'
                elif '/Webjen/' in url:
                    q=url[-5]
                    if not re.search(r'Year\s+2001\s+Quarter\s+'+q+r'\b',text[:1400],re.I):
                        raise ValueError('unverified quarterly bookmark date')
                    stamp='2001-Q'+q
                else:
                    if not re.search(r'January\s+1\s*[-–]\s*June\s+30,\s+1999\s+Additions',text[:1400],re.I):
                        raise ValueError('unverified bookmark period')
                    # The half year is documented. Do not invent a day for each URL.
                    stamp='1999'
                kind='library'
                parts=[('link:'+str(i),v) for i,v in enumerate(links,1)]+[('text',text)]
        if h in (LW,DL):
            import datetime,calendar
            text=doc.get_text(' ',strip=True)
            for x in links:
                try:link=urljoin(url,x).split('#')[0]
                except ValueError:continue
                if h==LW and re.fullmatch(r'https://lwn\.net/(?:199[89]|200[01])/\d{4}/',link):
                    add(link,'',6)
                elif h==LW and link.endswith('/bigpage.php3'):add(link,'',2)
                elif h==DL and link.endswith(('contents.html','clips.html')):add(link,'',2 if link.endswith('clips.html') else 5)
            if h==LW and url.endswith('/bigpage.php3'):
                dt=datetime.datetime.strptime('/'.join(url.split('/')[-3:-1]),'%Y/%m%d')
                day=dt.strftime('%B')+' '+str(dt.day)+', '+str(dt.year)
                # Masthead follows a variable-length first story. Match
                # the printed month/day/year against the exact issue path.
                datepat=r'\b'+dt.strftime('%B')+r'\s+0?'+str(dt.day)+r'\s*,?\s+'+str(dt.year)+r'\b'
                if not re.search(datepat,text,re.I):raise ValueError('missing full LWN date')
                stamp=dt.date().isoformat();kind='weekly'
            if h==DL and url.endswith('clips.html'):
                dt=datetime.datetime.strptime(url.split('/')[-2],'%B%y')
                if not url.endswith(dt.strftime('%m')+'clips.html') or not re.search(dt.strftime('%B')+r'\s+'+str(dt.year),text[:1500],re.I):raise ValueError('missing D-Lib issue date')
                stamp=dt.strftime('%Y-%m');kind='monthly'
            if stamp:
                parts=[('link:'+str(i),v) for i,v in enumerate(links,1)]+[('text',text)]
        if h==IW:
            m=re.search(r'bnpdf(\d{4})(\d\d)\d{3}$',url)
            if m:
                if not re.search(m[1]+r'年0?'+str(int(m[2]))+r'月',title):raise ValueError('issue date mismatch')
                stamp=m[1]+'-'+m[2]
                for x in links:
                    if re.search(r'(?i)(yellow|guide|directory|url|bookmark|hotlist|webguide|links|sites?|review)',x) and '/im'+m[1]+m[2] in x:add(x,stamp,1)
            else:
                for x in links:
                    if 'bnpdf' in x:add(x)
        if h==UNT:
            m=re.search(r'([A-Za-z]+ \d{1,2}, '+YEAR+r')\b',title)
            if not m or 'North Texas Daily' not in title:raise ValueError('outside newspaper series or years')
            from datetime import datetime
            stamp=datetime.strptime(m[1],'%B %d, %Y').date().isoformat()
            add('urls.txt',stamp,1)
            for x in links:
                if re.fullmatch(r'/ark:/67531/metapth\d+/',x):add(x)
        if h==SC:
            if '/past' in url:
                for x in links:
                    if '/report/past?page=' in x:add(x,'',8)
                    elif '/report/' in x:add(x,'',2)
            else:
                from datetime import datetime
                m=re.search(r'([A-Z][a-z]+ \d{1,2}, '+YEAR+r')\b',title)
                if not m:
                    headings=' '.join(x.get_text(' ',strip=True) for x in doc.select('h1,h2,h3,time')[:18])
                    m=re.search(r'([A-Z][a-z]+ \d{1,2}, '+YEAR+r')\b',headings)
                if not m:raise ValueError('missing Scout date')
                dt=datetime.strptime(m[1],'%B %d, %Y')
                if not url.rstrip('/').endswith(dt.strftime('/%Y/%m%d')):raise ValueError('Scout date mismatch')
                stamp=dt.date().isoformat();kind='report'
                content=doc.select_one('article, .field-name-body, #content, main')
                if content is None:raise ValueError('missing issue body')
                for i,a in enumerate(content.select('a[href]'),1):
                    parts.append((f'link:{i}',a['href']))
                parts.append(('text',content.get_text(' ',strip=True)))
    return stamp,kind,jobs,parts
TOKEN=re.compile(r'(?i)(?<![a-z0-9_.@/:-])(?:https?://|www\.)(?:[a-z0-9-]+\.)+[a-z]{2,20}(?![a-z0-9_-])')
def extract(parts,kind):
    for loc,txt in parts:
        if kind=='derived-urls' and re.fullmatch(r'(?i)(?:[a-z0-9-]+\.)+[a-z]{2,20}',txt):
            if not re.search(r'(?i)[a-z0-9]www\.',txt):yield txt.lower(),loc,txt
        else:
            for m in TOKEN.finditer(txt):
                literal=m[0];host=literal.lower().split('://')[-1]
                yield host,loc+':char:'+str(m.start()),literal
def collect(db,h,url,stamp,b,lookups):
    import merge
    from creeperman.recall_memory import SortedHosts
    from creeperman.recall_file_filter import file_reason
    stamp,kind,jobs,parts=receipt(h,url,stamp,b)
    digest=sha(b)
    for u,s,p in jobs:enqueue(db,h,u,url,s,p)
    seen=set();new=0
    if parts:
        year=int(stamp[:4])
        if not 1996<=year<=2001:raise ValueError('date outside competition')
        if year not in lookups:lookups[year]=SortedHosts(Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')/(str(year)+'.txt'))
        for host,loc,literal in extract(parts,kind):
            if host in seen or host in SEEDS or not merge.HOST_RE.fullmatch(host):continue
            if any(len(s)>63 or s.startswith('-') or s.endswith('-')for s in host.split('.')):continue
            if file_reason(dict(hostname=host,source_url=url,locator=loc,role='web_url_host',literal=literal),host):continue
            seen.add(host)
            if host.rsplit('.',1)[-1] not in merge.weights or lookups[year].lookup(host)[1]:continue
            new+=1
            db.execute('insert or ignore into evidence values(?,?,?,?,?,?,?,?,?)',(year,host,url,digest,stamp,loc,literal,kind,int(merge.weight((year,host))*10000)))
    db.execute('update jobs set stamp=? where url=?',(stamp,url))
    return f'{kind} children={len(jobs)} hosts={len(seen)} outside={new}'

def fetch(s,url):
    t=time.monotonic()
    with s.get(url,timeout=(5,20),allow_redirects=False,stream=True) as r:
        headers=r.headers
        body=bytearray()
        if r.status_code==200 and not reason(200,headers,b''):
            cap=(16 if url.endswith('.pdf') else 6 if url.startswith('https://'+TR+'/') else 2)*1024**2
            for chunk in r.iter_content(65536):
                if len(body)+len(chunk)>cap or time.monotonic()-t>60:raise ValueError('size or duration')
                body.extend(chunk)
                if len(body)==len(chunk) and reason(200,headers,body):break
        return r.status_code,headers,bytes(body),time.monotonic()-t
def lane(folder,h,until,can_run):
    db=sqlite3.connect(folder/'frontier.db',timeout=5)
    db.row_factory=sqlite3.Row
    s=requests.Session();s.headers.update({'User-Agent':UA+'/1.0'})
    maps={}
    try:
        while time.monotonic()<until and can_run(0):
            now=time.time()
            p=db.execute('select * from providers where h=?',(h,)).fetchone()
            if p['status'] in ('denied','challenge','robots','quota'):return
            if p['due']>=now+until-time.monotonic():return
            if p['due']>now:
                time.sleep(min(1,p['due']-now));continue
            job=db.execute("select * from jobs where h=? and state='queued' order by priority,rowid limit 1",(h,)).fetchone()
            if not job:return
            # A matching, completed full edition replaces its navigation page.
            if h==LW and job['url'].endswith('/') and db.execute(
                 "select 1 from jobs where url=? and state='done' and stamp!=''",(job['url']+'bigpage.php3',)).fetchone():
                with db:db.execute("update jobs set state='covered_index' where url=?",(job['url'],))
                continue
            robots=p['expires']<=now
            gap=p['gap']
            url='https://'+h+'/robots.txt' if robots else job['url']
            if not robots:
                policy=Protego.parse(p['robots'])
                if not allowed(h,url) or not policy.can_fetch(url,UA):
                    with db:db.execute("update jobs set state='disallowed' where url=?",(url,))
                    continue
            if h==IW and url.endswith('.pdf') and db.execute("select 1 from jobs where h=? and detail='ValueError restricted PDF'",(IW,)).fetchone():
                with db:db.execute("update jobs set state='restricted_pending' where url=?",(url,))
                continue
            if not can_run(20 if url.endswith('.pdf') else 1):
                time.sleep(1)
                continue
            with db:
                db.execute("update providers set due=?,status='active' where h=?",(now+max(90,gap),h))
                if not robots:db.execute("update jobs set attempts=attempts+1 where url=?",(url,))
            if not can_run(0):return
            try:
                status,headers,b,elapsed=fetch(s,url)
                problem=reason(status,headers,b)
            except (requests.RequestException,OSError,ValueError) as err:
                status,headers,b,elapsed=0,{},b'',time.time()-now
                problem='pressure' if not isinstance(err,ValueError) else 'oversize'
            t=time.time()
            with db:db.execute('insert into responses values(?,?,?,?,?,?,?)',(h,url,t,status,elapsed,len(b),problem))
            if problem and problem!='oversize':
                failures=p['failures']+1
                wait=max(gap,delay(headers.get('Retry-After'),t),min(86400,60*2**min(failures,11)))
                with db:db.execute('update providers set status=?,due=?,failures=? where h=?',(problem,t+wait,failures,h))
                continue
            if robots:
                if status==404 and h in (ED,ST,TR,UB):raw='User-agent: *\nAllow: /'
                elif status==200 and 'text/plain' in headers.get('Content-Type','').lower():raw=b.decode('utf8','replace')
                else:
                    with db:db.execute("update providers set status='robots' where h=?",(h,))
                    return
                policy=Protego.parse(raw)
                rate=policy.request_rate(UA)
                if rate and (rate.start_time or rate.end_time or not rate.requests):
                    with db:db.execute("update providers set status='robots' where h=?",(h,))
                    return
                floor=max(policy.crawl_delay(UA) or 0,rate.seconds/rate.requests if rate else 0)
                with db:db.execute("update providers set robots=?,gap=?,expires=?,due=?,status='ready' where h=?",(raw,max(gap,floor),t+86400,t+max(gap,floor),h))
                continue
            policy=Protego.parse(p['robots']);rate=policy.request_rate(UA)
            floor=max(policy.crawl_delay(UA) or 0,rate.seconds/rate.requests if rate else 0)
            slow=bool(p['latency'] and elapsed>max(2,2*p['latency']))
            gap=max(floor,(gap+elapsed)/2 if status==200 and not slow else min(600,max(gap,elapsed)*2))
            mark='done' if status==200 else 'unavailable'
            detail='HTTP '+str(status)
            if status==200:
                try:
                    with db:detail=collect(db,h,url,job['stamp'],b,maps)
                except Exception as e:mark='parse_review';detail=type(e).__name__+' '+str(e)[:100]
            with db:
                db.execute("update jobs set state=?,received=?,digest=?,detail=?,bytes=?,ms=? where url=?",(mark,int(t),sha(b) if b else '',detail,len(b),round(elapsed*1000),url))
                db.execute("update providers set due=?,gap=?,latency=?,status=?,failures=0 where h=?",(t+gap,gap,.8*p['latency']+.2*elapsed if p['latency'] else elapsed,'slow' if slow else 'ready',h))
            del b
            # Don't wait for long provider sweeps to refresh dated evidence.
            if mark=='done' and 'outside=' in detail and not detail.endswith('outside=0') and can_run(1):
                import policy62
                from credit95 import update
                try:update(folder/'frontier.db',policy62.S/'corroboration.sqlite3')
                except (ValueError,sqlite3.Error,OSError) as err:print('credit deferred',type(err).__name__)
    finally:
        for src in maps.values():src.close()
        s.close();db.close()
def run(seconds):
    import policy62,msvcrt
    policy62.low_priority()
    def owner_alive():return True
    if len(sys.argv)>3:
        import ctypes
        from ctypes import wintypes
        k=ctypes.WinDLL('kernel32',use_last_error=True)
        k.OpenProcess.restype=wintypes.HANDLE
        handle=k.OpenProcess(0x100000,False,int(sys.argv[3]))
        if not handle:return
        def owner_alive():return k.WaitForSingleObject(wintypes.HANDLE(handle),0)==258
    DATA.mkdir(exist_ok=True,parents=True)
    with (DATA/'origins.lock').open('a+b') as f:
        f.seek(0);msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        db=sqlite3.connect(DATA/'frontier.db')
        init(db);db.close()
        def ready(cost):
            if cost:
                # Recheck the shared budget before each request. Reserve the
                # active HTTP queue and other concurrent readers. No raw cache.
                try:
                    state=json.loads((policy62.S/'capacity.json').read_bytes())
                    ctl=state['policy61']
                    queued=max(ctl['pending'],state['capacity']) if time.time()-state['at']<=10 else 0
                except (ValueError,OSError,KeyError):return False
                if policy62.ceiling(policy62.reading())<queued+cost+3:return False
            return (owner_alive() and not os.path.lexists(policy62.S.parent/'stop') and not os.path.lexists(DATA/'pause')
                    and policy62.ceiling(policy62.reading())>0)
        end=time.monotonic()+seconds
        if ready(1):
            from credit95 import update
            try:update(DATA/'frontier.db',policy62.S/'corroboration.sqlite3')
            except (OSError,sqlite3.Error,ValueError) as err:print('credit deferred',type(err).__name__)
        def refresh_pairs():
            try:
                report=DATA/'confirmed96.json'
                if ready(3) and (not report.exists() or time.time()-report.stat().st_mtime>1800):
                    from replay96 import replay
                    replay(lambda:ready(0) and policy62.ceiling(policy62.reading())>=3)
            except (ValueError,sqlite3.Error,OSError) as e:print('dates deferred',type(e).__name__)
        with cf.ThreadPoolExecutor(max_workers=len(SEEDS)+1) as pool:
            pairs=pool.submit(refresh_pairs)
            runs=[pool.submit(lane,DATA,h,end,ready) for h in SEEDS]
            for job in cf.as_completed(runs):
                job.result()
                if ready(1):
                    from credit95 import update
                    try:update(DATA/'frontier.db',policy62.S/'corroboration.sqlite3')
                    except (ValueError,sqlite3.Error,OSError) as err:print('credit deferred',type(err).__name__)
            pairs.result()
        if ready(1):
            from credit95 import update
            update(DATA/'frontier.db',policy62.S/'corroboration.sqlite3')
def report():
    db=sqlite3.connect((DATA/'frontier.db').as_uri()+'?mode=ro',uri=True)
    for row in db.execute("""select p.h,p.status,round(gap,2),sum(state='queued'),sum(state='done'),sum(state='parse_review'),sum(bytes),sum(ms) from providers p join jobs j using(h) group by h"""):print(*row)
    print('unfiltered outside / weight',db.execute('select count(*),sum(units)/10000. from (select distinct year,hostname,units from evidence)').fetchone())
    from dates96 import stamp,distinct
    dates=collections.defaultdict(list)
    for y,h,d in db.execute('select year,hostname,stamp from evidence where units>0'):
        if t:=stamp(dict(year=y,stamp=d)):dates[y,h].append(t)
    print('internal distinct source dates',sum(map(distinct,dates.values())))
    for row in db.execute("select h,detail,count(*) from jobs where state not in ('queued','done') group by h,detail limit 8"):print(*row)
    db.close()
if __name__=='__main__':
    if sys.argv[1]=='report':report()
    elif sys.argv[1]=='run':run(int(sys.argv[2]))