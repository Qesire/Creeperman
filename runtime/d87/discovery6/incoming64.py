"""Consume a disjoint, append-only Azure allocation. The OCR worker never waits for SSH."""
import base64,datetime,hashlib,json,os,re,subprocess,sys,tempfile,time,zlib
from pathlib import Path
from urllib.parse import parse_qs
L=Path(__file__).resolve().parent
W=L.parent
S=Path('G:/Creeperman/work/periodical-collector-20261212/discovery')
BOX=S/'incoming64'
CLIENT=Path('C:/Users/H/Documents/Codex/2026-12-08/qing/work/cloud-rollout/cloud-stream.ps1')
PRIVATE='a52d07505a729b30ddaa9b931e98a856c402859e8edd354f06bcd51ceafa8b75'
SCRIPT='4c9d839766b271d7edc2c0b93dab728b80b3b10e2f1cb41e1e1a27f05037831e'
ENDPOINT='https://archive.org/advancedsearch.php?'
BOUND='year:[1996 TO 2001] AND mediatype:texts AND NOT collection:inlibrary AND NOT collection:printdisabled AND NOT access-restricted-item:true AND NOT collection:sim_microfilm AND format:"DjVuTXT" AND '
BAD=(OSError,KeyError,ValueError,TypeError,AttributeError,RuntimeError,IndexError,zlib.error,subprocess.SubprocessError)
MAX=1500
def need(test,why):
    if not test:raise ValueError(why)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def check(path,pin=None,cap=2**21):
    need(not path.is_symlink() and path.resolve(strict=True)==path and path.stat().st_size<=cap,'path')
    b=path.read_bytes()
    if pin:need(sha(b)==pin,'version')
    return b
def source(url):
    need(isinstance(url,str) and url.startswith(ENDPOINT) and len(url)<16000 and '#' not in url,'origin')
    v=parse_qs(url[len(ENDPOINT):],strict_parsing=True)
    need(len(v['q'])==1 and v['q'][0].startswith(BOUND) and v['rows']==['2500'] and v['output']==['json'],'query scope')
    need(v['sort[]']==['identifier asc'] and 1<=int(v.get('page',['1'])[0])<=1000,'order')
def validate(raw,lo):
    need(len(raw)<=2**21,'size')
    line,=raw.decode('ascii').splitlines()
    mark,digest,body=line.split()
    need(mark=='D64','protocol')
    stream=zlib.decompressobj()
    buf=stream.decompress(base64.b64decode(body,validate=True),2**20+1)
    need(len(buf)<=2**20 and stream.eof and not stream.unused_data and sha(buf)==digest,'packet digest')
    data=json.loads(buf)
    refs,rows,top=data['refs'],data['rows'],data['top']
    need(data['version']==64 and type(data['lo']) is type(top) is int and lo==data['lo']<=top,'sequence')
    need(isinstance(rows,list) and (0<len(rows)<=min(MAX,top-lo) or top==lo and not rows)
         and isinstance(refs,dict),'length')
    for h,(url,n) in refs.items():
        need(re.fullmatch('[0-9a-f]{64}',h) and type(n) is int and 0<n<=2500,'proof')
        source(url)
    seen=set();aliases=set();positions=set();out={}
    for i,(seq,k,s,h,pos,y,d,a) in enumerate(rows,lo+1):
        need(type(seq) is int and seq==i and type(pos) is int and 0<=pos<refs[h][1],'row')
        need(re.fullmatch('[A-Za-z0-9_][A-Za-z0-9_.-]{0,200}',k) and not k.endswith('.')
             and not k.lower().endswith('_images') and not re.fullmatch(r'con|aux|prn|nul|(?:com|lpt)[1-9]',k.split('.')[0],re.I),'invalid file id')
        need(re.fullmatch('[a-z0-9_][a-z0-9_.-]{0,200}',s) and type(y) is int and 1996<=y<=2001
             and len(d)<=128 and datetime.date.fromisoformat(d[:10]).year==y,'series or date')
        need(re.fullmatch('[a-f0-9]{32}',a) and k.casefold() not in seen and a not in aliases and (h,pos) not in positions,'duplicate')
        seen.add(k.casefold());aliases.add(a);positions.add((h,pos))
        out[k]=(k,s,dict(query_sha256=h,doc_index=pos,query_url=refs[h][0],date=d,year=y,seq64=seq))
    need(set(refs)=={h for h,_ in positions},'unbound receipt')
    return out,aliases,top
class SeriesYears:
    """Collector-only aggregate over immutable issue metadata. Never a work permit."""
    def __init__(self,db):
        self.db=db
        self.version=db.execute('pragma data_version').fetchone()[0]
        self.seed_until=max(0,db.execute('select coalesce(max(rowid),0) from issues').fetchone()[0]-2048)
        self.cursor=0
        self.counts={}
        self.valid=True
    def seed(self,rowid,record):
        if not self.valid or rowid>self.seed_until:return
        name,year=record.get('series'),record.get('year')
        if rowid!=self.cursor+1 or not isinstance(name,str) or type(year)!=int:
            self.valid=False
            return
        by=self.counts.setdefault(name,{})
        by[year]=by.get(year,0)+1
        self.cursor=rowid
    def snapshot(self,cursor):
        if not self.valid or self.db.in_transaction or cursor<self.cursor:return None
        if self.db.execute('pragma data_version').fetchone()[0]!=self.version:
            self.valid=False
            return None
        if cursor>self.cursor:
            extra=list(self.db.execute("""select json_extract(meta,'$.series'),json_extract(meta,'$.year'),count(*)
                    from issues where rowid>? and rowid<=? group by 1,2""",(self.cursor,cursor)))
            if (sum(n for _,_,n in extra)!=cursor-self.cursor
                    or any(type(y)!=int or not isinstance(s,str) for s,y,_ in extra)
                    or self.db.execute('pragma data_version').fetchone()[0]!=self.version):
                return None
            for name,year,n in extra:
                by=self.counts.setdefault(name,{})
                by[year]=by.get(year,0)+n
            self.cursor=cursor
        return {name:dict(by) for name,by in self.counts.items()}

def top69(ready,years91=None):
    import sqlite3
    from contextlib import closing
    from creeperman.recall_discovery import discovery_hints
    try:
        p=W/'discovery39/win'
        record=json.loads(check(p/'priority.json'))
        need(sha(record['payload'].encode())==record['sha256'],'priority pin')
        info=json.loads(record['payload'])
        cursor=info['cursor']
        need(info['version']=='series-receipt-v1' and type(cursor) is int,'rank version')
        prior=max(int(f.stem[6:]) for f in p.glob('score-*.json') if f.stem[6:].isdecimal()
                  and 4500<=cursor-int(f.stem[6:])<=8000)
        a,b=[json.loads(check(p/f'score-{n}.json',cap=16*2**20)) for n in (prior,cursor)]
        need(a['cursor']==prior and b['cursor']==cursor and b['scores']==info['scores'],'receipt pair')
        years=years91.snapshot(cursor) if years91 is not None else None
        if years is None:
            years={}
            with closing(sqlite3.connect((S.parent/'source-ledger.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=.5)) as db:
                for name,yr,n in db.execute("""select json_extract(meta,'$.series'),json_extract(meta,'$.year'),count(*)
                     from issues where rowid<=? group by 1,2""",(cursor,)):
                    years.setdefault(name,{})[int(yr)]=n
        return dict(cursor=cursor,prior=prior,hints=discovery_hints(a,b,ready,years))
    except BAD+(sqlite3.Error,OverflowError):
        return {}


def suggestions():
    """Only include series with URLs in multiple independently signed-off editions."""
    try:
        p=W/'discovery39/win'
        record=json.loads(check(p/'priority.json'))
        need(sha(record['payload'].encode())==record['sha256'],'priority pin')
        info=json.loads(record['payload'])
        need(info['version']=='series-receipt-v1' and type(info['cursor']) is int,'rank version')
        full=json.loads(check(p/f"score-{info['cursor']}.json",cap=16*2**20))
        need(full['cursor']==info['cursor'] and full['scores']==info['scores'],'unmatched feedback')
        scores={}
        for k in info['scores']:
            r=full['series'][k]
            if r['promote'] and r['url_editions']>=2 and re.fullmatch('[a-zA-Z0-9][a-zA-Z0-9_-]{0,80}',k) and not k.startswith(('ia-','fav-','additional_','booksbylanguage')):
                scores[k]=r['capped_url_units']/(30+r['seconds'])
        return sorted(scores,key=lambda k:(-scores[k],k))[:64]
    except BAD:return []
def paused():
    return any(os.path.lexists(f) for f in (S.parent/'stop',BOX/'pause',W/'discovery60/relay/PAUSE'))
def packet(folder,lo):return folder/f'after-{lo}.d64'
def deliver(folder,lo,raw):
    rows,aliases,top=validate(raw,lo)
    if rows:
        dst=packet(folder,lo)
        with tempfile.NamedTemporaryFile('wb',dir=folder,delete=False) as fd:
            tmp=Path(fd.name)
            fd.write(raw);fd.flush();os.fsync(fd.fileno())
        try:
            os.link(tmp,dst)
        finally:tmp.unlink(missing_ok=True)
    return len(rows),top
def pull(lo,count):
    import policy62
    from creeperman.locking import collector_lock
    policy62.low_priority()
    need(0<=count<=MAX and lo>=0,'window')
    check(CLIENT,PRIVATE)
    script=check(W/'discovery69/win/exchange69.sh',SCRIPT)
    need(script.count(b'__PULSE__')==1,'template')
    need(BOX.resolve(strict=True)==BOX,'directory')
    with collector_lock(BOX/'transfer'):
        if paused() or packet(BOX,lo).exists() or policy62.auxiliary(policy62.reading())<3:return 75
        cfg=dict(seq=lo,need=count,series=suggestions())
        hint=json.loads(os.environ.get('CREEPERMAN_DISCOVERY69','{}'))
        if hint.get('hints'):cfg['discovery']=hint
        with tempfile.NamedTemporaryFile('wb',dir=BOX,delete=False,suffix='.sh') as fd:
            path=Path(fd.name)
            fd.write(script.replace(b'__PULSE__',base64.b64encode(json.dumps(cfg).encode())))
        try:
            proc=subprocess.run(['pwsh','-NoLogo','-NoProfile','-File',str(CLIENT),'-Node','azure','-ScriptFile',str(path)],
                  capture_output=True,timeout=65,check=True,creationflags=subprocess.CREATE_NO_WINDOW|subprocess.IDLE_PRIORITY_CLASS)
            n,top=deliver(BOX,lo,proc.stdout)
            print('D64_PULL',int(time.time()),lo,n,top,count,len(cfg['series']),flush=True)
        finally:path.unlink(missing_ok=True)
    return 0
class Feed:
    def __init__(self,folder=BOX):
        self.folder=folder
        self.lo=self.errors=self.drops=0
        self.ids=set();self.aliases=set();self.waiting=set()
        self.next=0;self.read_at=0;self.proc=None
        self.target=False;self.last_request=None
    def load(self,current,remote,done):
        """Recover in source order, with no acknowledgement beyond the last validated packet."""
        self.folder.mkdir(exist_ok=True)
        need(self.folder.resolve(strict=True)==self.folder,'directory')
        pending={};active=set();seen=set();aliases=set();skip=None;lo=self.lo
        while os.path.lexists(path:=packet(self.folder,lo)):
            rows,aa,_=validate(check(path),lo)
            ids=set(k.casefold() for k in rows)
            need(rows and not (ids & self.ids or ids & seen or aa & self.aliases or aa & aliases),'replayed packet')
            if skip is None:skip={k.casefold() for group in (current,done,remote) for k in group}
            for k,row in rows.items():
                if k.casefold() not in skip:
                    pending[k]=row;active.add(k)
            lo+=len(rows)
            seen.update(ids);aliases.update(aa)
        self.drops+=lo-self.lo-len(pending)
        self.lo=lo;self.ids.update(seen);self.aliases.update(aliases);self.waiting.update(active)
        return pending
    def update(self,addition,current,remote,done,now,boot=False):
        if not boot and now<self.read_at:return
        try:
            new=self.load(current,remote,done)
            if new:
                addition.update(new);current.update(new)
                print('D64_LOADED',int(now),len(new),self.lo,self.drops,flush=True)
            self.read_at=now+10
        except BAD as e:
            self.quarantine87=self.read_at=now+90;self.next=max(self.next,now+90)
            print('D64_QUARANTINE',int(now),type(e).__name__,str(e)[:80],flush=True)
    def arrived87(self,now):
        # The producer links a fully flushed packet. Wake only for our next cursor.
        # A corrupt packet must still respect its quarantine.
        if now < getattr(self,'quarantine87',0):return False
        if not packet(self.folder,self.lo).is_file():return False
        self.read_at=0
        return True
    def idle87(self,lane,stopped):
        # No source calls here. Re-enter normal selection and its permission checks.
        start=time.monotonic()
        until=start+45
        if lane.tasks and lane.pause_until>start:until=min(until,lane.pause_until)
        if self.proc is None and self.next>time.time():
            until=min(until,start+max(0,self.next-time.time()))
        why='tick'
        while not stopped():
            if self.arrived87(time.time()):
                why='packet'
                break
            if self.proc is not None and self.proc.poll() is not None:
                why='transfer'
                break
            left=until-time.monotonic()
            if left<=0:break
            time.sleep(min(.5,left))
        print('WAKE87',int(time.time()),why,round(time.monotonic()-start,3),self.lo,flush=True)
    def sample(self,pool,learning):
        # Leave other trials intact, and use at most two slots for untried incoming series.
        if not self.waiting:return ()
        out=[];seen=set()
        for k,s,_ in pool:
            if k in self.waiting and s not in seen:
                record=learning.get(s,{})
                if record.get('issues',0)+record.get('misses',0)>=3:continue
                out.append(k);seen.add(s)
                if len(out)==2:break
        return tuple(out)
    def poll(self,pool,now,capacity,done):
        """Request a bounded top-up only while this worker is in the collection loop."""
        try:
            if self.proc is not None:
                rc=self.proc.poll()
                if rc is None:return
                self.proc=None
                self.errors=0 if rc==0 else self.errors+1
                if rc:
                    self.last_request=None
                    self.next=max(self.next,now+min(900,60*2**min(4,self.errors)))
                self.read_at=0
            if now<self.next or capacity<3 or paused():return
            self.waiting.difference_update(done)
            ready=sum(1 for k,_,_ in pool if k in self.waiting)
            # Poll only our private Azure allocation. Count demand, not HTTP permits.
            # The private packet link is independent of the source timer.
            # Wake while usable inventory still covers transfer and discovery.
            self.next=now+min(120.,max(12.,ready/12.))
            self.target=ready<(4500 if self.target else 2800)
            demand=min(MAX,4500-ready) if self.target else 0
            from collections import Counter
            counts=Counter(r[1] for r in pool)
            hint=top69(counts,getattr(self,"years91",None)) if ready<4500 else {}
            if not demand and ready<4500 and any(n<30 for _,_,n in hint.get('hints',[])[:4]):
                demand=min(MAX,4500-ready)
            if demand==0 and self.last_request==0:return
            print('DISCOVERY69',int(now),hint.get('cursor'),len(hint.get('hints',[])),ready,demand,flush=True)
            with (self.folder/'pull.log').open('ab') as dest:
                self.proc=subprocess.Popen([sys.executable,'-B','-X','utf8','-u',str(L/'incoming64.py'),'pull',str(self.lo),str(demand)],
                      env=dict(os.environ,CREEPERMAN_DISCOVERY69=json.dumps(hint,separators=(',',':'))),
                      stdin=subprocess.DEVNULL,stdout=dest,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW|subprocess.IDLE_PRIORITY_CLASS)
            self.last_request=demand
            print('D64_CHECK',int(now),self.lo,ready,demand,flush=True)
        except BAD as e:
            self.next=now+120
            print('D64_DEFER',int(now),type(e).__name__,flush=True)
if __name__=='__main__':
    if len(sys.argv)!=4 or sys.argv[1]!='pull':raise SystemExit(2)
    try:raise SystemExit(pull(int(sys.argv[2]),int(sys.argv[3])))
    except BAD as e:
        print('D64_RETRY',int(time.time()),type(e).__name__,getattr(e,'returncode',None),flush=True)
        raise SystemExit(1)
