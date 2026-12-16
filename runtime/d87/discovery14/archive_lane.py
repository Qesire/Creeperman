"""A single additional archive task inside the periodical worker's existing request window."""
import json,hashlib,time,os,threading,sys,re
from pathlib import Path
import requests
from creeperman.recall_postings import descriptor,scan_archive
from creeperman.recall_density import exploration_delay
from creeperman.recall_evidence import assess
TLD={t.strip().lower() for t in Path('G:/Creeperman/config/iana_tlds_2026-12-02.txt').read_text().splitlines() if not t.startswith('#')}
def usable_hint(r):
 reason,flags=assess(r['hostname'],r['year'],r,TLD)
 return reason!='hostname_quarantine' and not {'file_or_code_review','matches_member_filename'}.intersection(flags)
from creeperman.recall_editions import outside_period
P=Path(__file__).resolve().parent
D=P/'postings'
Q=P.parent/'discovery6'
sys.path.insert(0,str(Q))
import merge
from merge import key,encode
from continue_ocr import atomic
from urllib.parse import urlsplit
GROUPS="""alt.html.critique comp.software.shareware.announce alt.internet.search
alt.www.affiliate biz.marketplace.services.computers comp.infosystems.www.authoring.tools
alt.internet.providers.uk alt.comp.shareware.authors comp.os.linux.announce
alt.html.writers comp.internet.net-happenings comp.lang.python.announce
alt.internet.media-coverage misc.business.marketing.moderated alt.internet.radio
comp.sys.acorn.announce alt.internet.providers.europe alt.internet.research
comp.lang.perl.announce comp.software.shareware.authors comp.sys.mac.games.announce
alt.internet.resellers comp.infosystems.www.authoring.images comp.infosystems.www.users
alt.internet.providers.uk.free comp.infosystems.www.authoring.misc
biz.marketplace.services.non-computer comp.infosystems.www.browsers.misc
alt.html.web-accessibility alt.comp.shareware.programmer misc.business.marketing
comp.infosystems.www.browsers.mac comp.software.shareware.users biz.marketplace.services
comp.infosystems.www.advocacy alt.html.writers.guild.list comp.sys.psion.announce
comp.lang.tcl.announce comp.unix.bsd.freebsd.announce comp.sys.sun.announce
comp.infosystems.www.servers.misc alt.internet.providers.uk.0800 comp.unix.bsd.netbsd.announce
alt.internet.providers alt.internet alt.internet.access.wanted
alt.html.tags alt.internet.pop.culture comp.infosystems.www.browsers.ms-windows
comp.infosystems.www.databases alt.internet.providers.america comp.os.os2.announce
biz.marketplace.computers.mac alt.html.dhtml alt.internet.talk-radio
comp.sys.ibm.pc.games.announce alt.marketing.issues alt.internet.access
alt.internet.providers.africa comp.software.international comp.software.licensing
alt.internet.guru biz.marketplace.discussion biz.marketplace.services.discussion
alt.internet.bbs alt.internet.appliances comp.infosystems.www.servers.mac
comp.infosystems.www.browsers.x alt.marketing alt.internet.talk.radio
alt.html.webedit comp.infosystems.www.browsers comp.infosystems.www.authoring
biz.marketplace.international.discussion comp.software.year-2000.tech
alt.internet.providers.uk.btinternet comp.lang.basic.visual.announce
comp.sys.next.announce alt.culture.internet comp.internet.services""".split()
def sha(x):return hashlib.sha256(x).hexdigest()
def plan():
 D.mkdir(exist_ok=True)
 released={r['source_url']for r in json.loads((Q/'released.json').read_bytes()).values()}
 files={}
 for item in ('comp','alt','biz','misc'):
  b=(Q/f'news/usenet-{item}.json').read_bytes()
  digest=sha(b)
  for r in json.loads(b)['result']:
   if r['name'].endswith('.mbox.zip'):
    files[r['name'][:-9]]=(r,digest)
 seen=set()
 for name in GROUPS:
  if name in seen or name not in files or (Q/'news/parsed'/(name+'.json')).exists():continue
  r,z=files[name]
  try: desc=descriptor(name,r,z)
  except ValueError:continue
  if desc['source_url'] in released:continue
  seen.add(name)
  yield desc
def test_binding(desc):
 if not __debug__:raise RuntimeError('archive receipt checks require assertions')
 g=desc['group'];f=D/(g+'.json')
 s=json.loads(f.read_bytes())
 assert s['source']=={**s['source'],**desc}
 path=D/(g+'.jsonl')
 data=path.read_bytes()
 assert sha(data)==s['rows_sha256']
 rows=list(map(json.loads,data.splitlines()))
 assert len(rows)==s['stats']['outside']==len({key(r) for r in rows})
 for r in rows:
  assert all(r[k]==v for k,v in s['source'].items())
  assert r['field_date'][:4]==str(r['year']) and 1996<=r['year']<=2001
  assert r['record_start']<=r['date_offset']<r['byte_offset']<=r['hostname_offset']<r['record_end']<=r['member_bytes']
  assert r['locator']==f"{r['member']}:msg:{r['record_start']}:byte:{r['byte_offset']}"
  assert r['raw_token'].lower().removeprefix('https://').removeprefix('http://')==r['hostname']
  if r.get('literal_url'):assert urlsplit(r['literal_url']).hostname==r['hostname']
 return s,rows
def has_pair(group):
 # The metadata is committed last. A crash may prevent the diagnostic log write.
 return (D/(group+'.json')).is_file() and (D/(group+'.jsonl')).is_file()
def recent_failures():
 path=D/'attempts.jsonl'
 if not path.is_file():return set()
 retry=set()
 with path.open('rb') as f:
  for i,line in enumerate(f,1):
   try:r=json.loads(line)
   except (ValueError,UnicodeError):
    print('POST_ATTEMPT_UNREADABLE',i,flush=True)
    continue
   if not r.get('done') and time.time()-r['at']<14400:retry.add(r['group'])
 return retry
class Lane:
 def __init__(self,index):
  self.index=index
  self.tasks=[d for d in plan() if not has_pair(d['group'])]
  self.busy=False
  self.state=threading.local()
  self.retry=recent_failures()
  self.tasks=[d for d in self.tasks if d['group'] not in self.retry]
  self.tasks.sort(key=lambda d: d['archive_bytes'])
  self.pause_until=0
  self.failures=0
  print('POSTINGS_PLAN',len(self.tasks),sum(x['archive_bytes']for x in self.tasks),flush=True)
 def pop(self):
  if not self.busy and self.tasks and time.monotonic()>=self.pause_until:
   self.busy=True
   desc=self.tasks.pop(0)
   return (desc['group'],'__public_posts__',desc)
 def fetch(self,d):
  t=time.monotonic()
  g=d['group']; status='';done=False
  n=0;last=t;usable=0
  def report(state):
   atomic(D/'progress.json',encode(dict(group=g,at=int(time.time()),size=d['archive_bytes'],received=n,elapsed=round(time.monotonic()-t,2),state=state)))
  try:
   if not hasattr(self.state,'session'):self.state.session=requests.Session()
   time.sleep(.35)
   if self.index.stop.is_set() or (Path('G:/Creeperman/work/periodical-collector-20261212')/'stop').exists():
    status='stopped';return 0,status
   report('connecting')
   with self.state.session.get(d['source_url'],headers={'User-Agent':'PeriodicalHistory/1.0'},stream=True,timeout=(6,15)) as r:
    if r.status_code in (429,403,503):self.index.stop.set()
    if r.status_code!=200:status='HTTP '+str(r.status_code);return time.monotonic()-t,status
    raw=bytearray()
    for chunk in r.iter_content(16384):
     if len(raw)+len(chunk)>d['archive_bytes']:raise ValueError('size')
     raw.extend(chunk)
     n=len(raw)
     now=time.monotonic()
     if now-last>3:
      report('receiving');last=now
      if self.index.stop.is_set() or (Path('G:/Creeperman/work/periodical-collector-20261212')/'stop').exists():
       status='stopped';return now-t,status
      if now-t>80 and n<.85*d['archive_bytes'] or now-t>150:
       status='slow';return now-t,status
   src,rows,stats=scan_archive(raw,d,lambda y,h:merge.lookup(merge.maps[y],h)[1],max_expanded=getattr(self,'max_expanded',350*2**20))
   usable=sum(usable_hint(r) for r in rows)
   body=b''.join(map(encode,rows))
   meta=dict(source=src,stats=stats,rows_sha256=sha(body),at=int(time.time()),seconds=round(time.monotonic()-t,2))
   atomic(D/(g+'.jsonl'),body)
   atomic(D/(g+'.json'),encode(meta))
   test_binding(d)
   done=True
   print('POSTED',g,stats,flush=True)
  except Exception as e:
   status=type(e).__name__
   print('POST_ERROR',g,status,str(e)[:72] if isinstance(e,ValueError) else '',flush=True)
  finally:
   self.failures=0 if done else self.failures+1
   delay=exploration_delay(time.monotonic()-t,usable,self.failures)
   self.pause_until=time.monotonic()+delay
   report('verified' if done else status)
   with (D/'attempts.jsonl').open('ab') as fp:fp.write(encode(dict(group=g,done=done,status=status,at=int(time.time()),elapsed=round(time.monotonic()-t,3),usable_hint=usable,delay=round(delay,2))))
  return time.monotonic()-t,status
def bundle(prefix,verify=False,previous=None):
 dfile=D/(prefix+'receipts.jsonl');proof=D/(prefix+'checks.json')
 pin=json.loads(proof.read_bytes()) if verify else None
 prior_name=pin.get('previous') if verify else previous
 used=set()
 if not verify and previous:
  parents=set()
  while previous:
   assert re.fullmatch('[a-z][a-z0-9]*-',previous) and previous not in parents
   parents.add(previous)
   history=json.loads((D/(previous+'checks.json')).read_bytes())
   assert sha((D/(previous+'receipts.jsonl')).read_bytes())==history['sha256']
   used.update(history['groups'])
   previous=history.get('previous')
 catalog={d['group']:d for d in plan()}
 # Preserve the exact historical order for verification. New bundles recover
 # every complete planned pair, including those missing a done event.
 done=pin['groups'] if verify else [g for g in catalog if g not in used and has_pair(g)]
 totals={};n={}; sums={}
 for g in dict.fromkeys(done):
  if g in used:continue
  d=catalog[g]
  s,rows=test_binding(d)
  totals[g]=s['stats'];sums[g]=sha(encode(s))
  for r in rows:n.setdefault((not bool(r.get('literal_url')),key(r),g),r)
 body=b''.join(encode(n[k])for k in sorted(n))
 entry=dict(groups=list(totals),sources=sums,stats=totals,sha256=sha(body),count=len(n))
 if prior_name:entry['previous']=prior_name
 cert=encode(entry)
 if verify:assert proof.read_bytes()==cert and dfile.read_bytes()==body
 else:
  assert not proof.exists() and not dfile.exists() and totals
  atomic(dfile,body);atomic(proof,cert)
 print('verified' if verify else 'frozen',prefix,len(totals),len(n),sum(bool(r.get('literal_url'))for r in n.values()),len({key(r)for r in n.values()}),sha(body))
if __name__=='__main__':
 if sys.argv[1]=='plan':
  q=list(plan());print(len(q),sum(d['archive_bytes']for d in q))
 else:bundle(sys.argv[2],sys.argv[1]=='verify',sys.argv[3] if len(sys.argv)>3 else None)
