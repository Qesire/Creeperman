"""Historical announcements: retain literal URLs and date provenance. Never visit hosts in messages."""
from pathlib import Path
from urllib.parse import urlsplit
from email.utils import parsedate_to_datetime
from datetime import date
import json,hashlib,zipfile,re,sys,collections,gzip,os,mmap
P=Path(__file__).resolve().parent
W=P.parents[1]
sys.path.insert(0,str(W/'submit/batch/code'))
from prepare_competition_batch import lookup
sys.path.insert(0,str(W/'submit/batch/inputs'))
from equivalent_english_domains import HOST_RE
# Parse only public posted text with a date in its own headers. Keep archive addresses and byte offsets, no sender identity.
split=re.compile(rb'^From -?\d+\r?$',re.M)
dt=re.compile(rb'(?im)^Date:\s*([^\r\n]{1,150})')
post=re.compile(rb'(?im)^NNTP-Posting-Date:[ \t]*([^\r\n]{1,150})')
token=re.compile(rb'''(?i)(?<![a-z0-9_@.-])(?:(https?://)|(?=www[0-9]*\.))([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+)(?![a-z0-9@_-]|\.[a-z0-9])(?::\d{1,5})?(/[^\x00-\x20"'<>\\?#]{0,250})?''')
def datefield(b):
 if not b:return None
 raw=b[1].strip().decode('ascii','replace')
 try:
  if re.match(r'^\d{4}[-/]\d\d[-/]\d\d\b',raw):return date.fromisoformat(raw[:10].replace('/','-'))
  return parsedate_to_datetime(raw).date()
 except Exception:return None
def sha(x):return hashlib.sha256(x).hexdigest()
def enc(x):return (json.dumps(x,separators=(',',':'),ensure_ascii=False)+'\n').encode('utf8')
def parse(file):
 base=file.name[:-9]
 c=collections.Counter()
 item='usenet-'+base.split('.')[0]
 out=P/'parsed';out.mkdir(exist_ok=True)
 log=out/(base+'.json')
 if log.exists():return
 z=file.read_bytes()
 v=next(x for x in json.loads((P/(item+'.json')).read_bytes())['result'] if x['name']==file.name)
 if len(z)!=int(v['size']) or hashlib.sha1(z).hexdigest()!=v['sha1']:return
 src={'source_url':f'https://archive.org/download/{item}/{file.name}','source_family':'usenet_announcement' if 'announce' in base or 'net-happenings' in base else 'usenet_post','archive':item,'group':base,'sha256':sha(z)}
 seen=set()
 save=out/(base+'.jsonl.gz')
 with zipfile.ZipFile(file) as box, gzip.open(save.with_suffix('.tmp'),'wb',compresslevel=2) as stream:
  for member in box.namelist():
   b=box.read(member)
   points=[m.start() for m in split.finditer(b)]+[len(b)]
   for i,j in zip(points,points[1:]):
    c['messages']+=1
    e=b.find(b'\n\n',i,min(j,i+65536))
    if e==-1:continue
    header=b[i:e]
    d=dt.search(header);p=post.search(header);day=datefield(d);posted=datefield(p)
    if not day and posted:day=posted;d=p
    if not day or not 1996<=day.year<=2001:continue
    c['dated']+=1
    for m in token.finditer(b,e+2,j):
     h=m[2].decode('ascii').lower()
     if not HOST_RE.fullmatch(h):continue
     c['observations']+=1
     raw=m[0].decode('latin1')
     k=(day.year,h)
     seen.add(k)
     value=dict(year=day.year,hostname=h,field_date=day.isoformat(),date_raw=d[1].decode('ascii','replace'),date_offset=i+d.start(1),
                 posting_date=posted.isoformat() if posted else None,year_conflict=bool(posted and posted.year!=day.year),
                 locator=member+':msg:'+str(i)+':byte:'+str(m.start()),record_start=i,record_end=j,byte_offset=m.start(),
                 url=raw if m[1] else '',raw_token=raw,role='url' if m[1] else 'literal_www',
                 year_basis='Usenet Date field. NNTP-Posting-Date fallback only if missing/unparseable.',
                 evidence='dated_url_reference')
     stream.write(enc(value))
   del b
 os.replace(save.with_suffix('.tmp'),save)
 summary=dict(**src,**c,distinct=len(seen))
 log.write_bytes(enc(summary))
 print(base,dict(c),len(seen),flush=True)

def screen():
 maps={}
 for y in range(1996,2002):
  with (Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')/f'{y}.txt').open('rb') as fp:
   maps[y]=mmap.mmap(fp.fileno(),0,access=mmap.ACCESS_READ)
 items=json.load(gzip.open(W/'cloud/export5.json.gz'))['rows']
 known={(x['year'],x['hostname']) for x in items}
 for f in ('inputs/reviewed.jsonl','evidence/annual.jsonl'):
  known.update((x['year'],x['hostname']) for x in map(json.loads,(W/'submit/batch'/f).read_bytes().splitlines()))
 flags={};seen={};metrics={}
 for log in sorted((P/'parsed').glob('*.json')):
  raw=json.loads(log.read_bytes());src={k:raw[k] for k in ('source_family','source_url','archive','group','sha256')}
  c=collections.Counter();fresh=set();allkeys=set()
  with gzip.open(log.with_suffix('.jsonl.gz')) as stream:
   for obs in map(json.loads,stream):
    y=obs['year'];h=obs['hostname'];k=(y,h)
    allkeys.add(k)
    if k not in flags:flags[k]='prior' if k in known else 'B' if lookup(maps[y],h)[1] else 'fresh'
    c[flags[k]]+=1
    if flags[k]!='fresh':continue
    fresh.add(k)
    score=int(bool(obs['url']))*2 + int(not obs['year_conflict'])+int(bool(obs['posting_date']))+int(src['source_family']=='usenet_announcement')
    if k not in seen or score>seen[k][0]:
     seen[k]=(score,{**src,**obs})
  metrics[log.stem]={**c,'distinct':len(allkeys),'outside':len(fresh)}
 with (P/'receipts.tmp').open('wb') as f:
  for k in sorted(seen):f.write(enc(seen[k][1]))
 os.replace(P/'receipts.tmp',P/'receipts.jsonl')
 report=dict(groups=len(metrics),distinct=len(flags),counts=collections.Counter(flags.values()),group_counts=metrics)
 (P/'stats.json').write_bytes(enc(report))
 print(report['groups'],report['distinct'],report['counts'],flush=True)
if __name__=='__main__':
 if '--screen' not in sys.argv:
  for f in sorted(P.glob('*.mbox.zip')):parse(f)
 if '--parse' not in sys.argv:screen()
