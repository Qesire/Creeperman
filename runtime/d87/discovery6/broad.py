"""Recover literal hostname mentions missed by scheme/www-only importers.
No substitutions. Record offsets only for host tokens, not personal local parts."""
from merge import *
import merge
import re,zipfile,datetime,collections,sys
sys.path.insert(0,str(P/'news'))
from parse import split,dt,datefield,post
labels={x.lower().encode() for x in (W/'submit/batch/inputs/iana.txt').read_text().splitlines() if len(x)==2}
labels.update(b'com org edu net mil int gov arpa info biz aero museum coop name mobi travel jobs pro'.split())
rx=re.compile(rb'(?<![a-zA-Z0-9._-])[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+')
dest=P/'broad';dest.mkdir(exist_ok=True)
def s(b):return hashlib.sha256(b).hexdigest()
def source(p):
 b=p.read_bytes();m=json.loads(Path(str(p)+'.json').read_bytes())
 assert m['sha256']==s(b)
 return b,m
def blocks(p):
 if p.suffix=='.zip':
  stem=p.name[:-9]
  log=P/'news/parsed'/(stem+'.json')
  if not log.exists():return
  c=json.loads(log.read_bytes())
  assert hashlib.file_digest(p.open('rb'),'sha256').hexdigest()==c['sha256']
  if not c.get('dated'):return
  with zipfile.ZipFile(p) as box:
   for member in box.namelist():
    b=box.read(member)
    pts=[x.start() for x in split.finditer(b)]+[len(b)]
    part={k:c[k] for k in ('group','sha256','source_url')}
    for i,j in zip(pts,pts[1:]):
     e=b.find(b'\n\n',i,min(j,i+65536))
     if e<0:continue
     header=b[i:e]
     dm=dt.search(header);day=datefield(dm)
     if day is None:dm=post.search(header);day=datefield(dm)
     if day and 1996<=day.year<=2001:
      yield b,e+2,j,dict(part,year=day.year,source_file=member,source_family='usenet_body_hostname',field_date=day.isoformat(),date_offset=i+dm.start(1),date_raw=dm[1].decode('ascii','replace'),record_start=i,record_end=j,year_basis='Usenet message date, fallback posting date')
    del b
 else:
  b,u=source(p)
  raw,m=source(p.with_suffix('.meta'))
  z=json.loads(raw);item=z['metadata']
  ds=str(item.get('date',''))
  from creeperman.recall_editions import publication_year,metadata_date_hint
  year=publication_year(ds)
  if not year:return
  hx=hashlib.sha1(b).hexdigest()
  a=next(x for x in z['files'] if x.get('sha1')==hx and x['name'].endswith('_djvu.txt'))
  evidence=dict(year=year,edition=item['identifier'],source_family='magazine_ocr_hostname',field_date=ds,year_basis='Issue metadata.date, literal host from OCR, spelling retained',date_url=m['url'],date_sha256=m['sha256'],date_locator='metadata.date',source_file=a['name'],source_url=u['url'],sha256=u['sha256'])
  evidence.update(metadata_date_hint(ds))
  yield b,0,len(b),evidence
def scan(p):
 out=dest/(p.name+'.jsonl.gz')
 if out.exists():return
 votes=collections.Counter()
 tmp=out.with_suffix('.tmp')
 with gzip.open(tmp,'wb',compresslevel=1) as gz:
  for b,i,j,r in blocks(p):
   for m in rx.finditer(b,i,j):
    token=m[0].lower()
    if token.rsplit(b'.',1)[1] not in labels:continue
    h=token.decode('ascii');k=(r['year'],h)
    if not HOST_RE.fullmatch(h):continue
    if k not in known:known[k]=not lookup(merge.maps[k[0]],h)[1]
    if not known[k]:continue
    pos=m.start()
    role='address_domain_only' if b[pos-1:pos]==b'@' else 'literal_name'
    votes[role]+=1
    gz.write(encode(dict(r,hostname=h,raw_token=m[0].decode(),role=role,evidence='dated_text_hostname',byte_offset=pos,locator=r['source_file']+':byte:'+str(pos))))
 os.replace(tmp,out)
 if sum(votes.values())>90:print(p.name,dict(votes),flush=True)
def combine():
 found={};n=0
 for f in sorted(dest.glob('*.jsonl.gz')):
  with gzip.open(f) as stream:
   for r in map(json.loads,stream):
    k=key(r)
    if k in prior:continue
    n+=1
    if k not in found or found[k]['role']=='address_domain_only':found[k]=r
 q=dest/'receipts.jsonl'
 q.write_bytes(b''.join(encode(found[k]) for k in sorted(found)))
 print(len(found),'keys',n,'occurrences',eed(found),collections.Counter((r['source_family'],r['role']) for r in found.values()),flush=True)
if __name__=='__main__':
 init()
 prior=old(W/'cloud/export6.json.gz')
 known=dict.fromkeys(prior,False)
 ocr=sorted((P/'dirs').glob('ia_*.txt'))+sorted((P/'periodicals').glob('*.ocr'))
 files=sorted((P/'news').glob('*.mbox.zip'),key=lambda x:x.stat().st_size)
 mode=sys.argv[1] if len(sys.argv)>1 else 'all'
 for f in (ocr if mode=='ocr' else files if mode=='news' else [] if mode=='combine' else ocr+files):
  if f.suffix!='.zip' and not f.with_suffix('.meta').exists():continue
  scan(f)
 combine()

