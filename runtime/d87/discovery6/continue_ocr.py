"""Local resumption of archive-only collection. Publish provenance to a separate spool. Never send automatically."""
from pathlib import Path
import time,json,sys,os,hashlib,collections,gzip,shutil
import cycle,broad,merge
from replace_ready import replace_ready
from merge import key,weight,old,encode,read,eed,HOST_RE
import re
P=Path(__file__).resolve().parent
dir=cycle.dir
spool=dir/'discovery'
spool.mkdir(exist_ok=True)
broad.dest=spool
explicit=re.compile(rb'(?i)(?<![a-z0-9@_.-])(?:https?://|(?=www[0-9]*\.))([a-z0-9-]+(?:\.[a-z0-9-]+)+)')
def atomic(file,raw):
 p=file.with_suffix(file.suffix+'.writing')
 p.write_bytes(raw)
 replace_ready(p,file)
def seed():
 families={k:c for f in ['schedule.json','extra_schedule.json'] for k,c,d in json.loads((dir/f).read_bytes())}
 return families
def learn(families,a):
 samples=collections.defaultdict(set);found=collections.defaultdict(set)
 for name in families:
  if (dir/(name+'.ocr')).is_file():samples[families[name]].add(name)
 for r in a:
  label=families.get(r.get('edition'))
  if label:found[label].add(key(r))
 data={k:dict(issues=len(v),eed=eed(found[k]),keys=len(found[k])) for k,v in sorted(samples.items())}
 atomic(dir/'yield.json',encode(data))
def extract(families,prior,initial):
 cache={}
 count=0
 for p in sorted(dir.glob('*.ocr')):
  name=p.stem
  if name in initial or name not in families:continue
  if not cycle.have(name):continue
  count+=1
  path=spool/(name+'.urls.gz')
  try:
   if not path.exists():
    rows=[]
    for b,i,j,r in broad.blocks(p):
     for m in explicit.finditer(b):
      h=m[1].decode('ascii').lower()
      if not HOST_RE.fullmatch(h):continue
      k=r['year'],h
      if k in prior or merge.lookup(merge.maps[r['year']],h)[1]:continue
      rows.append(dict(r,source_family='periodical_ocr_web',hostname=h,raw_token=m[0].decode('ascii'),role='literal_web_address',evidence='dated_ocr_reference',locator=r['source_file']+':byte:'+str(m.start()),byte_offset=m.start()))
    atomic(path,gzip.compress(b''.join(encode(r) for r in rows),mtime=0))
   broad.scan(p)
   for source in [path,spool/(p.name+'.jsonl.gz')]:
    with gzip.open(source) as stream:
     for r in map(json.loads,stream):
      k=key(r)
      if k not in prior and (k not in cache or r.get('role')=='literal_web_address'):cache[k]=r
  except Exception as exc:
   print('deferred',p.name,type(exc).__name__,str(exc)[:100],flush=True)
 raw=b''.join(encode(cache[k]) for k in sorted(cache))
 digest=hashlib.sha256(raw).hexdigest()
 outfile=spool/('observations-'+digest[:16]+'.jsonl')
 if not outfile.exists():atomic(outfile,raw)
 state=dict(at=int(time.time()),snapshot=sys.argv[1],issues=count,keys=len(cache),eed=eed(cache),file=outfile.name,sha256=digest)
 atomic(spool/'latest.json',encode(state))
 learn(families,list(read(P/'c/records.jsonl'))+list(cache.values()))
 print('AVAILABLE',state,flush=True)
if __name__=='__main__':
 if len(sys.argv)!=3:raise ValueError('snapshot, max attempted issues')
 import msvcrt
 handle=(spool/'collector.lock').open('a+b')
 handle.seek(0)
 msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
 merge.init()
 prior=old(P.parent/'cloud'/sys.argv[1])
 broad.prior=prior;broad.known=dict.fromkeys(prior,False)
 families=seed()
 cutoff=dir/'first49.json'
 if not cutoff.exists():
  first=sorted(f.stem for f in dir.glob('*.ocr'))
  if len(first)!=49:raise ValueError('expected 49 frozen originals')
  atomic(cutoff,encode(first))
 initial=set(json.loads(cutoff.read_bytes()))
 extract(families,prior,initial)
 budget=int(sys.argv[2])
 while budget>0 and not cycle.index.stop.is_set() and not (dir/'stop').exists() and shutil.disk_usage(dir).free>=3*2**30:
  before=(dir/'attempts.jsonl').stat().st_size
  cycle.run(min(budget,20));budget-=20
  extract(families,prior,initial)
  if (dir/'attempts.jsonl').stat().st_size==before:break
 print('DONE',time.time(),flush=True)
