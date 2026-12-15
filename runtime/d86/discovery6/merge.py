"""Materialise incremental discovery observations without pre-judging the source."""
if not __debug__:raise RuntimeError('receipt checks require normal Python mode')
if __name__=='__main__':
 from creeperman.recall_memory import available,slots
 if slots(*available())<2:
  raise SystemExit('Memory reserve active. Keep the current cursor and receipts. Defer full cloud replay until sufficient headroom.')
from pathlib import Path
import collections,json,gzip,csv,sys,os,hashlib,mmap,re
from decimal import Decimal as D
P=Path(__file__).resolve().parent;W=P.parent
sys.path.insert(0,str(W/'submit/batch/code'))
from prepare_competition_batch import lookup
sys.path.insert(0,str(W/'submit/batch/inputs'))
from equivalent_english_domains import HOST_RE,load_english_weights
weights=load_english_weights(W/'submit/batch/inputs/q2_tld_top_langs.json')
def read(p):return map(json.loads,p.read_bytes().splitlines())
def key(x):return (x['year'],x['hostname'].strip().lower().rstrip('.'))
def weight(k):return weights.get(k[1].rsplit('.',1)[-1],D(0))
def eed(keys):return str(sum(map(weight,keys),D('0.0000')))
def encode(r):return (json.dumps(r,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()
def init():
 global maps
 maps={}
 for y in range(1996,2002):
  with (Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')/f'{y}.txt').open('rb') as fp:
   maps[y]=mmap.mmap(fp.fileno(),0,access=mmap.ACCESS_READ)
def old(snapshot):
 from creeperman.recall_streaming import collect_keys
 _,base,_=collect_keys(snapshot)
 hist={key(x) for x in read(W/'submit/batch/inputs/reviewed.jsonl')}
 ann={key(x) for x in read(W/'submit/batch/evidence/annual.jsonl')}
 print('previous cloud',len(base),eed(base),'historical',len(hist),eed(hist),'earlier local extra',len(ann-base-hist))
 return base|hist|ann

def select_rows(inputs,prior,in_baseline):
 """Choose each host-year once. File evidence cannot consume its first slot."""
 from filename_policy import rules,weak
 def rank(r):
  return (rules._target(r,r['hostname']),
          r.get('role') in ('web_url_host','url_hostname','literal_http_url'),
          not rules.legacy_hint(r))
 counter=collections.Counter()
 fresh={};excluded=[]
 for file,body in inputs:
  for i,row in enumerate(map(json.loads,body.splitlines()),1):
   k=key(row);y,h=k
   assert all(row.get(f) for f in ('sha256','locator','source_url','hostname')) and 1996<=y<=2001
   counter['input']+=1
   if not HOST_RE.fullmatch(h):counter['unmatched_format']+=1;continue
   r=dict(row,hostname=h,source_row=file+'#'+str(i))
   why=rules.file_reason(r,h)
   if why:
    counter['excluded_filename']+=1
    excluded.append(encode(dict(r,quarantine_reason=why)))
    continue
   if k in prior:counter['prior']+=1;continue
   if k in fresh:
    counter['duplicate']+=1
    # An explicit URL can carry an old warning. Prefer it to a bare token.
    if rank(r)<=rank(fresh[k]):continue
   elif in_baseline(y,h):counter['baseline']+=1;continue
   fresh[k]=r
 src=collections.defaultdict(set)
 for k,r in fresh.items():
  src[r.get('source_family',r['source_row'].rsplit('#',1)[0])].add(k)
  if weak(r,k[1]):counter['legacy_hint_retained']+=1
 return fresh,excluded,counter,src

if __name__=='__main__':
 from creeperman.recall_memory import SortedHosts
 from filename_policy import binding
 rule_pin=binding()
 maps={y:SortedHosts(Path('G:/1996-2001KnowledgeDiscoveryCompetition/merge261121-3')/(str(y)+'.txt')) for y in range(1996,2002)}
 lookup=lambda src,host:src.lookup(host)
 label=sys.argv[1];out=P/label;out.mkdir(exist_ok=True)
 if (out/'stats.json').exists():
  existing=json.loads((out/'stats.json').read_bytes())
  if any(existing.get(k)!=v for k,v in rule_pin.items()):
   raise ValueError('immutable batch uses different file rules')
 prior=old(W/'cloud'/sys.argv[2])
 from creeperman.recall_buffer import EvidencePool
 from creeperman.recall_crosscheck import witness
 pool_path=Path('G:/Creeperman/work/periodical-collector-20261212/discovery/corroboration.sqlite3')
 from creeperman.recall_intake import pin_once
 import subprocess
 pinned={}
 def inputs():
  for file in sys.argv[3:]:
   body=(P/file).read_bytes()
   pinned[file]=hashlib.sha256(body).hexdigest()
   yield file,body
 fresh,excluded,counter,src=select_rows(inputs(),prior,lambda y,h:lookup(maps[y],h)[1])
 if binding()!=rule_pin:raise ValueError('file rules changed during staging')
 raw=b''.join(encode(fresh[k]) for k in sorted(fresh))
 file=out/'records.jsonl'
 if file.exists() and file.read_bytes()!=raw:raise RuntimeError('immutable batch')
 pin_once(file,raw)
 quarantine=b''.join(excluded)
 if quarantine or (out/'filename-exclusions.jsonl').exists():pin_once(out/'filename-exclusions.jsonl',quarantine)
 report=dict(counter=counter,rows=len(fresh),increment_eed=eed(fresh),all=len(prior|fresh.keys()),total=eed(prior|fresh.keys()),new_file_sha256=hashlib.sha256(raw).hexdigest(),
             sources={n:(len(s),eed(s)) for n,s in src.items()})
 report.update(**rule_pin,filename_exclusions_sha256=hashlib.sha256(quarantine).hexdigest(),
               scope='filtered incremental receipts; historical union is unfiltered for deduplication only')
 pin_once(out/'stats.json',encode(report))
 pin_once(out/'inputs.json',encode(pinned))
 subprocess.run([sys.executable,'-B','-X','utf8',str(P/'verify_inputs.py'),label,'--all',*sys.argv[3:]],check=True)
 for file in sys.argv[3:]:
  p=P/file
  body=p.read_bytes()
  if hashlib.sha256(body).hexdigest()!=pinned[file]:raise ValueError('source changed during verification')
  # The intake pool sees the original batch, including keys already in the ledger.
  def observed_rows():
   for r in map(json.loads,body.splitlines()):
    y,h=key(r)
    if not HOST_RE.fullmatch(h):continue
    if (y,h) not in prior and lookup(maps[y],h)[1]:continue
    r['hostname']=h
    receipt=witness(r)
    if receipt:yield receipt
  with EvidencePool(pool_path) as pool:
   batch_sha=pinned[file]
   print('evidence before dedup',pool.put('merge:'+batch_sha,observed_rows()))
 print(json.dumps(report))

