"""Re-use the archived publication fetcher with a separate state root and no rewrites of prior harvests."""
import sys,os,json,shutil,logging,hashlib,concurrent.futures,collections,datetime,time
from pathlib import Path
P=Path(__file__).resolve().parent;W=P.parent
sys.path.insert(0,str(P/'periodicals'))
import fetch,index
from process import exists
dir=Path('G:/Creeperman/work/periodical-collector-20261212')
index.root=fetch.root=dir
def have(k):
 for ext in ['.meta','.ocr']:
  path=dir/(k+ext)
  try:
   if index.sh(path.read_bytes())!=index.jread(str(path)+'.json')['sha256']:return False
  except (FileNotFoundError,ValueError):return False
 return True
def run(take):
 seq=json.loads((dir/'schedule.json').read_bytes())+json.loads((dir/'extra_schedule.json').read_bytes())
 learning=index.jread(dir/'yield.json') if (dir/'yield.json').is_file() else {}
 prior=json.loads((P/'periodicals/stats.json').read_bytes())['by_series']
 seen=set()
 fail=dir/'attempts.jsonl'
 if fail.exists():
  for m in map(json.loads,fail.read_bytes().splitlines()):
   if time.time()-m['at']<3600*4:seen.add(m['id'])
 def density(x):
  k,c,d=x
  a=prior.get(c,{})
  rate=(a.get('new',0)+{'practicalinternet':32,'insidetheinternet':26,'apc200':24,'apc199':22,'netmagazine':30,'pc-computing-magazine':18,'pc_computing':18}.get(c,9))/(1+a.get('items',0))
  obs=learning.get(c,{'issues':0,'eed':0})
  default=max(rate,{'practical-internet':145,'internet-magazine':135,'internet-underground-vol':50,'internet-world-vol':40,'total-internet':60,'netanswersinternetextra':65,'internet_kalauz':38}.get(c,0))
  estimate=(float(obs['eed'])+2*default)/(2+obs['issues'])
  return -(estimate*(1+0.10*(int(d['year'])-1996))),c,k
 seq=sorted((x for x in seq if x[0] not in seen and not have(x[0])),key=density)
 for i in range(0,min(take,len(seq)),10):
  if index.stop.is_set() or shutil.disk_usage(dir).free <3*2**30:break
  batch=seq[i:min(i+10,take)]
  with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:list(ex.map(fetch.get_ocr,batch))
  with fail.open('ab') as f:
   for k,label,d in batch:f.write((json.dumps(dict(id=k,series=label,at=int(time.time()),complete=have(k)))+'\n').encode())
  print('checkpoint',len(list(dir.glob('*.ocr'))),'stop',index.stop.is_set(),flush=True)
  if (dir/'stop').exists():break
if __name__=='__main__':run(int(sys.argv[1]))

