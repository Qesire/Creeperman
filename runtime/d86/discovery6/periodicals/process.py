"""Optional resumable follow-up. Run after fetch.py. Never submit or probe linked hosts.

    python process.py --take 30
    python process.py --take 30 --threads 2
    python process.py --offline
Each invocation skips verified downloads, ranks missing issues by observed new
keys per issue and writes updated ledgers every 10 attempts. It stops on
HTTP 429/503. The local corpus files and previous batches are never deleted.
"""
from fetch import *
import subprocess

def exists(item):
 f=root/(item+'.ocr');meta=root/(item+'.meta')
 try:
  for p in [f,meta]:
   m=jread(str(p)+'.json')
   if m['bytes']!=p.stat().st_size or sh(p.read_bytes())!=m['sha256']:return False
  return True
 except (FileNotFoundError,KeyError,ValueError,OSError):return False

def full_plan():
 seq=list_sources()
 known={x[0] for x in seq}
 prior={f.stem[3:] for f in (root.parent/'dirs').glob('ia_*.txt')}
 for d in jread(root/'q_mag')['response']['docs']:
  k=d['identifier'];label=next((s for s in ('practicalinternet','insidetheinternet','apc199','apc200','pcxl','mac-week-v') if k.lower().startswith(s)),None)
  if not label or k in prior or k in known or not re.fullmatch(r'[a-zA-Z0-9_.-]+',k) or '2002' in k:continue
  seq.append((k,label,d));known.add(k)
 return seq

def extract():
 subprocess.run([sys.executable,'-B',str(root/'extract.py')],check=True,cwd=root)

if __name__=='__main__':
 ap=argparse.ArgumentParser()
 ap.add_argument('--take',type=int,default=20)
 ap.add_argument('--threads',type=int,choices=(1,2,3),default=2)
 ap.add_argument('--offline',action='store_true')
 args=ap.parse_args()
 os.chdir(root)
 seq=full_plan()
 wj(root/'schedule.json',seq)
 extract()
 if args.offline:sys.exit()
 stats=jread('stats.json')['by_series']
 def estimate(x):
  k,label,r=x
  c=stats.get(label,{})
  return (c.get('new',0)+{'practicalinternet':30,'apc199':19,'apc200':19,'insidetheinternet':12}.get(label,8))/(1+c.get('items',0))
 todo=sorted([row for row in seq if not exists(row[0])],key=estimate,reverse=True)[:max(0,args.take)]
 for i in range(0,len(todo),10):
  if stop.is_set():break
  with cf.ThreadPoolExecutor(max_workers=args.threads) as ex:list(ex.map(get_ocr,todo[i:i+10]))
  extract()
 if stop.is_set():print('HTTP rate or availability signal. Further requests stopped.')

