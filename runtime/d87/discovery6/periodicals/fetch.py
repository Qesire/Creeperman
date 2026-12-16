"""Resumable public periodical collection. Run index.py first. Use --offset and --take for further slices."""
from index import *
import argparse
def list_sources():
 docs={}
 skip={f.stem[3:] for f in (root.parent/'dirs').glob('ia_*.txt')}
 for f in ('q_mag','q_us','q_uk'):
  for r in jread(root/f)['response']['docs']:
   k=r['identifier']
   if k in skip or not re.fullmatch(r'[a-zA-Z0-9_.-]+',k) or '_images' in k:continue
   docs[k]=r
 mags=collections.defaultdict(list)
 prefixes=['pc-magazine-top','au-netguide-','the-net-','yahoo-internet-life','pc-mag-','macworld','computer_shopper-','computershopper_','computer-shopper-','boardwatch-','apc-','pc-computing-magazine','pc_computing','macaddict','macuser','pc-review','netmagazine','magazine-internetworld','pc-world-','acornuser','smartcomputing','wired-magazine','microtimesissue','hp-professional','sdtimes']
 for k,r in docs.items():
  f=next((x for x in prefixes if k.lower().startswith(x)),None)
  if f:mags[f].append(k)
 plan=[];rest=[]
 for ix,f in enumerate(prefixes):
  seq=sorted(mags[f],key=lambda z:(docs[z]['year'],z))
  for i,k in enumerate(seq): 
   item=(ix,i,k,f)
   (plan if i==0 or (i<3 and ix<10) else rest).append(item)
 plan.sort(key=lambda x:(x[1],x[0]))
 rest.sort(key=lambda x:(x[0],x[1]))
 return [(k,f,docs[k]) for ix,i,k,f in plan+rest]
def get_ocr(row,*,refresh_digest=None,collector=False):
 if not collector:
  return _get_ocr(row,refresh_digest,None)
 trace={'id':row[0],'series':row[1],'worker':os.getpid(),'refresh':bool(refresh_digest)}
 began=clock()
 try:
  return _get_ocr(row,refresh_digest,trace)
 finally:
  record_phases(root,trace,began)

def _get_ocr(row,refresh_digest,trace):
 if stop.is_set():return
 item,series,r=row
 b=cached(item+'.meta','https://archive.org/metadata/'+item,refresh_digest=refresh_digest,trace=trace)
 if not b:
  # A failed refresh must not turn a retained old body into a new 24h miss.
  if refresh_digest and not getattr(local,'failure',''):local.failure='metadata_refresh_failed'
  return
 m=json.loads(b)
 if m['metadata'].get('access-restricted-item') in ('true',True,'1') or m.get('is_dark'):print(item,'restricted');return
 ds=[f for f in m['files'] if f['name'].endswith('_djvu.txt') and not f.get('private') and 2000<int(f.get('size',0))<6*2**20 and f.get('sha1')]
 if not ds:print(item,'no public OCR');return
 if trace is not None:
  from creeperman.recall_editions import publication_year
  if publication_year(m['metadata'].get('date')) is None and not (root/(item+'.ocr')).exists():
   trace['deferred']='date_unclear'
   return
 f=max(ds,key=lambda x:int(x['size']))
 url='https://archive.org/download/'+item+'/'+urllib.parse.quote(f['name'])
 del b,m,ds
 z=cached(item+'.ocr',url,f['sha1'],int(f['size']),trace=trace)
 if z:print(item,len(z),len(re.findall(rb'https?://|www\d*\.',z,re.I)),flush=True)
if __name__=='__main__':
 p=argparse.ArgumentParser()
 p.add_argument('--offset',type=int,default=0);p.add_argument('--take',type=int,default=110)
 p.add_argument('--threads',type=int,default=3)
 a=p.parse_args()
 os.chdir(root)
 seq=list_sources()
 print(len(seq),collections.Counter(x[1] for x in seq),flush=True)
 known={row[0] for row in seq}
 if (root/'schedule.json').exists():seq.extend(r for r in jread(root/'schedule.json') if r[0] not in known)
 wj(root/'schedule.json',seq)
 with cf.ThreadPoolExecutor(max_workers=min(3,a.threads)) as ex:list(ex.map(get_ocr,seq[a.offset:a.offset+a.take]))
 if stop.is_set():print('Stopping on service limit')

