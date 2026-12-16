from stats import allrows,collections,ms
from pathlib import Path
import json,datetime,sqlite3,sys
from measure104 import describe
from stats import p
db=sqlite3.connect((p.parent/'source-ledger.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=2)
recent={k:(json.loads(meta)['net_units'],at) for k,meta,at in db.execute('select id,meta,finished from issues order by rowid desc limit 14000')}
db.close()
def metrics(pid,start,end):
 a=[x for x in allrows if x['worker']==pid and start<=x['at']<end]
 if len(a)<5:return
 print(datetime.datetime.fromtimestamp(start),datetime.datetime.fromtimestamp(end),'observed_s',round(a[-1]['at']-a[0]['at']))
 describe(pid,start,end)
 clean=[x for x in a if not x['failure']]
 ids={x['id'] for x in clean if x['id'] in recent and recent[x['id']][1]>=x['at']-2}
 print('ledger',len(ids),'positive',sum(recent[x][0]>0 for x in ids),'eed',round(sum(recent[x][0] for x in ids)/1e4,4),
       'MiB',round(sum(x.get('ocr',{}).get('encoded_bytes',0)for x in clean)/1048576,2))
for pid,left,right in ((35612,1797409530,1797410130),(22736,1797410290,1797410890)):metrics(pid,left,right)
if len(sys.argv)>1:metrics(22736,allrows[-1]['at']-int(sys.argv[1]),allrows[-1]['at'])
