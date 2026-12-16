cd "$base"
ionice -c3 nice -n 17 venv/bin/python -IB - <<'PY'
import json,sqlite3,time
from pathlib import Path
from contextlib import closing
def db(path):
    x=sqlite3.connect('file:'+path+'?mode=ro',uri=True,timeout=3)
    x.execute('pragma query_only=on')
    x.execute('pragma trusted_schema=off')
    x.execute('begin')
    return closing(x)
now=int(time.time())
data=dict(at=now)
root='filefilter-cb4c2bc9472c/'
try:
    state=json.loads(Path(root+'status.json').read_bytes())
    end=state['through']
    with db(root+'index.sqlite3') as c:
        if c.execute('select max(id) from batches').fetchone()[0]==state['batches']:
            bars=[[0,0]for _ in range(24)]
            for j,n,u in c.execute("select (?1-at)/3600,sum(n),sum(u) from ledger_buckets where kind='active' and at>?1-86400 and at<=?1 group by 1",(end,)):
                bars[23-j]=[n,u]
            data.update(bars=bars,snapshot=state['snapshot'],through=end)
except (OSError,ValueError,KeyError,sqlite3.Error):pass
try:
    with db('fleet56/registry.sqlite3') as c:
        nodes={}
        for name,n,ok,total,last in c.execute("""select node,sum(allocated>?1),sum(ifnull(d.at>?1 AND d.outcome='ok',0)),
                sum(ifnull(d.at>?1,0)),max(max(allocated,ifnull(d.at,0)))
                from jobs j left join done d on d.id=j.id where node like 'aws%' or node like 'az%' group by node""",(now-3600,)):
            key='AWS' if name.startswith('aws') else 'Azure'
            dest=nodes.setdefault(key,[0,0,0,0])
            dest[:3]=[a+b for a,b in zip(dest,(n,ok,total))]
            dest[3]=max(dest[3],last)
        data['nodes']=nodes
        claimed=c.execute('select count(*) from jobs').fetchone()[0]
    with db('fleet56/autosupply61/queue.sqlite3') as c:
        stats=c.execute('select id,topic,at,state,received,added from searches order by id desc limit 6').fetchall()
        data.update(searches=stats,deferred=c.execute('select count(*) from shelf64').fetchone()[0],
            available=573+c.execute('select count(*) from editions').fetchone()[0]-claimed)
    run=json.loads(Path('recall/ingress.json').read_bytes())
    data['ingress']=[run['generated_at'],run['pending_errors'],run['seconds']]
except (OSError,ValueError,KeyError,sqlite3.Error):pass
print('METRICS',json.dumps(data,separators=(',',':')))
PY

