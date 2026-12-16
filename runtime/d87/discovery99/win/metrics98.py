from pathlib import Path
import json,sqlite3,collections,sys
P=Path(__file__).resolve().parent
W=P.parents[1]
sys.path.insert(0,str(W/'discovery6'))
from dates96 import distinct,stamp
data=W/'discovery92/data'
db=sqlite3.connect((data/'frontier.db').as_uri()+'?mode=ro',uri=True)
q="""select j.h,e.year,e.hostname,e.stamp,e.units,c.first_units,c.support_units
 from evidence e join jobs j using(url) left join credits95 c using(year,hostname,url)
 where j.state='done' and e.units>0"""
providers=collections.defaultdict(set)
keys={};ts=collections.defaultdict(list);sup=collections.Counter();first=collections.Counter()
with db:
    rows=db.execute(q).fetchall()
    for p,y,h,d,u,f,s in rows:
        if f is None:continue
        k=y,h;keys[k]=u;providers[p].add(k)
        t=stamp(dict(year=y,stamp=d))
        if t:ts[k].append(t)
        first[p]+=f;sup[p]+=s
    for p,ps in providers.items():
        print(p,len(ps),sum(keys[k] for k in ps)/10000,first[p]/10000,sup[p]/10000)
    multi={k:v for k,v in keys.items() if distinct(ts[k])}
    print('totals',len(keys),sum(keys.values())/10000,'first',sum(first.values())/10000,'internal cross',len(multi),sum(multi.values())/10000)
    print(db.execute("select h,count(*) from jobs where state='queued' group by h").fetchall())
db.close()
