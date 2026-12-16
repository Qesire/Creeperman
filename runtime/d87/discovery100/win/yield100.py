import collections,sqlite3,json,sys
from stats import allrows,p
end=int(sys.argv[1])
q=sqlite3.connect((p.parent/'source-ledger.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=2)
q.execute('pragma query_only=1')
print('newest',q.execute('select finished from issues order by rowid desc limit 1').fetchone())
recent={key:(json.loads(meta),ts) for key,meta,ts in q.execute('select id,meta,finished from issues order by rowid desc limit 12000')}
q.close()
for span in (3600,900):
    groups=collections.defaultdict(lambda:[0,0,0,0,0]);seen=set()
    for x in allrows:
        if not end-span<x['at']<=end:continue
        row=groups[x['series']];row[0]+=1
        if x['failure']:continue
        row[1]+=1
        rec=recent.get(x['id'])
        if rec is None or x['id'] in seen:continue
        info,ts=rec
        if type(ts) in (int,float) and ts<x['at']-2:continue
        seen.add(x['id'])
        row[2]+=1;row[3]+=info['net_units'];row[4]+=int(info['net_units']>0)
    def out(name,r):print(name,*r[:3],round(r[3]/10000,4),r[4],round(r[3]/10000/r[0],4))
    print(span,'series attempts clean linked units_EED positive eed/attempt')
    out('all',list(map(sum,zip(*groups.values()))))
    for k,r in sorted(groups.items(),key=lambda it:-it[1][3])[:9]:out(k,r)
