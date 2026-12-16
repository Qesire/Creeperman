"""Read a page at a time. Save two minimal receipt references for each confirmed pair."""
from pathlib import Path
import sys,os,time,json,sqlite3,collections,itertools,tempfile
from contextlib import closing
from dates96 import stamp,distinct
from creeperman.recall_buffer import EvidencePool,unpack,clean_witnesses,outside_period
HERE=Path(__file__).resolve().parent
W=HERE.parent if HERE.name=='discovery6' else HERE.parents[1]
sys.path.insert(0,str(W/'discovery6'))
import merge
DATA=W/'discovery92/data'
POOL=Path('G:/Creeperman/work/periodical-collector-20261212/discovery/corroboration.sqlite3')

def pages(db,alive):
    key=(1995,'',b'')
    while True:
        if not alive():raise InterruptedError()
        page=db.execute("""select year,hostname,identity,data from receipts where
          (year,hostname,identity)>(?,?,?) order by year,hostname,identity limit 1024""",key).fetchall()
        if not page:return
        key=page[-1][:3]
        yield from page

def replay(alive=lambda:True):
    c=collections.Counter()
    target=DATA/'confirmed96.sqlite3'
    tmp=target.with_suffix('.building')
    with EvidencePool(POOL,readonly=True,timeout=1) as pool,closing(sqlite3.connect(tmp)) as dest:
        v=lambda:pool.db.execute('select max(version) from batches').fetchone()[0]
        c['start']=v()
        dest.executescript("""drop table if exists confirmed;
          create table confirmed(year integer,host text,stamp1 text,id1 blob,stamp2 text,id2 blob,units integer,primary key(year,host)) without rowid;""")
        for key,group in itertools.groupby(pages(pool.db,alive),lambda r:r[:2]):
            rows=list(group);c['keys']+=1;c['receipts']+=len(rows)
            if len(rows)<2:continue
            rec=[]
            for y,h,i,b in rows:
                r=unpack(b,i)
                if (r['year'],r['hostname'])!=key:raise ValueError('receipt scope')
                if not outside_period(r):
                    r['_id']=i;rec.append(r)
            times=[(t,r)for r in clean_witnesses(rec) if (t:=stamp(r))]
            if not distinct([t for t,_ in times]):continue
            a,r=min(times,key=lambda x:x[0][1]);b,s=max(times,key=lambda x:x[0][0])
            n=int(merge.weight(key)*10000)
            c['confirmed']+=1;c['units']+=n
            if s['source']==r['source']:c['same_source_pair']+=1
            if s['sha256']==r['sha256']:c['same_digest_pair']+=1
            dest.execute('insert into confirmed values(?,?,?,?,?,?,?)',(*key,a[0].isoformat(),r['_id'],b[0].isoformat(),s['_id'],n))
            if c['confirmed']%4096==0:dest.commit()
        dest.commit()
        c['end']=v();c['at']=int(time.time())
    os.replace(tmp,target)
    with tempfile.NamedTemporaryFile('w',dir=DATA,delete=False) as f:json.dump(c,f)
    os.replace(f.name,DATA/'confirmed96.json')
    return dict(c)
if __name__=='__main__':
    import policy62
    policy62.low_priority()
    print(replay(lambda:not (POOL.parent.parent/'stop').exists() and policy62.ceiling(policy62.reading())>=3))
