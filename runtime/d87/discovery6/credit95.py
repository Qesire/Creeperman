"""Rescore dated external evidence against local receipts. No submission or pool writes."""
import collections,json,os,re,sqlite3,tempfile,time
from contextlib import closing
from pathlib import Path
from creeperman.recall_buffer import EvidencePool
from dates96 import stamp,distinct

def identity(url,sha):
    key=re.search(r'(?i)(?:\b|_)(ED\d{6}|GGD-97-86S)(?!\d)',url)
    if key:return key[1].upper()
    key=re.search(r'/report/(\d{4}/\d{4})',url)
    return 'scout:'+key[1] if key else 'sha:'+sha

def score(db,pool):
    db.executescript("""
    create table if not exists credits95(year integer,hostname text,url text,origin text,
      provider text,upstream text,first_units integer,support_units integer,
      primary key(year,hostname,url));
    create table if not exists priorities95(url text primary key,base integer);
    """)
    cur=db.execute("""select e.year,e.hostname,e.url,e.digest,e.units,j.h,j.parent,e.stamp
        from evidence e join jobs j using(url) where e.units>0 and j.state='done'
        order by e.year,e.hostname,j.received,e.rowid""")
    counts=collections.Counter()
    rows=[]
    for year,host,url,digest,units,h,parent,date in cur:
        if not rows or rows[-1][:2]!=(year,host):
            receipts=pool.rows(year,host)
            times=[t for r in receipts if (t:=stamp(r))]
            observed=bool(receipts)
            credited=distinct(times)
            counts['positive_keys']+=1
            counts['outside_units']+=units
        src=identity(url,digest)
        first=extra=0
        if not observed:first=units
        observed=True
        t=stamp(dict(year=year,stamp=date))
        if t:
            times.append(t)
            if not credited and distinct(times):
                extra=units;credited=True
        rows.append((year,host,url,src,h,parent,first,extra))
        counts['first_units']+=first
        counts['support_candidate_units']+=extra
    with db:
        db.execute('delete from credits95')
        db.executemany('insert into credits95 values(?,?,?,?,?,?,?,?)',rows)
        db.execute("insert or ignore into priorities95 select url,priority from jobs where state='queued'")
        # Rank siblings by cost per edition, charge zero-yield and failed siblings too.
        # The gain is bounded, never changes access times, and is recomputed, not compounded.
        for h,parent,units,ms,size in db.execute("""select h,parent,sum(coalesce(gain,0)),sum(ms),sum(bytes)
             from jobs left join (select url,sum(first_units+support_units/2) gain from credits95 group by url) using(url)
             where state in ('done','unavailable','parse_review') and parent!='seed' group by h,parent""").fetchall():
            bonus=min(3,int(units/(1000+(ms or 0)/10+(size or 0)/1024)))
            db.execute("""update jobs set priority=(select base from priorities95 p where p.url=jobs.url)-?
                where h=? and parent=? and state='queued'""",(bonus,h,parent))
    return dict(counts,at=int(time.time()),qualified_units=None,
                queue=dict(db.execute("select h,count(*) from jobs where state='queued' group by h")))

import threading
_score_lock=threading.Lock()
def update(path,pool):
    with _score_lock:
        return _publish(path,pool)

def _publish(path,pool):
    with closing(sqlite3.connect(path,timeout=2)) as db, EvidencePool(pool,readonly=True,timeout=.5) as prior:
        report=score(db,prior)
    with tempfile.NamedTemporaryFile('w',dir=path.parent,delete=False)as f:
        json.dump(report,f,sort_keys=True)
    os.replace(f.name,path.with_name('report95.json'))
    return report
