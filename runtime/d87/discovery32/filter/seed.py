"""Seed one independent mirror, preserving the v2 classifier and evidence."""
from contextlib import closing
from pathlib import Path
from hashlib import sha256
import json,sqlite3,time,zipfile
from creeperman import recall_clean_ledger as ref,recall_rollup as fast

PREV='6ba6f4788e187a9157822ceccbdf0e4e107c7699f92538b18638f9365706108c'

def migrate(folder,tlds,code):
    target=folder/'index.sqlite3'
    if target.exists():return
    begin=time.monotonic()
    previous=folder.parent/('filefilter-'+PREV[:12])
    old=previous/'active.pyz'
    ref.need(sha256(old.read_bytes()).hexdigest()==PREV,'prior release')
    with zipfile.ZipFile(old) as a,zipfile.ZipFile(folder/'active.pyz') as b:
        for module in ['recall_file_filter','recall_evidence','core']:
            name='creeperman/'+module+'.py'
            ref.need(a.read(name)==b.read(name),'eligibility code changed')
    tmp=folder/'seed.sqlite3'
    ref.need(not tmp.exists(),'incomplete shadow')
    state=folder.parent/'recall'
    with closing(sqlite3.connect(tmp,timeout=20)) as db:
        with closing(sqlite3.connect((previous/'index.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=20)) as src:
            src.backup(db,pages=512)
        db.executescript('PRAGMA journal_mode=DELETE; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-16384; PRAGMA temp_store=FILE;')
        r=json.loads((state/'ingress.json').read_bytes())
        def seal(x):return ref.digest([ref.VERSION,x,r['weights_sha256'],r['baseline_binding'],r['reviewed_revision'],sorted(tlds)])
        ref.need(db.execute('select v from anchor').fetchall()==[(seal(PREV),)],'v2 binding')
        rows=db.execute('select id,d,n,t from batches order by id').fetchall()
        with closing(sqlite3.connect((state/'recall.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=20)) as raw:
            ref.need(rows and ref.source_prefix(raw,r)[:len(rows)]==rows,'source prefix')
        ref.need(db.execute('pragma quick_check').fetchall()==[('ok',)],'SQLite integrity')
        now=r['generated_at']
        start=(now+28800)//86400*86400-28800
        measures={}
        def slow(*args):
            t=time.monotonic()
            result=ref.totals(*args)
            measures['full_seconds']=round(time.monotonic()-t,5)
            return result
        t=time.monotonic()
        control=fast.totals(db,start,now,slow)
        measures['seed_and_control_seconds']=round(time.monotonic()-t,5)
        times=[]
        for _ in range(3):
            t=time.monotonic()
            ref.need(control==fast.totals(db,start,now,slow),'rollup drift')
            times.append(round(time.monotonic()-t,5))
        measures['rollup_seconds']=times
        with db:db.execute('update anchor set v=?',(seal(code),))
        ref.stamp(folder/'migration.json',dict(artifact=code,previous=PREV,prefix=len(rows),
            rows=sum(x[2] for x in rows),checked=db.execute('select sum(good+bad) from seen').fetchone()[0],
            cells=db.execute('select count(*) from ledger_buckets').fetchone()[0],compared=ref.digest(control),
            raw=control['raw']['all'],active=control['active']['all'],elapsed=round(time.monotonic()-begin,4),**measures))
    tmp.rename(target)
