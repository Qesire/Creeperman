"""Optional online indexes for the D104 senders and central registry. No journal mode changes."""
from pathlib import Path
from contextlib import closing
import sqlite3,os,sys,time
PENDING="select id,at,outcome,meta,bytes,n,urls,receipt,body from done where batch is null order by rowid"
FROZEN="select batch from done where body is not null and batch is not null limit 1"
BODY="select id,receipt,body from done where body is not null order by rowid limit 64"
BATCH="update done set body=null where batch=?"
LEASE="select id,node,allocated,after_at from jobs where ack is null"
def definitions(central):
    if central:
        return [('ix104_body','done(batch) where body is not null',FROZEN),
                ('ix104_batch','done(batch)',BATCH),
                ('ix104_pending_jobs','jobs(id) where ack is null',LEASE)]
    return [('ix104_pending','done(batch) where batch is null',PENDING)]
def explain(db,sql):
    return '; '.join(x[3] for x in db.execute('explain query plan '+sql,('0'*64,) if '?' in sql else ()))
def install(db,central,apply):
    db.execute('pragma trusted_schema=off')
    db.execute('pragma synchronous=full')
    db.execute('pragma temp_store=memory')
    db.execute('pragma cache_size=-4096')
    if not apply:db.execute('pragma query_only=on')
    for name,expr,sql in definitions(central):
        ddl='create index '+name+' on '+expr
        current=db.execute('select sql from sqlite_master where name=?',(name,)).fetchone()
        if current and current[0].casefold()!=ddl.casefold():raise ValueError('conflicting index '+name)
        print(name,'existing',bool(current),'plan',explain(db,sql))
        if current or not apply:continue
        # A separate transaction per index. Only commit when the production
        # statement uses the new index. EXPLAIN never runs the UPDATE.
        with db:
            db.execute('begin immediate')
            start=time.monotonic()
            db.execute(ddl)
            if name=='ix104_body':db.execute('analyze ix104_body')
            plan=explain(db,sql+' ')
            if name not in plan:raise ValueError('index unused: '+plan)
        print(name,plan,'ms',round((time.monotonic()-start)*1000))
    if central:print('unfrozen',explain(db,BODY))
def sample_body(db,seconds):
    # ANALYZE produces no stats for an empty partial index. Only sample real
    # outstanding work. Never insert synthetic receipts or force the planner.
    db.execute('pragma busy_timeout=2000')
    q='select 1 from done indexed by ix104_body where body is not null limit 1'
    if not db.execute("select 1 from sqlite_master where name='sqlite_stat1'").fetchone():
        db.execute('analyze main.ix104_body')
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            if (db.execute("select 1 from main.sqlite_stat1 where idx='ix104_body'").fetchone()
                and 'ix104_body' in explain(db,BODY+' ')):
                return True
            if db.execute(q).fetchone():
                with db:
                    db.execute('begin immediate')
                    if db.execute(q).fetchone():
                        db.execute('analyze main.ix104_body')
                        plan=explain(db,BODY+'  ')
                        print('publication plan',plan)
                stats=db.execute("select stat from main.sqlite_stat1 where idx='ix104_body'").fetchone()
                print('persisted estimate', stats)
                if stats and 'ix104_body' in explain(db,BODY+'   '):return True
        except sqlite3.OperationalError as exc:
            if getattr(exc,'sqlite_errorcode',0)&255 not in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED):raise
        time.sleep(.25)
    return False
def main(node,apply):
    if node not in ('aws','azure'):raise ValueError(node)
    base=Path.home()/'Creeperman'/'work'/(node+'-edge')/'fleet56'
    path=base/'senders'/('aws61-a' if node=='aws' else 'az56-a')/'state.sqlite3'
    for p in ([base/'registry.sqlite3',path] if node=='azure' else [path]):
        if (p.resolve(strict=True)!=p or not p.is_file() or p.stat().st_uid!=os.getuid() or
            any(Path(str(p)+s).is_symlink() for s in ('-journal','-wal','-shm'))):raise ValueError('unsafe location')
        with closing(sqlite3.connect(p.as_uri()+'?mode='+('rw' if apply else 'ro'),uri=True,timeout=3)) as db:
            print(node,p.name,p.stat().st_size,db.execute('pragma journal_mode').fetchone())
            central=p.name=='registry.sqlite3'
            install(db,central,apply)
            if central and apply:print('sampled',sample_body(db,135))
if __name__=='__main__':
    main(sys.argv[1],sys.argv[2:] == ['--apply'])
