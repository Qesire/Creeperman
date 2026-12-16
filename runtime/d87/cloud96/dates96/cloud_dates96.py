"""Read only the published, non-file prefix; build a separate time-pair index."""
from pathlib import Path
import fcntl,sqlite3,shutil,os,sys,hashlib,time,zlib,json
from dates96 import stamp
HERE=Path(__file__).resolve().parent
def need(ok,msg):
    if not ok:raise ValueError(msg)
def run(base,folder,stop=None):
    ixpath=base/'filefilter-cb4c2bc9472c'
    mark=json.loads((ixpath/'status.json').read_bytes())
    need(mark['baseline']=='merge261121-3' and mark['version']=='filename-exclusion-2'
         and mark['artifact']=='cb4c2bc9472c2062bbb7038d85535c24bf6e6def2609a3c25083105f639d1c99','wrong source')
    def ro(path):
        db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=1)
        db.execute('pragma query_only=1');db.execute('pragma cache_size=-2048')
        return db
    ix=ro(ixpath/'index.sqlite3')
    raw=ro(base/'recall/recall.sqlite3')
    out=sqlite3.connect(folder/'times96.db',timeout=1)
    out.executescript('''pragma journal_mode=WAL;pragma cache_size=-8192;pragma synchronous=FULL;
      create table if not exists cursor(id integer primary key,d text,n integer);
      create table if not exists spans(h text,y integer,e text,a integer,i integer,s text,b integer,j integer,primary key(h,y)) without rowid;
    ''')
    prior=out.execute('select id,d from cursor order by id desc limit 1').fetchone()
    at=prior[0] if prior else 0
    if prior:need(ix.execute('select d from batches where id=?',(at,)).fetchone()==(prior[1],),'changed prefix')
    batches=ix.execute('select id,d,n,t from batches where id>? and id<=? order by id',(at,mark['batches'])).fetchall()
    need(len(batches)==mark['batches']-at,'non-contiguous prefix')
    buffered=0
    for k,(i,d,n,t) in enumerate(batches):
        if k%64==0:
            if stop and stop():
                out.commit();out.close();ix.close();raw.close();return
            need(shutil.disk_usage(folder).free>2048*1024**2,'disk pressure')
        need(i==at+1 and raw.execute('select n,at from batches where digest=?',(d,)).fetchone()==(n,t),'unproven batch')
        rejected=set(v for v, in ix.execute('select seq from rejected where d=?',(d,)).fetchall())
        pos=0
        if not out.in_transaction:out.execute("begin")
        while pos<n:
            rows=raw.execute('select seq,h,y,payload from sightings where digest=? and seq>? order by seq limit 128',(d,pos)).fetchall()
            need(bool(rows),'missing row')
            inserts=[]
            for seq,h,y,blob in rows:
                need(seq==pos+1 and seq<=n,'gap');pos=seq
                if not h or seq in rejected or not 1996<=y<=2001:continue
                obj=json.loads(zlib.decompress(blob))
                need(obj['year']==y and obj['hostname']==h,'key mismatch')
                interval=stamp(obj)
                if interval:inserts.append((h,y,interval[1].isoformat(),i,seq,interval[0].isoformat(),i,seq))
            out.executemany('''insert into spans values(?,?,?,?,?,?,?,?) on conflict(h,y) do update set
             a=case when excluded.e<e then excluded.a else a end,
             i=case when excluded.e<e then excluded.i else i end,e=min(e,excluded.e),
             b=case when excluded.s>s then excluded.b else b end,
             j=case when excluded.s>s then excluded.j else j end,s=max(s,excluded.s)
             where excluded.e<e or excluded.s>s''',inserts)
        out.execute('insert into cursor values(?,?,?)',(i,d,n))
        buffered+=n
        if buffered>=2048 or k%64==63:
            out.commit()
            buffered=0
        at=i
    out.commit()
    need(out.execute('select count(*) from cursor').fetchone()[0]==mark['batches'],'invalid cursor')
    # Page the auxiliary DB, never hold the producer's read lock during JSON processing.
    total=count=0
    for h,y in out.execute('select h,y from spans where e<=s'):
        item=ix.execute('select units from seen where h=? and y=? and known=0 and shape=0 and first is not null and units>=0',(h,y)).fetchone()
        if item:count+=1;total+=item[0]
    report=dict(through=mark['through'],batches=at,at=int(time.time()),confirmed=count,units=total)
    tmp=folder/'times96.tmp'
    tmp.write_text(json.dumps(report))
    os.replace(tmp,folder/'times96.json')
    ix.close();raw.close();out.close()
    print(report,flush=True)
if __name__=='__main__':
    with (HERE/'dates.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(HERE.parent,HERE,lambda:(HERE/'pause').exists())
