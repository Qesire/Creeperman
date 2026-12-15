"""Independent active-key index over the immutable observation stream, after file exclusions."""
from pathlib import Path
from collections import Counter
from contextlib import closing
from decimal import Decimal
import hashlib, json, os, sqlite3, time, zlib
from .recall_file_filter import file_reason, legacy_hint, _target, VERSION
from .recall_evidence import integrity
from .core import bit, canonical, weights


SCHEMA = """
CREATE TABLE IF NOT EXISTS anchor(v TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS batches(id INTEGER PRIMARY KEY,d TEXT UNIQUE,n INTEGER,t INTEGER);
CREATE TABLE IF NOT EXISTS seen(h TEXT,y INTEGER,raw INTEGER,first INTEGER,d TEXT,seq INTEGER,
    bad INTEGER,good INTEGER,units INTEGER,shape INTEGER,known INTEGER,soft INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(h,y)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pending ON seen(h,y) WHERE known IS NULL;
CREATE TABLE IF NOT EXISTS rejected(d TEXT,seq INTEGER,y INTEGER,h TEXT,reason TEXT,
    PRIMARY KEY(d,seq)) WITHOUT ROWID;
CREATE VIEW IF NOT EXISTS active_candidates AS
    SELECT h AS hostname,y AS year,first AS at,d AS digest,seq,good AS observations,units
    FROM seen WHERE known=0 AND first IS NOT NULL AND shape=0 AND units>=0;
"""
INSERT = """INSERT INTO seen VALUES(?,?,?,?,?,?,?,?,?,?,NULL,?)
    ON CONFLICT(h,y) DO UPDATE SET raw=min(raw,excluded.raw),
    bad=bad+excluded.bad, good=good+excluded.good, soft=soft+excluded.soft,
    (first,d,seq)=(CASE WHEN {pick} THEN excluded.first ELSE first END,
                   CASE WHEN {pick} THEN excluded.d ELSE d END,
                   CASE WHEN {pick} THEN excluded.seq ELSE seq END)""".format(
    pick='first IS NULL OR (excluded.first,excluded.d,excluded.seq)<(first,d,seq)')

def need(test, why):
    if not test:
        raise ValueError(why)

def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()

def as_units(value):
    u=Decimal(str(value))*10000
    need(u==int(u),'weight precision')
    return int(u)

def stamp(path, data):
    tmp=path.with_suffix('.new')
    with tmp.open('wb') as f:
        f.write(canonical(data))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)

def source_prefix(src, report):
    need(not src.in_transaction,'transaction on source')
    rows=src.execute('SELECT rowid,digest,n,at FROM batches ORDER BY rowid LIMIT ?', (report['payloads'],)).fetchall()
    need(len(rows)==report['payloads'] and sum(x[2] for x in rows)==report['observations'],'incomplete receipt prefix')
    need(digest([report['baseline_binding'],report['reviewed_revision'],sorted(x[1] for x in rows),
                 report['observations'],'recall-v2',report['weights_sha256']])==report['snapshot'],'prefix signature')
    need(src.execute("SELECT v FROM meta WHERE k='baseline'").fetchall()==[(report['baseline_binding'],)],'baseline')
    return rows

def weak(record,h):
    return int(legacy_hint(record) and not _target(record,h))

def add_batch(src,out,batch,model,tlds):
    i,d,n,t=batch
    pos=0
    # The raw writer uses a rollback journal. Finalize every SELECT before any
    # decompression, JSON work or writes to this separate database.
    with out:
        while pos<n:
            page=src.execute('SELECT seq,h,y,payload FROM sightings WHERE digest=? AND seq>? ORDER BY seq LIMIT 192',(d,pos)).fetchall()
            need(page and not src.in_transaction,'missing receipt')
            additions=[];bad=[]
            for seq,h,y,buf in page:
                need(seq==pos+1 and seq<=n,'sequence')
                pos=seq
                if not h or not bit(y):continue
                obs=json.loads(zlib.decompress(buf))
                why=file_reason(obs,h)
                if why:bad.append((d,seq,y,h,why))
                shape=int(bool(integrity(h,tlds)))
                additions.append((h,y,t,None if why else t,None if why else d,None if why else seq,
                                  int(bool(why)),int(not why),model.get(h.rsplit('.',1)[-1],-1),shape,
                                  0 if why else weak(obs,h)))
            out.executemany(INSERT,additions)
            out.executemany('INSERT INTO rejected VALUES(?,?,?,?,?)',bad)
        out.execute('INSERT INTO batches VALUES(?,?,?,?)',batch)

def classify(src,out,rev):
    while True:
        pending=out.execute('SELECT h,y FROM seen WHERE known IS NULL ORDER BY h,y LIMIT 192').fetchall()
        if not pending:return
        hosts=list(dict.fromkeys(h for h,y in pending))
        sql='SELECT h,bmask,amask,revision FROM names WHERE h IN ('+','.join('?'*len(hosts))+')'
        page=src.execute(sql,hosts).fetchall()
        need(len(page)==len(hosts) and all(v==rev and b is not None and a is not None for _,b,a,v in page),'mask revision')
        masks={h:b|a for h,b,a,_ in page}
        with out:
            out.executemany('UPDATE seen SET known=? WHERE h=? AND y=?',
                            [(int(bool(masks[h]&bit(y))),h,y) for h,y in pending])

def totals(out,start,now):
    # Use integer ten-thousandths to reproduce the competition model exactly.
    stats={}
    for name,where,clock in [('raw','1','raw'),('file_only','first IS NULL','raw'),
           ('file_free','first IS NOT NULL','first'),('rescued','bad>0 AND first IS NOT NULL','first'),
           ('active','first IS NOT NULL AND shape=0 AND units>=0','first')]:
        sql=f"""SELECT count(*),sum(w),sum(t>=?),sum((t>=?)*w),sum(t>?),sum((t>?)*w),sum(t>?),sum((t>?)*w)
            FROM (SELECT {clock} AS t,max(0,units) AS w FROM seen WHERE known=0 AND {where})"""
        vals=out.execute(sql,(start,start,now-3600,now-3600,now-86400,now-86400)).fetchone()
        stats[name]={k:{'keys':vals[2*i] or 0,'weight':format(Decimal(vals[2*i+1] or 0)/10000,'.4f')}
                     for i,k in enumerate(('all','today','hour','rolling24h'))}
    stats['active_years']={str(y):[n,format(Decimal(v)/10000,'.4f')]for y,n,v in
                           out.execute('SELECT year,count(*),sum(units) FROM active_candidates GROUP BY year')}
    stats['reasons']=dict(out.execute('SELECT reason,count(*) FROM rejected GROUP BY reason'))
    n,u=out.execute("""SELECT count(*),coalesce(sum(units),0) FROM seen WHERE known=0
                        AND shape=0 AND units>=0 AND good>0 AND good=soft""").fetchone()
    stats['legacy_ambiguous']=dict(keys=n,weight=format(Decimal(u)/10000,'.4f'))
    return stats

def sync(src,out,rows,model,tlds,seal,revision,progress=None):
    out.executescript(SCHEMA)
    with out:out.execute('INSERT OR IGNORE INTO anchor SELECT ? WHERE NOT EXISTS(SELECT 1 FROM anchor)',(seal,))
    need(out.execute('SELECT v FROM anchor').fetchall()==[(seal,)],'rule or binding drift')
    previous=out.execute('SELECT id,d,n,t FROM batches ORDER BY id').fetchall()
    need(rows[:len(previous)]==previous,'receipt mutation')
    last=time.monotonic()
    for batch in rows[len(previous):]:
        add_batch(src,out,batch,model,tlds)
        if progress and time.monotonic()-last>=8:
            progress(batch[0],len(rows))
            last=time.monotonic()
    if progress:progress(len(rows),len(rows))
    classify(src,out,revision)
    return len(rows)-len(previous)

def run(edge,folder,tlds,code_hash):
    before=time.monotonic()
    state=edge/'recall'
    get=lambda name: json.loads((state/(name+'.json')).read_bytes())
    r,a,p=get('ingress'),get('latest'),get('pace')
    need(a['snapshot']==p['snapshot']==r['published_snapshot'] and r['published_payloads']==a['payloads'],'publication moving')
    need(r['baseline']=='merge261121-3','unknown baseline')
    opts=json.loads((edge/'node.json').read_bytes())
    model=weights(edge/(opts|opts.get('source_settlement',{}))['model'])
    need(digest(sorted((k,str(v)) for k,v in model.items()))==r['weights_sha256'],'model')
    seal=digest([VERSION,code_hash,r['weights_sha256'],r['baseline_binding'],r['reviewed_revision'],sorted(tlds)])
    now=r['generated_at']
    start=(now+28800)//86400*86400-28800
    def progress(i,n):
        stamp(folder/'progress.json',dict(at=int(time.time()),batches=i,total=n,elapsed=round(time.monotonic()-before,2)))
    with closing(sqlite3.connect((state/'recall.sqlite3').resolve().as_uri()+'?mode=ro',uri=True,timeout=30)) as src, \
            closing(sqlite3.connect(folder/'index.sqlite3',timeout=15)) as out:
        src.execute('PRAGMA cache_size=-6144')
        out.executescript('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-16384; PRAGMA temp_store=FILE;')
        rows=source_prefix(src,r)
        new=sync(src,out,rows,{k:as_units(v)for k,v in model.items()},tlds,seal,r['reviewed_revision'],progress)
        from . import recall_rollup
        summarized=time.monotonic()
        stats=recall_rollup.totals(out,start,now,totals)
        summary_seconds=round(time.monotonic()-summarized,4)
        delta=r['since_publication']
        check=stats['raw']['all']
        need(check['keys']==a['counts'].get('unreviewed_year',0)+delta['unreviewed'] and
             as_units(check['weight'])==sum(map(as_units,a['conditional_eed_by_year'].values()))+as_units(delta['conditional_eed']),'total audit')
        if start==p['today_start'] and all(t>=start for i,d,n,t in rows[a['payloads']:]):
            need(as_units(stats['raw']['today']['weight'])==as_units(p['today']['conditional_eed'])+as_units(delta['conditional_eed']),'day audit')
        need(source_prefix(src,r)==rows,'prefix changed')
        report=dict(version=VERSION,artifact=code_hash,seal=seal,snapshot=r['snapshot'],through=now,
                    generated=int(time.time()),batches=len(rows),added_batches=new,observations=r['observations'],
                    baseline=r['baseline'],primary='active',qualified_eed=None,submission_ready=False,
                    seconds=round(time.monotonic()-before,3),summary_seconds=summary_seconds,**stats)
        stamp(folder/'status.json',report)
        return report
