import tempfile,sqlite3,json,zlib,sys,types
from pathlib import Path
if sys.platform=='win32':sys.modules['fcntl']=types.SimpleNamespace()
import cloud_dates96 as c
with tempfile.TemporaryDirectory() as tmp:
    p=Path(tmp);ix=p/'filefilter-cb4c2bc9472c';raw=p/'recall';ix.mkdir();raw.mkdir()
    mark=dict(baseline='merge261121-3',version='filename-exclusion-2',artifact='cb4c2bc9472c2062bbb7038d85535c24bf6e6def2609a3c25083105f639d1c99',through=1,batches=2)
    (ix/'status.json').write_text(json.dumps(mark))
    a=sqlite3.connect(ix/'index.sqlite3');b=sqlite3.connect(raw/'recall.sqlite3')
    a.executescript("create table seen(h,y,units,known,shape,first);insert into seen values('a.com',1999,6321,0,0,1); create table batches(id,d,n,t);create table rejected(d,seq);insert into rejected values('two',2);")
    b.executescript("create table batches(digest,n,at);create table sightings(digest,seq,h,y,payload);")
    for i,d in enumerate(('one','two','three'),1):
        a.execute('insert into batches values(?,?,2,?)',(i,d,i))
        b.execute('insert into batches values(?,2,?)',(d,i))
        for seq in (1,2):
            t='1999-01-02' if i==3 or (i,seq)==(2,2) else '1999-01-01'
            b.execute("insert into sightings values(?,?,'a.com',1999,?)",(d,seq,zlib.compress(json.dumps(dict(year=1999,hostname='a.com',field_date=t)).encode())))
    a.commit();b.commit();a.close();b.close()
    for n in (2,3,3):
        mark['batches']=n;(ix/'status.json').write_text(json.dumps(mark))
        c.run(p,p)
        assert json.loads((p/'times96.json').read_text())['units']==(6321 if n==3 else 0)
