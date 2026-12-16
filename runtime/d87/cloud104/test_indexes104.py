import sqlite3,pytest
from indexes104 import install,definitions,explain
@pytest.mark.parametrize('central',[True,False])
def test_online_indexes(central):
    db=sqlite3.connect(':memory:')
    db.executescript("""create table done(id text primary key,at,outcome,meta,bytes,n,urls,receipt,body,batch);
                       create table jobs(id text primary key,node,allocated,after_at,ack);""")
    db.executemany('insert into done(id,batch,body) values(?,?,?)',[(str(i),None if i%37==0 else str(i),b'x' if i%37==0 else None) for i in range(900)])
    db.executemany('insert into jobs(id,ack) values(?,?)',[(str(i),None if i%4 else str(i)) for i in range(900)])
    db.commit()
    before=[db.execute('select * from '+k+' order by rowid').fetchall() for k in ('done','jobs')]
    install(db,central,True)
    install(db,central,True)
    for name,_,sql in definitions(central):
        assert name in explain(db,sql+'  ')
    assert before==[db.execute('select * from '+k+' order by rowid').fetchall() for k in ('done','jobs')]
    db.close()


def test_sample():
    from indexes104 import sample_body,BODY
    db=sqlite3.connect(':memory:')
    db.execute('create table done(id text primary key,receipt,batch,body)')
    db.executemany('insert into done(id) values(?)',[(str(i),) for i in range(5000)])
    db.execute('create index ix104_body on done(batch) where body is not null')
    db.execute('update done set body=? where id=?',(b'test','42'))
    db.commit()
    assert sample_body(db,1.)
    assert 'ix104_body' in explain(db,BODY+'   ')
    assert db.execute(BODY).fetchall()==[('42',None,b'test')]
    db.close()
