import sqlite3
import source61 as g
def parse(link):return link.split('/')[0],int(link.split('/')[1])
def url(q,p):return q+'/'+str(p)
def data():
    half=(50,46,20,450000,900000)
    return [(100,92,40,900000,1800000),half,half]
def choose(history=None,blocked=(),pages=4000,added=800,digest='hash'):
    db=sqlite3.connect(':memory:')
    db.execute('create table searches(topic,url,found,added,sha,state)')
    db.execute("insert into searches values('name','a/1',?,?,?,'ok')",(pages,added,digest))
    return g.gain112(db,history if history is not None else normal,set(blocked),{'hash':data()},parse,url)
ordinary=('x','b/1','ok',1,400)
normal=[ordinary]*2
def test_bounded():
    assert choose()==('gain112-hash','a/2')
    assert not choose([])
    assert not choose([ordinary])
    assert not choose(normal+[('gain112-hash','a/2','ok',1,800)])
    assert not choose([('gain112-hash','c/2','ok',1,10)]+normal)
    assert choose([('gain112-hash','c/2','ok',1,10)]+normal*3)
def test_provenance_and_limits():
    assert not choose(digest='unmatched')
    assert not choose(blocked=['a/2'])
    assert not choose(pages=2500)
    assert not choose(pages=2550)
    assert not choose(added=5)
    assert not choose([('x','a/2','timeout',2,0)]+normal)
    assert not choose(normal+[('x','c/2','timeout',2,0)])
def test_utility():
    x=data()
    assert g.stable112(x)>0
    for bad in [(100,88,40,900000,1800000),(100,95,29,900000,1800000),
                (100,91,40,599999,1800000),(100,91,40,600000,0)]:
        assert not g.merit112(bad)
    assert g.merit112(x[0])>g.merit112((*x[0][:4],3000000))
    x[-1]=(50,46,5,50000,900000)
    assert not g.stable112(x)
def test_order_independent():
    pairs=[('a','b/1',5000,1900,'a'),('b','a/1',5000,150,'b')]
    for v in (pairs,pairs[::-1]):
        assert g.select112(v,{'a':data(),'b':data()},set(),parse,url)==('gain112-a','b/2')

def test_release_receipts():
    records = g.REFERENCE112
    assert len(records)==10
    for digest,(overall,early,late) in records.items():
        assert len(bytes.fromhex(digest))==32
        assert g.stable112((overall,early,late))>0
        assert all(overall[i]==early[i]+late[i] for i in (0,1,2,4))
        assert 0<=overall[3]-early[3]-late[3]<=200000

def test_monitor(tmp_path):
    from monitor112 import report
    queue=tmp_path/'q'
    registry=tmp_path/'r'
    c=sqlite3.connect(queue)
    c.executescript("""
    create table searches(id,at,received,added,sha,state,topic);
    insert into searches values(1,0,7,4,'x','ok','gain112-probe');
    insert into searches values(2,0,7,1,'z','ok','regular');
    create table editions(id,query_sha256);
    insert into editions values(1,'x'),(2,'x'),(3,'z');
    create table win64(query_sha256);
    insert into win64 values('x');
    create table shelf64(query_sha256);
    insert into shelf64 values('x');
    """)
    c.close()
    c=sqlite3.connect(registry)
    c.executescript("""
    create table jobs(id,node);
    insert into jobs values(1,'aws1'),(2,'aws1'),(3,'az1');
    create table done(id,n,urls,outcome);
    insert into done values(1,4,2,'ok'),(3,5,2,'ok');
    """)
    c.close()
    v=report(registry,queue)
    assert len(v['pages'])==1 and v['pages'][0]['deferred']==1
    assert v['nodes']==[dict(page=1,node='AWS',allocated=2,returned=1,ok=1,observations=4,urls=2)]
