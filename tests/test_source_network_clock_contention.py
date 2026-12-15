"""Real local SQLite contention, no HTTP, no access to project state."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3,time,threading,hashlib
import pytest
from creeperman import source_network as gate_mod
from creeperman.sqlite_runtime import connect

URL='https://clock.example.invalid/record'
TOKEN='fixture';OWNER='owner'
def setup(tmp_path,*,lease=False):
    source,queue=tmp_path/'source.sqlite3',tmp_path/'queue.sqlite3'
    with closing(connect(source)):
        pass
    if lease:
        with closing(connect(queue)) as q,q:
            q.execute('CREATE TABLE source_leases(token TEXT,worker TEXT,status TEXT,until_epoch REAL)')
            q.execute("INSERT INTO source_leases VALUES(?,?,'leased',?)",(TOKEN,OWNER,time.time()+1000))
    gate=gate_mod.NetworkGate(source,queue,interval=0)
    gate.bind_source(TOKEN,OWNER,URL)
    return source,queue,gate

def request(gate):
    return gate._reserve(URL,TOKEN,OWNER,'source',0,request_id='fixture-key')


def test_busy_reservation_reuses_single_handle_and_restores_timeout(tmp_path):
    from creeperman.sqlite_runtime import SQLiteHandlePool
    s, q, g = setup(tmp_path)
    connections = []
    def borrow():
        db = connect(s, timeout=1.333)
        connections.append(db)
        return db
    pool = SQLiteHandlePool(borrow)
    g.connection = lambda path: pool.take() if path == s else closing(connect(q))
    try:
        with closing(connect(s)) as held:
            held.execute("BEGIN IMMEDIATE")
            for _ in range(3):
                with pytest.raises(gate_mod._ClockWriterBusy):
                    g._reserve_once(URL, TOKEN, OWNER, "source", 0, request_id="fixture-key",
                                    check_id=None, range_request=None, retry=False)
                assert connections[0].execute("PRAGMA busy_timeout").fetchone()[0] == 1333
        assert request(g)["allowed"]
        assert len(connections) == 1 and not connections[0].in_transaction
        assert connections[0].execute("PRAGMA busy_timeout").fetchone()[0] == 1333
    finally:
        pool.close()

def must_wait(gate,monkeypatch):
    reached,go=threading.Event(),threading.Event()
    original=gate._reserve_once
    def attempt(*a,**kw):
        try:return original(*a,**kw)
        except gate_mod._ClockWriterBusy:
            reached.set()
            assert go.wait(3)
            raise
    monkeypatch.setattr(gate,'_reserve_once',attempt)
    return reached,go

def test_writer_released(tmp_path,monkeypatch):
    s,q,g=setup(tmp_path)
    reached,go=must_wait(g,monkeypatch)
    with ThreadPoolExecutor(1) as pool,closing(connect(s)) as held:
        held.execute('BEGIN IMMEDIATE')
        future=pool.submit(request,g)
        try:
            assert reached.wait(3)
            with closing(connect(q,timeout=.04)) as db,db:
                db.execute('BEGIN IMMEDIATE')
                assert not db.execute('SELECT 1 FROM source_network_grants').fetchall()
                assert not db.execute('SELECT 1 FROM source_network_permits').fetchall()
                assert not db.execute('SELECT 1 FROM source_network_hosts').fetchall()
                assert not db.execute('SELECT 1 FROM source_network_requests').fetchall()
        finally:
            held.rollback();go.set()
        response=future.result(timeout=2)
    assert response['allowed']
    with closing(connect(q)) as db:
        assert db.execute('SELECT count(*) FROM source_network_grants').fetchone()[0]==1

def test_competing_completion_is_replayed(tmp_path,monkeypatch):
    s,q,g=setup(tmp_path)
    reached,go=must_wait(g,monkeypatch)
    with ThreadPoolExecutor(1) as pool,closing(connect(s)) as held:
        held.execute('BEGIN IMMEDIATE')
        future=pool.submit(request,g)
        try:
            assert reached.wait(3)
            held.rollback()
            other=request(g)
            g.record(other['permit_id'],OWNER,TOKEN,200,{},3,hashlib.sha256(b'abc').hexdigest())
        finally:
            go.set()
        replay=future.result(timeout=2)
    assert replay['completed'] and not replay['allowed'] and replay['permit_id']==other['permit_id']
    with closing(connect(q)) as db:
        assert db.execute('SELECT count(*) FROM source_network_grants').fetchone()[0]==1

@pytest.mark.parametrize('block',['lease','cooldown'])
def test_retry_rechecks_admission(tmp_path,monkeypatch,block):
    s,q,g=setup(tmp_path,lease=True)
    reached,go=must_wait(g,monkeypatch)
    with ThreadPoolExecutor(1) as pool,closing(connect(s)) as held:
        held.execute('BEGIN IMMEDIATE')
        future=pool.submit(request,g)
        try:
            assert reached.wait(3)
            if block=='lease':
                with closing(connect(q,timeout=.04)) as db,db:
                    db.execute("UPDATE source_leases SET status='expired'")
            else:
                held.execute("INSERT INTO source_http_clocks VALUES('clock.example.invalid',0,?)",(time.time()+500,))
        finally:
            held.commit();go.set()
        response=future.result(timeout=2)
    assert not response['allowed']
    assert response['reason']==('source_lease_expired' if block=='lease' else 'upstream_pacing')
    with closing(connect(q)) as db:
        assert not db.execute('SELECT 1 FROM source_network_permits').fetchall()

def test_busy_after_clock_mutation_not_retried(tmp_path,monkeypatch):
    s,q,g=setup(tmp_path)
    called=[]
    def fail(*a,**kw):
        called.append(True)
        exc=sqlite3.OperationalError('injected late failure')
        exc.sqlite_errorcode=sqlite3.SQLITE_BUSY
        raise exc
    monkeypatch.setattr(gate_mod.source_http_clock,'reserve',fail)
    with pytest.raises(sqlite3.OperationalError,match='late failure'):request(g)
    assert called==[True]
    with closing(connect(q)) as db:
        assert not db.execute('SELECT 1 FROM source_network_permits').fetchall()

def test_guard_runs_once(tmp_path):
    s,q,g=setup(tmp_path)
    called=[]
    g.request_guard=lambda *a:called.append('entered')
    assert request(g)['allowed']
    assert called==['entered']

def test_keep_same_db_path(tmp_path):
    db=tmp_path/'both.sqlite3'
    gate=gate_mod.NetworkGate(db,db)
    gate.bind_source(TOKEN,OWNER,URL)
    assert request(gate)['allowed']



def test_backoff_bounded_full_jitter(tmp_path, monkeypatch):
    source, queue, gate = setup(tmp_path)
    limits, sleeps = [], []
    def busy(*args, **kwargs):
        raise gate_mod._ClockWriterBusy from sqlite3.OperationalError("simulated busy")
    def draw(low, high):
        assert low == 0
        limits.append(high)
        return high / 2
    monkeypatch.setattr(gate, "_reserve_once", busy)
    monkeypatch.setattr(gate_mod.random, "uniform", draw)
    monkeypatch.setattr(gate_mod.time, "sleep", sleeps.append)
    with pytest.raises(sqlite3.OperationalError, match="simulated busy"):
        request(gate)
    assert limits[:6] == [.025, .05, .1, .2, .25, .25]
    assert len(limits) == 96 and len(sleeps) == 95
    assert max(limits) == .25 and sleeps == [cap / 2 for cap in limits[:-1]]
