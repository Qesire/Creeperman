"""Local synthetic regression. No host access. Run with the project venv and -B."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
import gzip
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import socket
import sqlite3
import sys
import threading
from types import SimpleNamespace as NS
import zlib

import pytest

P = Path(__file__).resolve().parent
SCRIPT = P/'release139/periodical_fleet.py'


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fleet = module('test_only_fleet', SCRIPT)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def blocked(*args, **kwargs):
        pytest.fail('unexpected network or external process')
    monkeypatch.setattr(socket, 'getaddrinfo', blocked)
    monkeypatch.setattr(socket.socket, 'connect', blocked)
    monkeypatch.setattr(fleet.subprocess, 'Popen', blocked)


@pytest.fixture
def lab(tmp_path, monkeypatch):
    release = P/'release139'
    for name, pin in fleet.FILES.items():
        fleet.pinned(release/'creeperman'/name, pin)
    wire = next(release.glob('queue104-*.py'))
    fleet.pinned(wire, next(x.split()[0] for x in (release/'SHA256SUMS').read_text().splitlines() if x.endswith(wire.name)))
    m = module('synthetic_wire', wire)
    # Import the pinned parser under a private namespace, not the venv variant.
    pkg = '_synthetic_periodicals'
    spec = importlib.util.spec_from_file_location(pkg, release/'creeperman/__init__.py')
    monkeypatch.setitem(sys.modules, pkg, importlib.util.module_from_spec(spec))
    lane = module(pkg+'.recall_offline', release/'creeperman/recall_offline.py')
    for k in ('F', 'R', 'IA'):
        folder = tmp_path/k
        folder.mkdir()
        monkeypatch.setattr(fleet, k, folder)
        with closing(fleet.writable(folder/'state.sqlite3')) as db:
            lane.start(db)
    monkeypatch.setattr(fleet, 'BASE', tmp_path)
    inbox = tmp_path/'recall/inbox'
    inbox.mkdir(parents=True)
    plan = {f'issue{i}': dict(id=f'issue{i}', series='sample', doc_index=i,
                               query_sha256='d'*64) for i in range(15)}
    path = tmp_path/'registry.sqlite3'
    out = tmp_path/'sender'
    out.mkdir()
    with closing(fleet.writable(path)) as db, closing(fleet.writable(out/'state.sqlite3')) as sender:
        fleet.start(db, lane)
        lane.start(sender)
        for node, char in [('one','a'), ('two','b')]:
            fleet.join(db, node, char*64)
        yield NS(lane=lane, m=m, db=db, plan=plan, path=path, sender=sender,
                 inbox=inbox, out=out)


def documents(item='issue0', body=None):
    if body is None:
        body = b' HTTP://Example.org/page.html ' + b' print '*400
    meta = dict(metadata=dict(identifier=item, date='1999-05-12'),
                files=[dict(name='Page one_djvu.txt', size=len(body),
                            sha1=hashlib.sha1(body).hexdigest())])
    return {'https://archive.org/metadata/'+item: fleet.pack(meta),
            'https://archive.org/download/'+item+'/Page%20one_djvu.txt': body}


def prepare(lab, body=None):
    task, = fleet.claim(lab.db, 'one', lab.plan, 1, 100)
    lane = lab.lane
    docs = documents(task['id'], body)
    meta, raw, size, n, urls = lane.source(task, {b'org'}, lambda u, lim: docs[u])
    with lab.sender:
        lab.sender.execute('insert into done values(?,?,?,?,?,?,?,?,?,NULL)',
                           (task['id'], 100, 'ok', lane.encode(meta), size, n, urls,
                            lane.sha(raw), zlib.compress(raw, 2) if raw else None))
    return next(fleet.pending(lab.sender))


def accept(lab, x, node='one'):
    return fleet.accept(lab.db, node, lab.plan, x, lab.lane, lab.inbox)


def test_parallel_claim_and_identity(lab):
    barrier = threading.Barrier(2)
    def issue(node):
        with closing(fleet.writable(lab.path)) as db:
            barrier.wait(timeout=4)
            return {r['id'] for r in fleet.claim(db, node, lab.plan, 8, 10)}
    with ThreadPoolExecutor(2) as executor:
        first, second = executor.map(issue, ['one', 'two'])
    assert not first & second and first | second == lab.plan.keys()
    assert {x['id'] for x in fleet.claim(lab.db, 'one', lab.plan, 8, 11)} == first
    for node, key in [('one', 'f'), ('other', 'b')]:
        with pytest.raises(ValueError):
            fleet.join(lab.db, node, key*64)
    for n in [0,-1,True,1.5]:
        with pytest.raises(ValueError):
            fleet.claim(lab.db, 'one', lab.plan, n, 20)
    with pytest.raises(ValueError):
        fleet.claim(lab.db, 'one', {}, 1, 30)


@pytest.mark.parametrize('reply', ['wrong', 'no_replay', 'bad_replay', 'disconnect'])
def test_keep_outbox(lab, reply):
    x = prepare(lab)
    def send(msg):
        assert msg['item'] == x
        if reply == 'disconnect':
            raise EOFError
        if reply == 'wrong':
            return dict(ack='0'*64, replay=False)
        good = dict(ack=fleet.sha(fleet.pack(x)))
        if reply == 'bad_replay':
            good['replay'] = 1
        return good
    with pytest.raises((EOFError, ValueError)):
        fleet.flush(lab.sender, send)
    assert list(fleet.pending(lab.sender)) == [x]


@pytest.mark.parametrize('when', ['before_link', 'after_link', 'lost_ack'])
def test_disconnect_and_restart(lab, monkeypatch, when):
    x = prepare(lab)
    assert x['n'] == x['urls'] == 1
    def cut(*args, **kwargs):
        raise ConnectionError('interrupted')
    def send(msg):
        accept(lab, msg['item'])
        cut()
    with monkeypatch.context() as patch:
        if when == 'before_link':
            patch.setattr(lab.lane.os, 'link', cut)
        elif when == 'after_link':
            patch.setattr(lab.lane.gzip, 'open', cut)
        with pytest.raises(ConnectionError):
            fleet.flush(lab.sender, send)
    assert list(fleet.pending(lab.sender)) == [x]
    with closing(fleet.writable(lab.path)) as db:
        while lab.lane.publish(db, lab.inbox):
            pass
        def retry(msg):
            return fleet.accept(db, 'one', lab.plan, msg['item'], lab.lane, lab.inbox)
        stats = fleet.flush(lab.sender, retry)
        assert stats == dict(sent=1, replayed=1, references=1)
        assert db.execute('select count(*) from done').fetchone() == (1,)
        assert not list(fleet.pending(lab.sender))
        assert fleet.flush(lab.sender, retry)['sent'] == 0
        assert 'issue0' not in {r['id'] for r in fleet.claim(db,'one',lab.plan,8,120)}
    path, = lab.inbox.iterdir()
    assert gzip.decompress(path.read_bytes()) == fleet.inflate(x['body'])
    with pytest.raises(ValueError, match='conflicting replay'):
        accept(lab, dict(x, at=101))


@pytest.mark.parametrize('bad', ['sender','series','catalogue_row','date_url','source_url',
                                  'year_evidence_for_target','n','receipt','literal_url',
                                  'byte_offset','extra_compressed_bytes','wrong_token'])
def test_receipt_validation(lab, bad):
    x = prepare(lab)
    if bad in x['meta']:
        x['meta'][bad] = 'wrong'
    elif bad == 'receipt':
        x['receipt'] = '3'*64
    elif bad == 'n':
        x['n'] += 1
    elif bad == 'extra_compressed_bytes':
        x['body'] = base64.b64encode(base64.b64decode(x['body'])+b'!').decode()
    elif bad != 'sender':
        row = json.loads(fleet.inflate(x['body']))
        row.update({'literal_url':dict(literal_url='http://other.invalid/'),
                    'byte_offset':dict(byte_offset=x['size']),
                    'wrong_token':dict(raw_token='not-the-host.invalid')}[bad])
        raw = lab.lane.encode(row)
        x.update(receipt=fleet.sha(raw), body=base64.b64encode(zlib.compress(raw)).decode())
    with pytest.raises(ValueError):
        accept(lab, x, 'two' if bad == 'sender' else 'one')
    assert lab.db.execute('select ack from jobs').fetchone() == (None,)
    assert lab.db.execute('select count(*) from done').fetchone() == (0,)
    assert not list(lab.inbox.iterdir())


def test_empty_observation(lab):
    x = prepare(lab, body=b'no links '*300)
    assert x['body'] is None and x['n'] == 0
    assert not accept(lab, x)['replay']
    assert accept(lab, x)['replay']
    assert not list(lab.inbox.iterdir())


class Pipe:
    """One line per write, without sockets or child processes."""
    def __init__(self):
        import queue
        self.lines = queue.Queue()

    def write(self, data):
        self.lines.put(data)

    def flush(self):
        pass

    def readline(self, limit):
        return self.lines.get(timeout=5)[:limit]


def exchange(lab, monkeypatch, status=200, headers=None, standby=False, primary=False,
             verify_replay=False):
    import time
    m = lab.m
    tx, rx = Pipe(), Pipe()
    link = NS(stdin=tx, stdout=rx)
    docs = documents()
    seen = []
    clock = [100.0]

    def wait(seconds):
        clock[0] += seconds

    def get(session, url, **kwargs):
        wait(.001)  # model a positive request duration on the fake transport clock
        seen.append(url)
        assert url in docs and kwargs['allow_redirects'] is False
        return nullcontext(NS(headers=headers or {}, status_code=status,
                              iter_content=lambda _: [docs[url]]))

    def serve():
        try:
            with closing(fleet.writable(lab.path)) as db:
                fleet.serve(db, m, lab.lane, {'issue0':lab.plan['issue0']}, ['org'], [])
        finally:
            rx.write(b'')

    with monkeypatch.context() as mp:
        mp.setattr(fleet, 'sys', NS(stdin=NS(buffer=tx), stdout=NS(buffer=rx)))
        mp.setattr(fleet, 'gate', lambda *args: nullcontext(True))
        mp.setattr(fleet, 'signal', NS(alarm=lambda n: None))
        mp.setattr(fleet, 'time', NS(monotonic=lambda: clock[0], time=time.time, sleep=wait))
        mp.setattr(m, 'current', lambda *args: True)
        mp.setattr(m, 'resources', lambda *args: True)
        mp.setattr(m, 'ready', lambda *args: primary)
        mp.setattr(m.requests.Session, 'get', get)
        mp.setattr(m.RoundTransport.__init__, '__kwdefaults__',
                   dict(now=lambda: clock[0], sleep=wait))
        args = NS(node='test', limit=1, standby=standby, verify_replay=verify_replay)
        with ThreadPoolExecutor(1) as executor:
            remote = executor.submit(serve)
            try:
                result = fleet.client(lab.sender, lab.out, args, m, lab.lane, link)
            finally:
                tx.write(b'')
                remote.result(timeout=5)
    return result, seen


def test_complete_and_resume(lab, monkeypatch):
    report, calls = exchange(lab, monkeypatch)
    assert report['state'] == 'complete' and calls == list(documents())
    assert report['flushed'] == dict(sent=1, replayed=0, references=1)
    assert lab.db.execute('select count(*) from rounds').fetchone() == (1,)
    assert len(list(lab.inbox.iterdir())) == 1
    report, calls = exchange(lab, monkeypatch)
    assert report['state'] == 'empty' and not calls


def test_backoff(lab, monkeypatch):
    import time
    before = int(time.time())
    report, calls = exchange(lab, monkeypatch, 500)
    assert len(calls) == 1 and not report['flushed']['sent']
    due, = lab.db.execute('select after_at from jobs').fetchone()
    assert before+3600 <= due <= int(time.time())+3600
    assert lab.sender.execute('select after_at from retry').fetchone() == (due,)
    report, calls = exchange(lab, monkeypatch, 500)
    assert report['state'] == 'empty' and not calls
    with lab.sender, lab.db:
        lab.db.execute('update jobs set after_at=0')
        lab.sender.execute('update retry set after_at=0')
    report, calls = exchange(lab, monkeypatch, 500)
    assert report['flushed']['sent'] == len(calls) == 1
    assert lab.db.execute('select outcome from done').fetchone() == ('HTTP 500',)
    assert lab.sender.execute('select count(*) from retry').fetchone() == (0,)


@pytest.mark.parametrize('status,headers', [(401, {}), (403, {}), (429, {}), (503, {}),
                                            (500, {'Retry-After':'900'})])
def test_hold_propagation(lab, monkeypatch, status, headers):
    result, calls = exchange(lab, monkeypatch, status, headers)
    assert result['state'] == 'complete' and len(calls) == 1
    assert fleet.stopped(lab.sender)
    assert fleet.stopped(lab.db)
    with closing(fleet.ro(fleet.R/'state.sqlite3')) as primary:
        assert fleet.stopped(primary)
    result, calls = exchange(lab, monkeypatch)
    assert result['state'] == 'paused' and not calls


def test_standby_and_pause(lab, monkeypatch):
    result, calls = exchange(lab, monkeypatch, standby=True, primary=True)
    assert not calls and result['state'] == 'primary'
    (fleet.F/'pause').touch()
    result, calls = exchange(lab, monkeypatch)
    assert not calls and result['state'] == 'paused'
    assert not lab.db.execute('select * from jobs').fetchall()


def test_bad_frame():
    with pytest.raises(ValueError):
        fleet.read(io.BytesIO(b'{}'))
    with pytest.raises(ValueError):
        fleet.read(io.BytesIO(b'broken\n'))


def test_verify_replay_round_trip(lab, monkeypatch):
    accepted = []
    accept_result = fleet.accept
    def spy(*args):
        reply = accept_result(*args)
        accepted.append((fleet.pack(args[3]), reply))
        return reply
    monkeypatch.setattr(fleet, 'accept', spy)
    result, calls = exchange(lab, monkeypatch, verify_replay=True)
    assert calls == list(documents()) and result['verified_replay'] is True
    assert result['flushed'] == dict(sent=1, replayed=0, references=1)
    (first, receipt), (second, replay) = accepted
    assert first == second
    assert receipt == dict(ack=fleet.sha(first), replay=False)
    assert replay == dict(ack=fleet.sha(first), replay=True)
    assert lab.db.execute('select count(*),sum(n) from done').fetchone() == (1, 1)
    assert len(list(lab.inbox.iterdir())) == 1
    assert not list(fleet.pending(lab.sender))


@pytest.mark.parametrize('bad', ['ack', 'replay'])
def test_verify_replay_retain_pending(lab, bad):
    x = prepare(lab)
    sig = fleet.sha(fleet.pack(x))
    wrong = dict(ack=sig, replay=True)
    wrong[bad] = '0'*64 if bad == 'ack' else False
    rx = io.BytesIO()
    for reply in [dict(state='ready'), dict(ack=sig, replay=False), wrong]:
        fleet.write(rx, reply)
    rx.seek(0)
    link = NS(stdin=io.BytesIO(), stdout=rx)
    args = NS(node='one', limit=1, standby=False, verify_replay=True)
    with pytest.raises(ValueError, match='replay verification'):
        fleet.client(lab.sender, lab.out, args, lab.m, lab.lane, link)
    _, original, repeated = link.stdin.getvalue().splitlines()
    assert original == repeated == fleet.pack(dict(op='result', item=x))
    assert list(fleet.pending(lab.sender)) == [x]


def test_prefix_and_loss(lab,tmp_path,monkeypatch):
    p = tmp_path/'queue.sqlite3'
    if sys.platform=='win32':
        # Emulate a privately owned Linux file for the permission check.
        monkeypatch.setattr(fleet,'os',NS(getuid=lambda:0))
        original=Path.stat
        def stat(path,*args,**kw):
            st=original(path,*args,**kw)
            return st.__class__((st.st_mode&~0o022,*st[1:])) if path==p else st
        monkeypatch.setattr(Path,'stat',stat)
    def load():
        return fleet.append61([lab.plan['issue0']],{'issue0','external'},p,lab.lane)
    base=load()
    fleet.claim(lab.db,'one',base,1,0)
    with closing(fleet.writable(p)) as w:
        with w:
            w.execute('create table editions(seq integer primary key,id,series,query_sha256,doc_index)')
            w.execute('insert into editions values(1,"x","first",?,1)',('a'*64,))
        plan=load()
        assert [x['id'] for x in fleet.claim(lab.db,'two',plan,1,0)]==['x']
        fleet.check61(lab.db,plan)
        with w:
            w.execute('insert into editions values(10,"y","second",?,3)',('b'*64,))
        fleet.check61(lab.db,load())
        with w:w.execute('update editions set doc_index=5 where seq=1')
        with pytest.raises(ValueError):fleet.check61(lab.db,load())
        with w:w.execute('update editions set id="eXternal" where seq=1')
        with pytest.raises(ValueError):load()
    p.unlink()
    with pytest.raises(ValueError):fleet.claim(lab.db,'one',load(),2,1)

@pytest.mark.parametrize('name',['pause','provider_stop'])
def test_shared_stops(lab,monkeypatch,name):
    for directory in (fleet.F, fleet.IA, fleet.R, fleet.F/'autosupply61'):
        directory.mkdir(exist_ok=True)
        flag=directory/name
        flag.touch()
        result,calls=exchange(lab,monkeypatch)
        assert not calls and result['state']=='paused'
        flag.unlink()

def test_probe(lab,monkeypatch):
    tx,rx=Pipe(),Pipe()
    monkeypatch.setattr(fleet,'sys',NS(stdin=NS(buffer=tx),stdout=NS(buffer=rx)))
    monkeypatch.setattr(fleet,'signal',NS(alarm=lambda n:None))
    hello=dict(plan=fleet.PLAN,wire=fleet.PIN,code=fleet.sha(SCRIPT.read_bytes()))
    fleet.write(tx,dict(op='probe',**hello))
    n=lab.db.total_changes
    fleet.serve(lab.db,lab.m,lab.lane,lab.plan,[],[])
    assert fleet.read(rx)==dict(state='verified',**hello)
    fleet.write(tx,dict(op='probe',**dict(hello,code='0'*64)))
    with pytest.raises(ValueError):fleet.serve(lab.db,lab.m,lab.lane,lab.plan,[],[])
    assert n==lab.db.total_changes

def test_file_path_and_digest(lab):
    docs=documents()
    for invalid in ('folder/bad_djvu.txt','file\nx_djvu.txt','..\\bad_djvu.txt'):
        url=next(iter(docs))
        obj=json.loads(docs[url])
        obj['files'][0]['name']=invalid
        docs[url]=fleet.pack(obj)
        with pytest.raises(ValueError,match='no public OCR'):
            lab.lane.source(lab.plan['issue0'],{b'org'},lambda u,lim:docs[u])

def test_fair_delay():
    resident=module('resident',P/'azure/resident139.py')
    assert [resident.fair_delay(7,i,None,1000) for i in range(1,7)]==[7,7,75,7,7,75]
    assert resident.fair_delay(3,1,405,1000)==60
    assert resident.fair_delay(18,1,399,1000)==18
    assert resident.rest(dict(state='busy'))==30
    assert resident.rest(dict(state='paused'))==300

def test_autowake(tmp_path):
    resident=module('resident',P/'azure/resident139.py')
    resident.root=tmp_path
    ticks=[]
    resident.time=NS(sleep=lambda x:ticks.append(x))
    previous=resident.catalogue_stamp()
    queue=tmp_path/'autosupply61/queue.sqlite3'
    queue.parent.mkdir()
    queue.touch()
    resident.sleep_until('empty',300,previous,0)
    assert len(ticks)==10
    previous=resident.catalogue_stamp()
    queue.with_name(queue.name+'-wal').touch()
    resident.sleep_until('empty',300,previous,0)
    assert len(ticks)==20
    resident.sleep_until('paused',300,previous,0)
    assert len(ticks)==320

def test_early_azure_resume(tmp_path):
    resident=module('resident',P/'azure/resident139.py')
    resident.root=tmp_path
    ticks=[]
    resident.time=NS(sleep=lambda x:ticks.append(x))
    with closing(sqlite3.connect(tmp_path/'registry.sqlite3')) as d:
        with d:
            d.execute('create table rounds(node,at)')
            d.execute("insert into rounds values('aws61-a',20)")
    resident.sleep_until('complete',75,(),15)
    assert len(ticks)==3
    resident.sleep_until('complete',60,(),25)
    assert len(ticks)==63

@pytest.fixture(autouse=True)
def windows_flock(monkeypatch):
    if sys.platform=='win32':
        import msvcrt
        def lock(fd,flags):
            fd=fd.fileno()
            os.lseek(fd,0,0)
            try:msvcrt.locking(fd,msvcrt.LK_NBLCK,1)
            except OSError as exc:raise BlockingIOError from exc
        import os
        monkeypatch.setitem(sys.modules,'fcntl',NS(LOCK_EX=2,LOCK_NB=4,flock=lock))

@pytest.mark.parametrize('room',[False,True])
def test_d85_equivalent(lab,room,monkeypatch):
    lane=lab.lane
    rows=list(lab.plan.values())[:3]
    docs={}
    for r in rows:docs.update(documents(r['id']))
    a=threading.Event()
    b=threading.Event()
    def get(url,limit):
        if url.endswith('metadata/issue1') and room:
            assert a.wait(2)
            b.set()
        return docs[url]
    extract=lane.extract85
    def parse(*args):
        if args[1]['edition']=='issue0' and room:
            a.set()
            assert b.wait(2)
        return extract(*args)
    monkeypatch.setattr(lane,'extract85',parse)
    run=lab.m.clone43(lane.run85,source=lane.fetch85,publish=lambda *_:None,room85=lambda:room)
    result=run(lab.sender,lab.inbox,rows,{b'org'},3,90,delay=0,get=get)
    assert result['success']==3 and result['parse85']['async_count']==(3 if room else 0)
    for r,x in zip(rows,fleet.pending(lab.sender),strict=True):
        meta,raw,size,n,urls=lane.source(r,{b'org'},lambda u,l:docs[u])
        assert (x['meta'],fleet.inflate(x['body']),x['size'],x['n'],x['urls'])==(meta,raw,size,n,urls)

def test_stop_with_prior_in_flight(lab):
    lane=lab.lane
    rows=list(lab.plan.values())[:3]
    def get(u,l):
        if u.endswith('metadata/issue1'):raise lane.Status(429)
        return documents()[u]
    run=lab.m.clone43(lane.run85,source=lane.fetch85,publish=lambda *_:None,room85=lambda:True)
    result=run(lab.sender,lab.inbox,rows,{b'org'},3,90,delay=0,get=get)
    assert result.get('hold')=='HTTP 429' and result['success']==1 and result['attempted']==2
    assert fleet.stopped(lab.sender) and len(list(fleet.pending(lab.sender)))==1

def test_late_parser_failure_is_local(lab,monkeypatch):
    lane=lab.lane
    rows=list(lab.plan.values())[:2]
    first=lane.extract85
    def parse(*args):
        if args[1]['edition']=='issue0':raise ValueError('test')
        return first(*args)
    monkeypatch.setattr(lane,'extract85',parse)
    run=lab.m.clone43(lane.run85,source=lane.fetch85,publish=lambda *_:None,room85=lambda:True)
    docs={**documents(),**documents('issue1')}
    result=run(lab.sender,lab.inbox,rows,{b'org'},2,90,delay=0,get=lambda u,l:docs[u])
    assert result['success']==1 and result['ValueError']==1
    assert [x['outcome'] for x in fleet.pending(lab.sender)]==['ValueError','ok']
