import hashlib, os, sqlite3, threading, time
from contextlib import closing
from types import SimpleNamespace
import pytest
from creeperman import source_checkpoint_storage as c
from creeperman.source_storage_space import StoragePressure
from creeperman.source_worker import RetryLater
from contextlib import contextmanager


class Space:
    @contextmanager
    def reserve(self, token, size, *, kind):
        assert size > 0 and kind == "checkpoint"
        yield


@pytest.fixture
def ranges(tmp_path):
    folder = tmp_path / "inspections" / "test"
    folder.mkdir(parents=True)
    path = folder / "range.sqlite"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("create table media_chunks(start primary key,body)")
        db.executemany("insert into media_chunks values(?,?)",[(i,os.urandom(1111)+b'a'*64425) for i in range(20)])
    return SimpleNamespace(root=tmp_path, space=Space()), path, path.read_bytes()


def pack(j):
    return c.sweep(j, idle=0, floor=0)


def test_restore_during_acquisition(ranges):
    j,p,original = ranges
    assert pack(j)['saved'] == len(original)-p.stat().st_size > 0
    assert pack(j)['changed'] == 0
    @c.guarded
    def acquire(hub,journal,job):
        assert p.read_bytes()==original
        with closing(sqlite3.connect(p)) as db:
            assert db.execute("pragma integrity_check").fetchone()==('ok',)
            assert db.execute("select count(*) from media_chunks").fetchone()==(20,)
    acquire(None,j,dict(id='test'))
    assert pack(j)['changed']==1
    assert c.sweep(j,restore=True)['changed']==1
    assert p.read_bytes()==original


@pytest.mark.parametrize('suffix',['-wal','-journal','-shm'])
def test_open_and_recent(ranges,suffix):
    j,p,original = ranges
    assert c.sweep(j,floor=0)['checked']==0
    p.with_name(p.name+suffix).touch()
    assert not pack(j)['changed']
    assert p.read_bytes()==original


def test_stop_and_low_space(ranges,monkeypatch):
    j,p,original = ranges
    assert not c.sweep(j,idle=0,floor=2**62)['changed']
    assert not c._swap(p,j.space,pack=True,stop=lambda:True)
    def refuse(*a,**k): raise StoragePressure(100,0)
    monkeypatch.setattr(j.space,"reserve",refuse)
    assert pack(j)['errors']==1
    assert p.read_bytes()==original


def test_corrupt_never_falls_through(ranges):
    j,p,_ = ranges
    pack(j)
    truncated=p.read_bytes()[:-15]
    p.write_bytes(truncated)
    @c.guarded
    def acquire(hub,journal,job):
        raise AssertionError("must not issue a request")
    with pytest.raises(RetryLater):
        acquire(None,j,dict(id='test'))
    assert p.read_bytes()==truncated
    assert not list(p.parent.glob('.cm-range116-*'))


def test_locked_while_reading(ranges):
    j,p,original = ranges
    @c.guarded
    def acquire(hub,journal,job):
        result=[]
        t=threading.Thread(target=lambda:result.append(pack(j)))
        t.start()
        t.join(3)
        assert result[0]['busy']==1
    acquire(None,j,dict(id='test'))
    assert p.read_bytes()==original


def test_interrupt_on_replace(ranges,monkeypatch):
    j,p,original=ranges
    def fail(*args): raise OSError("simulated replacement failure")
    monkeypatch.setattr(c.os,"replace",fail)
    assert pack(j)['errors']==1
    assert p.read_bytes()==original
    assert not list(p.parent.glob('.cm-range116-*'))


def test_nogain_and_unlinked(ranges):
    j,p,original=ranges
    raw=c.SQLITE + os.urandom(1000000)
    p.write_bytes(raw)
    assert pack(j)['changed']==0
    assert p.read_bytes()==raw
    p.unlink()
    assert c.sweep(j, restore=True)['errors']==0
