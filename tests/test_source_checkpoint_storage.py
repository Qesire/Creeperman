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
    assert pack(j)["changed"] == 1
    assert p.read_bytes().startswith(c.MAGIC)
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


def test_zero_idle_disables_both_clock_checks(ranges, monkeypatch):
    journal, path, original = ranges
    monkeypatch.setattr(c.time, "time", lambda: path.stat().st_mtime - .050)
    assert c.sweep(journal, idle=1, floor=0)["checked"] == 0
    assert pack(journal)["changed"] == 1
    assert c.sweep(journal, restore=True)["changed"] == 1
    assert path.read_bytes() == original


@pytest.mark.parametrize("cut", [1, 15, 101])
def test_truncated_unpacked_database_defers_before_acquisition(ranges, cut):
    journal, path, original = ranges
    path.write_bytes(original[:-cut])
    assert pack(journal)["changed"] == 0

    @c.guarded
    def acquire(hub, journal, job):
        pytest.fail("partial page reached acquisition")

    with pytest.raises(RetryLater):
        acquire(None, journal, dict(id="test"))
    assert path.read_bytes() == original[:-cut]


@pytest.mark.parametrize("page", [512, 4096, 32768, 65536])
def test_sqlite_page_geometry(page):
    encoded = 1 if page == 65536 else page
    head = c.SQLITE + encoded.to_bytes(2, "big")
    assert c._whole_pages(head, page * 2)
    assert not c._whole_pages(head, page * 2 - 1)
    assert not c._whole_pages(c.SQLITE + b"\x00\x00", page)
