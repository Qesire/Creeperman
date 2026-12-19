import sqlite3,importlib.util
from pathlib import Path
from types import SimpleNamespace as NS
import pytest
def fresh():
    sp=importlib.util.spec_from_file_location('resident104',Path(__file__).parent/'azure/resident139.py')
    r=importlib.util.module_from_spec(sp);sp.loader.exec_module(r)
    return r

def test_optional_locked(tmp_path):
    r=fresh()
    r.root=tmp_path
    ticks=[]
    r.time=NS(sleep=lambda x:ticks.append(x))
    d=sqlite3.connect(tmp_path/'registry.sqlite3')
    try:
        d.execute('create table rounds(node,at)')
        d.execute('begin exclusive')
        r.sleep_until('complete',60,0,0)
        assert len(ticks)==60
    finally:d.close()

def test_rechecks_busy():
    r=fresh()
    ticks=[]
    r.time=NS(sleep=lambda x:ticks.append(x))
    def fn():
        if len(ticks)<2:
            e=sqlite3.OperationalError('busy')
            e.sqlite_errorcode=sqlite3.SQLITE_BUSY
            raise e
        return 7
    assert r.retry_read104(fn)==7 and ticks==[.1,.2]
    def broken():raise sqlite3.OperationalError('bad schema')
    with pytest.raises(sqlite3.OperationalError):r.retry_read104(broken)
