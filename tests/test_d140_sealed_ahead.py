"""Advance D112 discovery over sealed local work, with task and grant checks intact."""
import pytest
from d140_document_support import ROBOTS
from d140_periodical_support import document, page
from d140_support import responses
from test_d140_discovery import factory
from creeperman.d140 import gate, publication
from creeperman.d140.common import database


def setup(path):
    query = page(*(document(f"entry-{i}",title=f"Title {i}") for i in range(13)))
    f, owner, feeder = factory(path, opener=responses(ROBOTS,(200,{},query)))
    front=f.central
    front.publisher=publication.configure(front,dict(reserve_bytes=0))
    front.discovery["edition_buffer"]={"low":25,"high":40}
    with database(front.path, write=True,schema=publication.DDL) as db:
        publication.initialize(db)
    f.worker.tick()
    first=owner.tick()
    assert first["decisions"]==13
    req=owner._request()["discovery"]
    return f,owner,feeder,req


def test_registered_feed_opens_room_for_later_discovery(tmp_path):
    f,owner,feeder,req=setup(tmp_path)
    with database(f.central.path,write=True) as db:
        check=lambda:gate._demand(f.central,db,f.now,req)
        assert check()==(0,"awaiting_supply")
        feeder._discover(db)
        assert gate._sealed_editions(db)==13
        assert check()==(27,"needed")
        assert db.execute("SELECT count(*)FROM discovery_attempts").fetchone()[0]==1
        assert db.execute("SELECT count(*)FROM attempts").fetchone()[0]==0
        f.central.discovery["pull_sources"]=True
        assert check()==(0,"awaiting_supply")
        del f.central.discovery["pull_sources"]
        bad={**req,"feed":{**req["feed"],"sha256":"c"*64}}
        with pytest.raises(ValueError,match="feed changed"):
            gate._demand(f.central,db,f.now,bad)
    feeder.page=5
    assert feeder.tick()["created"]==5
    with database(f.central.path,write=True) as db:
        assert gate._sealed_editions(db)==8
        assert gate._demand(f.central,db,f.now,req)==(27,"needed")
        db.execute("UPDATE supply_files SET error='awaiting_query_report'")
        assert gate._demand(f.central,db,f.now,req)==(0,"awaiting_supply")
        db.execute("UPDATE supply_files SET error=NULL")
        name="d112-"+"f"*64+"-0-30.jsonl"
        db.execute("INSERT INTO supply_files(name,state) VALUES(?,'PENDING')",(name,))
        assert gate._sealed_editions(db)==38
        assert gate._demand(f.central,db,f.now,req)==(0,"awaiting_supply")
        db.execute("UPDATE supply_files SET line=31 WHERE name=?",(name,))
        assert gate._sealed_editions(db) is None
