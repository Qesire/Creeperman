from pathlib import Path
import sqlite3

import pytest

from d140_support import Fleet
from test_d140_publication import enabled
from creeperman.d140 import productivity as metrics
from creeperman.d140.common import database


def test_calendar_prior_late_direct_and_annual_credits_reconcile():
    db = sqlite3.connect(":memory:")
    now = 7*86400 - 8*3600 + 5*60
    db.executescript("""
      CREATE TABLE discovery_seen(year,prior,weight,first_batch);
      CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
      CREATE TABLE source_reviewed_publications(revision,host_years,created);
      CREATE TABLE discovery_batches(id,node_id,qualified_count,new_count,net_eed,prior);
      CREATE TABLE d140_edition_credit(batch_id,source);
      INSERT INTO d140_edition_credit VALUES ('b','pastinter-page-one'),('d','ibiblio-lsm-two');
    """)
    for revision,(bid,when,weight) in enumerate([
            ("a",now-5,0.1),("b",now-301,0.9999),("c",now-900,0.5),("d",now-10,0.0001),
            ("e",now+20,0.4)],1):
        db.execute("INSERT INTO source_reviewed_publications VALUES(?,?,?)",(revision,revision,when))
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES(?,?)",(bid,revision))
        db.execute("INSERT INTO discovery_seen VALUES(?,?,?,?)",(1996,bid=="a",str(weight),bid))
        db.execute("INSERT INTO discovery_batches VALUES(?,?,1,1,?,?)",(bid,"d140-capture:sample",str(weight),bid=="a"))
    result=metrics.ledger(db,now)
    assert result["totals"]["hour"]==[3,15000]
    assert result["totals"]["today"]==[1,1]
    assert result["totals"]["prior"]==[1,1000]
    assert result["totals"]["all"]==result["years"]["1996"]==[4,16000]
    assert result["sources"]["cdx"]["hour"]==[1,5000,1]
    assert result["sources"]["print"]["hour"]==[1,9999,1]
    assert result["sources"]["lsm"]["hour"]==[1,1,1]
    assert result["hours"][-1]==[3,15000]
    db.execute("UPDATE discovery_batches SET net_eed=21 WHERE id='b'")
    with pytest.raises(ValueError):
        metrics.ledger(db,now)


def test_overlapping_pending_reports_late_cost_and_expiry(tmp_path):
    f=enabled(Fleet(tmp_path))
    f.enqueue()
    f.central.claim_batch("w",f.claim())
    window=metrics.Hour()
    def read():
        with database(f.central.path) as db:
            window.collect(db,f.now)
        return window.summarize(f.now)
    assert not read()["nodes"]
    with database(f.central.path, write=True) as db:
        db.execute("UPDATE attempts SET reported=?,outcome='complete',unknown=0,late=0,requests=7,bytes=345 WHERE node_id='w'",(f.now,))
    first=read()
    assert first["sources"]["capture"]["completed"]==first["nodes"]["w"]["completed"]==1
    assert first["providers"]["provider"]["requests"]==7
    assert first==read()
    f.now+=3601
    assert not read()["nodes"]
    f.now-=3601
    assert read()==first
