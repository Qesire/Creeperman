"""No network or live controller necessary."""
import importlib.util
import json
from pathlib import Path
import sqlite3

from creeperman.d140.common import fingerprint

spec = importlib.util.spec_from_file_location("edition_hour",Path(__file__).parents[1]/"scripts/d140/edition_hour.py")
hour = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hour)


def test_hour(tmp_path):
    db = sqlite3.connect(":memory:")
    db.executescript("""
      CREATE TABLE discovery_seen(first_batch,prior,weight);
      CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
      CREATE TABLE source_reviewed_publications(revision,created);
      CREATE TABLE d140_edition_credit(batch_id,approval);
      CREATE TABLE batches(batch_id,attempt_id);
      CREATE TABLE attempts(attempt_id,task_id,issued,reported,outcome);
      CREATE TABLE tasks(task_id,provider);
      INSERT INTO tasks VALUES(1,'source');
      INSERT INTO source_reviewed_publications VALUES(1,400),(2,4000),(3,4001);
      INSERT INTO source_reviewed_publication_batches VALUES('x',1),('a',2),('b',2),('c',2),('z',3);
      INSERT INTO discovery_seen VALUES('x',0,'7'),('a',0,'0.2'),('a',1,'5'),('a',0,'0.1'),('b',0,'0.5'),
                                        ('c',0,'0.4'),('z',0,'1');
      INSERT INTO batches VALUES('a',1),('b',2),('c',3);
      INSERT INTO attempts VALUES(1,1,401,500,'complete'),(2,1,400,500,'complete'),(3,1,401,500,'complete');
    """)
    for k in "abc":
        doc = dict(batch=k)
        sig = fingerprint(doc)
        (tmp_path/sig).mkdir()
        (tmp_path/sig/"approved.json").write_text(json.dumps(doc) if k!="c" else '{"batch":"b"}')
        db.execute("INSERT INTO d140_edition_credit VALUES(?,?)",(k,sig))
    result = hour.account(db,db,tmp_path,4000)
    assert result["all"] == dict(host_years=4,net_eed="1.2")
    assert result["issued_in_hour"] == dict(host_years=2,net_eed="0.3")
    assert result["issued_earlier"]["net_eed"] == "0.5"
    assert result["unattributed"]["net_eed"] == "0.4"
    assert result["providers"]["source"]["net_eed"] == "0.8"
    assert hour.account(db,db,tmp_path,8000)["all"]["host_years"] == 0


def test_limits():
    db = sqlite3.connect(":memory:")
    db.executescript("""
      CREATE TABLE providers(provider,policy,window,requests,bytes,next_epoch,busy_until);
      INSERT INTO providers VALUES('p','{"window_seconds":3600,"requests":120,"bytes":1000}',1,117,101,0,0);
      CREATE TABLE published(provider,task);
      INSERT INTO published VALUES('p',1),('p',2);
      CREATE TABLE tasks(task_id,state,requests_max,bytes_max);
      INSERT INTO tasks VALUES(1,'READY',4,33),(2,'PRODUCED',1,200);
    """)
    hit = hour.service_limits(db,7100,["p"])["p"]
    assert hit["flags"] == ["request_limit"] and hit["ready"]==1
    assert hit["next_window"]==7200 and hit["minimum_reservation"]==4
    assert not hour.service_limits(db,7200,["p"])["p"]["flags"]
    db.execute("UPDATE providers SET requests=116,busy_until=7190")
    assert hour.service_limits(db,7100,["p"])["p"]["flags"]==["waiting"]


def test_no_stale_forecast():
    line = json.dumps(dict(at=20,forecast=dict(covered=0,demand=3,viable=0,shortfall=3,
                                               search=dict(state="requested")),
                           pending=dict(x=8,y="waiting")))
    assert hour.latest([line,"..."],80)["pending"] == {"x":8}
    assert hour.latest([line],201) is None
    assert hour.latest([line],19) is None
