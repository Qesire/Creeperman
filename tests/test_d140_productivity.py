import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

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
    assert result["materials"]["edition-other"]["hour"] == [2, 10000, 2]
    db.executescript("CREATE TABLE d140_custodian_credit(batch_id); INSERT INTO d140_custodian_credit VALUES('c');")
    legacy = metrics.ledger(db, now)
    assert legacy["materials"]["custodian-other"]["hour"] == [1, 5000, 1]
    assert (legacy["totals"], legacy["sources"]) == (result["totals"], result["sources"])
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


def material_ledger():
    from creeperman.discovery_policy import DDL
    from creeperman.source_settlement import PUBLICATION_DDL

    db = sqlite3.connect(":memory:")
    db.executescript(DDL + PUBLICATION_DDL)
    return db


def publish(db, when, units, *, sent=1, trial=None, profile=None, url="https://private.invalid/",
            source="private-source", prior=False):
    from creeperman.d140 import custodian_awards, edition_awards

    revision = db.execute("SELECT count(*)+1 FROM discovery_batches").fetchone()[0]
    batch = f"batch-{revision}"
    node = ("d140-directory:" if trial else "d140-custodian:" if profile else "d140-capture:") + batch
    db.execute("""INSERT INTO discovery_nodes(id,kind,family,operator,url,context,features,state)
        VALUES(?,'artifact','fixture','fixture',?,'','{}','reviewed')""", (node, url))
    weight = str(units / 10000)
    db.execute("""INSERT INTO discovery_batches(id,node_id,prior,receipt_sha,requests,bytes,wall_millis,
        net_eed,qualified_count,new_count) VALUES(?,?,?,'sha',0,0,0,?,?,?)""",
               (batch, node, prior, weight, sent, int(bool(units))))
    if units:
        db.execute("INSERT INTO discovery_seen VALUES(?,1999,?,?,?)", (batch + ".private.invalid", batch, prior, weight))
    if when is not None:
        count = db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0]
        db.execute("INSERT INTO source_reviewed_publications VALUES(?,'sha','file',?,1,?)", (revision, count, when))
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES(?,?)", (batch, revision))
    # Use the same audit records as both approval writers. The pre-B qualified
    # count in an approval deliberately differs from the submitted batch size.
    c = SimpleNamespace(f=SimpleNamespace(db=db))
    stats = dict(settlement=batch, qualified=sent+10, baseline=10, approved=sent+10)
    if trial:
        plan = dict(source_id=source, trial=trial)
        edition_awards._credits(c, [(plan, None, stats, Path(batch))])
    if profile:
        plan = dict(task=dict(source_id=source), profile=profile)
        custodian_awards._credit(c, plan, dict(approval=batch), stats)


def test_direct_material_windows_split_t2_by_verified_route_and_count_only_submitted_keys():
    db = material_ledger()
    now = 7*86400 - 8*3600 + 300
    book = "https://dir.pastinter.net/url/" + "a"*24
    column = "https://archive.org/download/powerplaymagazine-fixture/test_djvu.txt"
    publish(db, now-90000, 6300, profile="archive95", prior=True)
    publish(db, now-3601, 2200, sent=2, profile="boardwatch")
    publish(db, now-901, 1100, sent=5, trial="T2", url=column)
    publish(db, now-300, 1300, sent=4, trial="T2", url=book, source="pastinter-page-private")
    publish(db, now-60, 0, sent=7, trial="T2", url=book, source="pastinter-page-private")
    publish(db, now-3, 4000, sent=3, profile="boardwatch")
    publish(db, now-2, 5000)  # Ordinary capture. Only the source breakdown counts this batch.
    publish(db, now+1, 5555, profile="webkb")
    publish(db, None, 6666, profile="drum")
    result = metrics.ledger(db, now)
    materials = result["materials"]
    assert set(materials) == {"boardwatch", "pastinter-v1", "powerplay-rated-sites-v1"}
    assert materials["pastinter-v1"]["today"] == [1, 1300, 11]
    assert materials["powerplay-rated-sites-v1"]["quarter"] == [0, 0, 0]
    assert materials["powerplay-rated-sites-v1"]["hour"] == [1, 1100, 5]
    assert materials["boardwatch"]["day"] == materials["boardwatch"]["line"] == [2, 6200, 5]
    assert materials["boardwatch"]["hour"] == [1, 4000, 3]
    assert result["totals"]["line"] == [5, 13600] and result["totals"]["all"] == [6, 19900]
    for span in ("quarter", "hour", "today", "day", "line"):
        assert result["sources"]["print"][span] == materials["pastinter-v1"][span]
        assert result["sources"]["directory"][span] == materials["powerplay-rated-sites-v1"][span]
        assert result["sources"]["archive"][span] == materials["boardwatch"][span]
    assert "private" not in json.dumps(result) and "https:" not in json.dumps(result)


def test_unattributed_and_absent_materials_cannot_expose_arbitrary_labels():
    db = material_ledger()
    assert metrics.ledger(db, 500000) is None
    publish(db, 499990, 100)
    assert metrics.ledger(db, 500000)["materials"] == {}
    publish(db, 499991, 200, trial="T3", url="https://dir.pastinter.net/url/" + "a"*24)
    publish(db, 499992, 300, trial="private-unrecognized")
    publish(db, 499993, 400, profile="private-profile")
    result = metrics.ledger(db, 500000)
    assert set(result["materials"]) == {"edition-other", "custodian-other"}
    assert result["materials"]["edition-other"]["line"] == [2, 500, 2]
    assert result["materials"]["custodian-other"]["line"] == [1, 400, 1]
    assert "private" not in json.dumps(result)
    db.execute("DROP TABLE discovery_nodes")
    assert metrics.ledger(db, 500000) == result


def test_material_groups_cover_all_supported_profiles_and_edition_routes():
    from creeperman.d140.custodian_awards import PROFILES

    db = material_ledger()
    recipes = {
        "pastinter-v1": ("T2", "https://dir.pastinter.net/url/" + "a"*24),
        "powerplay-rated-sites-v1": ("T2", "https://archive.org/download/powerplaymagazine-fixture/test_djvu.txt"),
        "scout-v1": ("T3", "https://scout.wisc.edu/report/2001/0914"),
        "lsm-site-v2": ("T6", "https://www.ibiblio.org/pub/Linux/docs/LSM/LSM.1999-08-29.gz"),
        "retained-directory-v1": ("T6", "https://web.archive.org/web/19991231235959id_/http://www.dmoz.org/Arts/"),
    }
    for name in PROFILES:
        publish(db, 400000, 50, profile=name)
    for trial, url in recipes.values():
        publish(db, 400000, 50, trial=trial, url=url)
    result = metrics.ledger(db, 400001)
    assert set(result["materials"]) == PROFILES.keys() | recipes.keys()
    assert all(row["line"] == [1, 50, 1] for row in result["materials"].values())
    assert "https:" not in json.dumps(result)
    assert "private" not in json.dumps(result)


def test_overlapping_direct_batch_cannot_be_counted_twice():
    db = material_ledger()
    publish(db, 400000, 500, trial="T2", profile="boardwatch")
    with pytest.raises(ValueError, match="overlapping direct credit"):
        metrics.ledger(db, 400001)
