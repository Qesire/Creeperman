"""A fixed annual range must survive later state, receipt and evidence changes."""
import importlib.util
import json
from pathlib import Path

import pytest

from creeperman import discovery_policy, source_settlement
from creeperman.d140 import annual_http, annual_queue, inbox
from creeperman.d140.common import bind, database, save, wire


spec = importlib.util.spec_from_file_location("historical_targets",
    Path(__file__).parents[1] / "scripts/d140/historical_targets.py")
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


@pytest.fixture
def state(tmp_path):
    annual = tmp_path / "annual"
    annual.mkdir()
    book = tmp_path / "consumer/authority"
    book.mkdir(parents=True)
    meta = dict(metadata=dict(baseline=dict(at="1970-01-01T00:01:40+00:00", revision=5, host_years=2),
                              cohort=dict(ids=[2, 6], size=5, covered_at_baseline=1)),
                as_of="1970-01-01T00:03:20+00:00", revision=8, ledger_host_years=3,
                queue=dict(covered=2),original_cohort_additions=dict(host_years=1, net_eed="0.1234"))
    with database(annual / "followup.sqlite", schema=annual_queue.DDL) as db:
        bind(db, "annual-sources-v1", ["fixture", {"id": "a"}, "scope", [1998, 1999]])
        for i, (host, year, status) in enumerate([
                ("prior.org",1999,"settled"), ("one.org",1999,"covered"), ("one.org",1998,"pending"),
                ("two.org",1998,"directory_wait"), ("many.org",1998,"pending"), ("more.org",1998,"pending"),
                ("next.org",1999,"covered")], 1):
            db.execute("""INSERT INTO targets(id,hostname,year,explicit,state,created,first_seen)
                          VALUES(?,?,?,1,?,50,1)""", (i,host,year,status))
            db.execute("INSERT INTO origins VALUES(?,?,?,1,1,?)", (i,"a"*64,"b"*64,"c"*64))
        db.execute("INSERT INTO origins VALUES(5,?,?,2,1,?)", ("d"*64,"e"*64,"f"*64))
        db.execute("UPDATE targets SET attempts=1 WHERE id=5")
    with database(annual / "annual.sqlite", schema=annual_http.DDL) as db:
        bind(db, "annual-network-v1", ["fixture", "a", "endpoint", "scope", {}])
        db.execute("INSERT INTO annual_attempt VALUES(1,'scope','test','now',1,?,NULL,NULL)",
                   (wire(dict(hops=[dict(endpoint="cdx")])),))
        db.execute("INSERT INTO attempts VALUES('id',1,'test','many.org',1998,1,1,1,12,13,14,NULL,?)",
                   (wire({}),))
    with database(tmp_path / "consumer/inbox.sqlite", schema=inbox.DDL) as db:
        bind(db, "inbox-v1", ["consumer","fixture"])
        for b, v, at, date in (("a", "b", 25, "9902"), ("d", "e", 210, "9807")):
            batch, version = b*64, v*64
            manifest = dict(batch_id=batch, node_id="node", payload_sha256="1"*64,
                            binding=dict(input=dict(sha256="2"*64)))
            entry = dict(manifest=manifest,task=dict(origin_family="adminet",contract="directory-adminet-v1",
                         source_url=f"https://admi.net/new/new{date}.html"))
            receipt = dict(node_id="node",batch_id=batch,receipt_id=b,sha256=manifest["payload_sha256"])
            review = wire(dict(authority="a",batch_id=batch,review_version=version))
            db.execute("""INSERT INTO incoming(batch_id,node_id,state,acked,entry,receipt,result,processed)
                VALUES(?,'node','PROCESSED',1,?,?,?,?)""", (batch,wire(entry),wire(receipt),review,at))
            db.execute("INSERT INTO reviews VALUES(?,?,?,?,NULL)", (batch,version,review,at))
    save(book/"current-reviewed.json",dict(revision=10,sha256="hash",ledger="file",host_years=4,authority="a"))
    with database(book/"ledger.sqlite",schema=discovery_policy.DDL+source_settlement.PUBLICATION_DDL) as db:
        db.executescript("""INSERT INTO source_reviewed_publications VALUES
            (5,'r5','p',2,1,90),(8,'r8','q',3,1,180),(10,'hash','file',4,1,230);
            INSERT INTO discovery_policy_meta VALUES('source_settlement:published_revision','10');
            INSERT INTO discovery_seen VALUES('prior.org',1999,'f',1,'1'),('one.org',1999,'f',0,'5'),
                ('one.org',1998,'g',0,'0.1234'),('next.org',1999,'h',0,'2'),('more.org',1998,'draft',0,'9');
            INSERT INTO source_reviewed_publication_batches VALUES('f',5),('g',8),('h',10);
            INSERT INTO discovery_evidence_holds VALUES('one.org',1998,'sha',8,'g','bad','["bad"]','rep');
            INSERT INTO discovery_evidence_events VALUES('one.org',1998,11,'draft','good','g','bad','why','p');""")
        db.execute("INSERT INTO discovery_reviewed_records VALUES('f','one.org',1999,'first',?)", (
            json.dumps(dict(hostname="one.org",year=1999,edition_review=dict(batch="a"*64,review="b"*64),
                            source_sha256="2"*64,record_locator=dict(line=1))),))
    return meta


def test_exact_range_and_first_credits_exclude_futures_and_never_net_out_holds(tmp_path,state):
    detail = []
    report = audit.report(tmp_path,state,emit=detail.append)
    assert report["anchors_match"] and report["interval_eed"] == "0.1234"
    assert [r["observed"] for r in report["anchors"]] == [1,2]
    assert report["located"] == 5 and report["hosts"] == 4
    assert [r["id"] for r in detail] == [2,3,4,5,6]
    assert report["sources"] == dict(available_at_creation=5, after_second_anchor=1, rows=6,
                                     receipts=2, originals=1)
    assert report["overlap"]["published_but_held"] == report["overlap"]["effective_coverage"] == 1
    assert report["overlap"]["awaiting_publication"] == 1
    assert sum(report["primary"].values()) == 5
    assert report["overlap"]["initial_only_other_adminet"] == 4
    assert report["overlap"]["current_only_other_adminet"] == 3
    assert report["first_channels"] == {"edition": 1, "unlinked": 1}
    assert report["overlap"]["first_edition_from_initial_receipt"] == 1
    assert report["receipt_increments"]["after_second_anchor"] == 1
    assert report["original_increments"]["after_second_anchor"] == 0
    assert {"reserved","charged","cdx_hop","later_same_year_lead"} <= set(detail[3]["flags"])
    assert detail[3]["primary"] == "check_dated_web_reference"
    assert "one.org" not in json.dumps([report,detail])
    with database(tmp_path/"annual/followup.sqlite") as db:
        db.execute("UPDATE targets SET state='manual',explicit=0")
    updated = audit.report(tmp_path,state)
    assert updated["keys_sha256"] == report["keys_sha256"] and updated["anchors_match"]
    assert updated["states"] == {"manual":5}


def test_missing_dates_are_unknown_and_superseded_receipts_keep_history(tmp_path,state):
    with database(tmp_path/"consumer/inbox.sqlite") as db:
        row = db.execute("SELECT entry FROM incoming WHERE batch_id=?", ("a"*64,)).fetchone()
        entry = json.loads(row[0])
        entry["task"].update(format="periodical", edition=dict(year=1999,date="1998-01-01"))
        db.execute("UPDATE incoming SET entry=? WHERE batch_id=?", (wire(entry),"a"*64))
        db.execute("UPDATE incoming SET state='ACKED' WHERE batch_id=?", ("d"*64,))
    result = audit.report(tmp_path,state)
    assert result["overlap"]["unknown_year"] == 5
    assert result["overlap"]["superseded_origin"] == 1
    assert result["overlap"]["initial_only_adminet"] == 5
    assert not result["overlap"].get("dated_literal_lead")
    assert result["primary"]["review_year_unknown"] == 4
    assert result["sources"]["receipts"] == 2


def test_later_receipt_in_the_original_range_differs_from_first_target_creation(tmp_path,state):
    with database(tmp_path/"consumer/inbox.sqlite") as db:
        db.execute("UPDATE reviews SET processed=60 WHERE rowid=2")
    with database(tmp_path/"annual/followup.sqlite") as db:
        db.execute("UPDATE targets SET first_seen=2,created=70 WHERE id=6")
    result = audit.report(tmp_path,state)
    assert result["cutoff"] == dict(first_seen=1, last_seen=2, first_created=50, last_created=70)
    assert result["overlap"]["initial_only_other_adminet"] == 4
    assert result["overlap"]["last_projection_only_other_adminet"] == 3
    assert result["overlap"]["baseline_only_other_adminet"] == 3
    assert result["sources"]["later_by_first_anchor"] == 1


def test_missing_identity_and_receipt_are_reported_independently(tmp_path,state):
    with database(tmp_path/"annual/followup.sqlite") as db:
        db.execute("DELETE FROM origins WHERE target=4")
        db.execute("DELETE FROM targets WHERE id=4")
    with database(tmp_path/"consumer/inbox.sqlite") as db:
        db.execute("UPDATE reviews SET result=? WHERE rowid=1", (wire({"wrong":True}),))
    result = audit.report(tmp_path,state)
    assert result["missing"] == 1 and not result["anchors_match"]
    assert result["sources"]["unbound"] == 4 and result["overlap"]["no_active_receipt"] == 3
    assert not result["overlap"].get("initial_only_other_adminet")


def test_bad_metadata_or_mixed_authority_fails_closed(tmp_path,state):
    state["metadata"]["cohort"]["size"] = 4
    with pytest.raises(ValueError,match="bounds"):
        audit.report(tmp_path,state)
    state["metadata"]["cohort"]["size"] = 5
    with database(tmp_path/"consumer/authority/ledger.sqlite") as db:
        db.execute("UPDATE source_reviewed_publications SET host_years=99 WHERE revision=8")
    with pytest.raises(ValueError,match="historical publication"):
        audit.report(tmp_path,state)
    with database(tmp_path/"annual/annual.sqlite") as db:
        db.execute("UPDATE identity SET value=?", (wire(["fixture","other","endpoint","scope"]),))
    with pytest.raises(ValueError,match="authority"):
        audit.report(tmp_path,state)


def test_read_only_and_indexed(tmp_path,state):
    with database(tmp_path/"annual/followup.sqlite") as db:
        db.execute("ATTACH DATABASE ? AS net", (str(tmp_path/"annual/annual.sqlite"),))
        db.execute("ATTACH DATABASE ? AS book", (str(tmp_path/"consumer/authority/ledger.sqlite"),))
        for sql, params in ((audit.TARGETS,(10,2,6)),(audit.ORIGINS,(2,6))):
            plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN "+sql, params)]
            assert not any("SCAN " in row or "TEMP B-TREE" in row for row in plan)
    network = tmp_path/"annual/annual.sqlite"
    network.rename(network.with_suffix(".backup"))
    with pytest.raises(audit.sqlite3.OperationalError):
        audit.report(tmp_path,state)
    assert not network.exists()
