"""Rewards and publication/export snapshots must share one identity."""
import pytest
from creeperman.d140 import directory_engine as engine,directory_checkpoint as check
from creeperman.d140.common import save


@pytest.fixture
def publication(tmp_path,monkeypatch):
    monkeypatch.setattr(check,"AUTHORITY",tmp_path)
    data=dict(credit_trace=[dict(batch="a",weight="1",engine="wiby",search=1,
                                 found=102,published=104,format="bookmarks")],excluded_published=[],
              baseline=101,program="p",knowledge_sha256="k",hours=[dict(closed=False)],
              unattended_by_format={"bookmarks":dict(net_eed="1")},
              per_search={"1":dict(unattended_net_eed="1",new_domains=7)})
    save(tmp_path/"current-reviewed.json",dict(sha256="q"))
    save(tmp_path/"fresh.json",data)
    return tmp_path,data


def seal(path,data):
    save(path/"growth-checkpoint.json",dict(schema="d141.growth-checkpoint.v1",ledger_sha256="q",
         basis=check.basis(data),export=dict(verified=len(data["credit_trace"])),hours=data["hours"]))


@pytest.mark.parametrize("published,expected",[(3700,1.0),(3701,0.0),(7300,0.0)])
def test_only_verified_same_hour_trace_buys_a_query_or_format(publication,published,expected):
    home,data=publication
    data["credit_trace"][0]["published"]=published
    # A stale derived summary cannot override the receipt or campaign clock.
    data["per_search"]["1"]["same_hour_net_eed"]="56"
    data["same_hour_by_format"]={"bookmarks":dict(net_eed="56")}
    save(home/"fresh.json",data,replace=True)
    assert engine._gains(home)=={"1":0.0}
    assert not engine.productive(home,"wiby",set())
    seal(home,data)
    assert engine._gains(home)=={"1":expected}
    assert bool(engine.productive(home,"wiby",set()))==bool(expected)


def test_old_trace_retains_query_reward_without_guessing_missing_format(publication):
    home,data=publication
    del data["credit_trace"][0]["format"]
    save(home/"fresh.json",data,replace=True)
    seal(home,data)
    assert engine._gains(home)=={"1":1.0}
    assert not engine.productive(home,"wiby",set())


def test_no_reward_for_pending_export_or_stale_pointer(publication):
    home,data=publication
    assert check.due(home,data)
    assert engine._gains(home)=={"1":0.0}
    assert engine._performance(home)["per_search"]["1"]["new_domains"]==7
    assert not engine.productive(home,"wiby",set())
    seal(home,data)
    assert engine._gains(home)=={"1":1.0}
    assert engine.productive(home,"wiby",set())
    assert not check.due(home,data)
    assert check.due(home,dict(data,hours=[dict(closed=True),dict(closed=False)]))
    save(home/"current-reviewed.json",dict(sha256="next"),replace=True)
    assert engine._gains(home)=={"1":0.0}
    assert check.due(home,data)


@pytest.mark.parametrize("delta",[
    dict(credit_trace=[dict(batch="b",weight="1")]),
    dict(excluded_published=[{"host":"a.example","year":1996}]),
    dict(program="v2"),dict(knowledge_sha256="k2"),dict(baseline=102),
    dict(peer_pending_trace=[{"task":"pending"}])])
def test_same_score_different_evidence_requires_recheck(publication,delta):
    home,data=publication
    seal(home,data)
    assert not check.verified(home,dict(data,**delta))


def test_historical_ranking_only_when_both_releases_match(publication):
    import sqlite3
    from creeperman.d140.common import decode,sha
    home,data=publication
    seal(home,data)
    save(home/"frozen.json",{"policy":"original"})
    p=home/"growth-checkpoint.json"
    save(p,dict(decode(p.read_bytes()),authority="a",revision=8,freeze=sha(home/"frozen.json")),replace=True)
    save(home/"current-reviewed.json",dict(authority="a",revision=9,sha256="next"),replace=True)
    assert not check.verified(home,data,history=True)
    from contextlib import closing
    with closing(sqlite3.connect(home/"ledger.sqlite")) as db:
        db.execute("CREATE TABLE source_reviewed_publications(revision INTEGER,sha256 TEXT)")
        db.executemany("INSERT INTO source_reviewed_publications VALUES(?,?)",[(8,"q"),(9,"next")])
        db.commit()
        assert not check.verified(home,data)
        assert check.verified(home,data,history=True) and engine._gains(home)=={"1":1.0}
        assert not check.due(home,data)
        assert check.due(home,dict(data,hours=[dict(closed=True)]))
        assert check.due(home,dict(data,excluded_published=[{"reason":"changed"}]))
        db.execute("UPDATE source_reviewed_publications SET sha256='other' WHERE revision=8")
        db.commit()
        assert check.due(home,data) and engine._gains(home)=={"1":0.0}
        db.execute("UPDATE source_reviewed_publications SET sha256='q' WHERE revision=8")
        db.commit()
        save(home/"frozen.json",{"policy":"different"},replace=True)
        assert not check.verified(home,data,history=True)


def test_same_publication_bytes_after_replacement_and_program_turnover(publication):
    import sqlite3
    from contextlib import closing
    from creeperman.d140.common import decode,sha
    home,data=publication
    save(home/"frozen.json",{"policy":"original"})
    save(home/"program.json",{"version":"original"})
    data["program"]=sha(home/"program.json")
    seal(home,data)
    p=home/"growth-checkpoint.json"
    stamp=dict(decode(p.read_bytes()),authority="a",revision=8,freeze=sha(home/"frozen.json"),evidence_generation=0)
    save(p,stamp,replace=True)
    with closing(sqlite3.connect(home/"ledger.sqlite")) as db:
        db.executescript("""
            CREATE TABLE source_reviewed_publications(revision,sha256);
            INSERT INTO source_reviewed_publications VALUES(8,'q'),(9,'temporary'),(10,'q');
            CREATE TABLE discovery_evidence_events(revision);
            INSERT INTO discovery_evidence_events VALUES(9),(10);
        """)
    save(home/"current-reviewed.json",dict(authority="a",revision=10,sha256="q"),replace=True)
    assert not check.verified(home,data) and check.due(home,data)
    save(p,dict(stamp,revision=10,evidence_generation=1),replace=True)
    assert check.due(home,data)
    save(p,dict(stamp,revision=10),replace=True)
    assert check.verified(home,data) and not check.due(home,data)
    save(home/"program.json",{"version":"new"},replace=True)
    assert check.due(home,data)


def test_audit_stream_preserves_exact_bytes(tmp_path,monkeypatch):
    import hashlib
    from pathlib import Path
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/"scripts"/"d140"))
    from frozen_reconciliation import _published_rows
    path=tmp_path/"release"
    data=b'{"year":1999}\r\n{"year":2000}'
    path.write_bytes(data)
    pin=hashlib.sha256(data).hexdigest()
    def no_copy(*_):
        raise AssertionError("whole ledger in memory")
    monkeypatch.setattr(Path,"read_bytes",no_copy)
    assert list(_published_rows(path,pin))==[{"year":1999},{"year":2000}]
    for changed in (data.replace(b"\r\n",b"\n"),data+b"\n",data.splitlines(keepends=True)[0]):
        path.write_bytes(changed)
        with pytest.raises(ValueError,match="publication changed"):
            list(_published_rows(path,pin))


def test_frozen_credit_is_removed_before_timeline_and_policy_reward(publication,monkeypatch):
    from contextlib import closing
    import sqlite3
    from pathlib import Path
    from creeperman.d140 import directory_fresh
    from creeperman.d140.common import fingerprint
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/"scripts"/"d140"))
    from growth_checkpoint import _checked_station
    home,data=publication
    kept=dict(data["credit_trace"][0],host="active.org",year=1999,domain="issuer.org")
    held=dict(kept,host="held.org",weight="12")
    later=dict(kept,host="later.org",weight="7",published=3800)
    repaired=dict(kept,host="replaced.org",weight="9")
    credits=[kept,held,later,repaired]
    data.update(credit_trace=credits,at=7400,**directory_fresh.windows(credits,101,7400))
    for h in data["hours"]:
        h.update(channels=dict(wiby=dict(receipts=4)),tasks={"registered":3},discovery_cohort={},screening={})
    frozen=dict(quarantine=[dict(host="held.org",year=1999)],uncredited=[dict(host="replaced.org",year=1999)])
    clean,rejected=_checked_station(data,frozen)
    assert data["credit_trace"]==credits and clean["credit_trace"]==[kept,later]
    assert clean["net"]["net_eed"]=="8" and clean["automatic_streak"]==0
    first,second,_=clean["hours"]
    assert first["resident_search_receipts_per_same_hour_eed"]=="4"
    assert first["transferred_out_eed"]==second["delayed"]["net_eed"]=="7"
    assert first["tasks"]=={"registered":3}
    save(home/"fresh.json",data,replace=True)
    with closing(sqlite3.connect(home/"ledger.sqlite")) as db:
        db.execute("CREATE TABLE discovery_evidence_changes(generation INTEGER)")
    stamp=dict(schema="d141.growth-checkpoint.v1",ledger_sha256="q",evidence_generation=0,
        basis=check.basis(data),export=dict(verified=2),hours=clean["hours"],excluded_credit=rejected,
        verified_credit_sha256=fingerprint(clean["credit_trace"]))
    save(home/"growth-checkpoint.json",stamp)
    assert engine._gains(home)=={"1":1.0}
    assert not check.due(home,data)
    save(home/"growth-checkpoint.json",dict(stamp,excluded_credit=[fingerprint(kept),fingerprint(held)]),replace=True)
    assert engine._gains(home)=={"1":0.0}
    save(home/"growth-checkpoint.json",stamp,replace=True)
    with closing(sqlite3.connect(home/"ledger.sqlite")) as db,db:
        db.execute("INSERT INTO discovery_evidence_changes VALUES(1)")
    assert check.due(home,data) and engine._gains(home)=={"1":0.0}


@pytest.fixture
def frozen_publication(tmp_path,monkeypatch):
    from pathlib import Path
    import sqlite3
    from contextlib import closing, nullcontext
    from types import SimpleNamespace
    from creeperman.core import canonical,sha
    from creeperman.d140.common import fingerprint,wire
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/"scripts"/"d140"))
    import frozen_reconciliation as frozen
    pin,policy,authority="f"*64,"a"*64,dict(id="test-authority")
    root=tmp_path/"consumer/authority"
    root.mkdir(parents=True)
    save(root/"frozen.json",dict(authority=authority,data_kind="synthetic_fixture",policy_sha256=policy,rule_version="v1"))
    save(root.parent/"review.json",{})
    context=SimpleNamespace(tlds={"org"},diagnostics=[],binding=authority,rule_version="v1",
                            policy_sha256=policy,unchanged=lambda:True,close=lambda:None)
    monkeypatch.setattr(frozen,"ReviewContext",lambda *_:context)
    selector=dict(hostname="new.org",position=["byte",30],reference="https://new.org")
    entry=dict(selector=selector,line=2,row_sha256="0"*64,witness={"title":"1999"})
    plan=dict(batch="incoming",version="edition-1",entries=[entry],
              spec=dict(input_sha256="b"*64,edition_year=1999))
    approval=fingerprint(plan)
    save(root/"edition-reviews"/approval/"approved.json",plan)
    record=dict(hostname="new.org",year=1999,authority=authority["id"],rule_version="v1",reviewer="directory",
                reason="fixture",validation_status="verified_web_year",evidence_type="historical_directory",
                evidence_id="one",review_policy_sha256=policy,source_sha256="b"*64,
                source_url="https://issuer.org/1999",date_semantics="issue year",
                edition_review=dict(batch="incoming",review="edition-1",approval=approval),
                evidence=dict(selector=selector,row_sha256="0"*64,witness=entry["witness"]),
                record_locator=dict(line=2,position=selector["position"]))
    key=(record["hostname"],record["year"])
    ledger=root/"published.jsonl"
    ledger.write_bytes(canonical(record))
    digest=sha(ledger)
    head=dict(sha256=digest,ledger=ledger.name,authority=authority["id"],revision=1,host_years=1)
    save(root/"current-reviewed.json",head)
    credit=dict(host=key[0],year=key[1],revision=1,source_sha256="b"*64,batch="original",approval=approval)
    report=dict(program=pin,at=10,credit_trace=[credit],excluded_published=[])
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory=sqlite3.Row
        db.executescript("""
            CREATE TABLE identity(name,value);
            CREATE TABLE targets(explicit,attempts,priority);
            CREATE TABLE discovery_seen(hostname,year,prior,weight,first_batch);
            INSERT INTO discovery_seen VALUES('new.org',1999,0,'1','original');
            CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
            INSERT INTO source_reviewed_publication_batches VALUES('original',1);
            CREATE TABLE source_reviewed_publications(revision INTEGER PRIMARY KEY,created,sha256,ledger,host_years);
            CREATE TABLE discovery_evidence_events(hostname,year,batch_id,evidence_id,revision);
            CREATE TABLE discovery_reviewed_records(hostname,year,batch_id,record);
            CREATE TABLE discovery_evidence_holds(hostname,year,record_sha256,reasons,batch_id,evidence_id,report_sha256,revision);
        """)
        db.execute("INSERT INTO source_reviewed_publications VALUES(1,1,?,?,1)",(digest,ledger.name))
        db.execute("INSERT INTO identity VALUES('annual-network-v1',?)",
                   (wire(["synthetic_fixture",authority["id"],frozen.cdx.ENDPOINT,
                          frozen.cdx.QUERY_SCOPE,frozen.annual_http.POLICY]),))
        db.execute("INSERT INTO discovery_reviewed_records VALUES(?,?,'original',?)",(*key,canonical(record).decode()))
        db.execute("""INSERT INTO discovery_evidence_holds VALUES(?,?,?,'["wrong_scope"]','original','one',?,1)""",
                   (*key,digest,"c"*64))
        monkeypatch.setattr(frozen,"readonly",lambda *_:nullcontext(db))
        yield frozen,db,ledger,head,report,record


def test_frozen_directory_release_needs_same_original_approval_and_selector(tmp_path,frozen_publication):
    from creeperman.core import canonical,sha
    frozen,db,ledger,head,report,record=frozen_publication
    root,digest,credit=ledger.parent,head["sha256"],report["credit_trace"][0]
    key=(record["hostname"],record["year"])
    for altered in (dict(report,credit_trace=[]),dict(report,credit_trace=[dict(credit,approval="d"*64)]),
                    dict(report,program=None)):
        audit=frozen.audit(tmp_path,station=altered)
        assert not audit.get("released") and audit["quarantine"][0]["reasons"]==["wrong_scope"]
    audit=frozen.audit(tmp_path,station=report)
    assert audit["program"]==report["program"] and audit["quarantine"]==[]
    assert audit["released"]==[dict(host="new.org",year=1999,batch="original",evidence_id="one",
        record_sha256=digest,previous_report_sha256="c"*64)]
    changed=dict(record,record_locator=dict(line=2,position=["byte",31]))
    assert not frozen._exact_credit(root,credit,changed,"original",{})
    snapshot=tmp_path/"old.jsonl"
    snapshot.write_bytes(ledger.read_bytes())
    replacement=dict(record,evidence_id="second",record_locator=dict(line=7,position=["byte",120]))
    ledger.write_bytes(canonical(replacement))
    db.execute("INSERT INTO discovery_evidence_events VALUES(?,?,'replacement','second',2)",key)
    db.execute("INSERT INTO source_reviewed_publications VALUES(2,2,?,?,1)",(sha(ledger),ledger.name))
    save(root/"current-reviewed.json",dict(head,revision=2,sha256=sha(ledger)),replace=True)
    rejected=dict(credit,reason="wrong_scope")
    audit=frozen.audit(tmp_path,station=dict(report,credit_trace=[],excluded_published=[rejected]))
    assert not audit["quarantine"] and not audit["released"]
    assert audit["replaced_directory_holds"][0]["original"]==rejected
    audit=frozen.audit(tmp_path,station=report)
    assert audit["uncredited"]==[dict(host="new.org",year=1999,reason="replaced_first_receipt")]
    audit=frozen.audit(tmp_path,station=report,snapshot=(head,snapshot))
    assert audit["revision"]==1 and audit["released"][0]["record_sha256"]==digest
    assert not audit["uncredited"]


def test_frozen_keeps_pinned_keys_across_unpublished_and_later_credits(tmp_path,frozen_publication):
    from creeperman.core import canonical,sha
    frozen,db,ledger,head,report,record=frozen_publication
    db.execute("INSERT INTO discovery_seen VALUES('next.org',1999,0,'1','next')")
    assert frozen.audit(tmp_path,station=report)["count"]==1
    db.execute("INSERT INTO source_reviewed_publication_batches VALUES('next',2)")
    newer=ledger.with_name("later.jsonl")
    newer.write_bytes(ledger.read_bytes()+canonical(dict(record,hostname="next.org",evidence_id="next")))
    db.execute("INSERT INTO source_reviewed_publications VALUES(2,2,?,?,2)",(sha(newer),newer.name))
    # Publication intent is durable before the writer replaces the pointer.
    assert frozen.audit(tmp_path,station=report)["count"]==1
    save(ledger.parent/"current-reviewed.json",
         dict(head,revision=2,ledger=newer.name,sha256=sha(newer),host_years=2),replace=True)
    pinned=frozen.audit(tmp_path,station=report,snapshot=(head,ledger))
    assert (pinned["revision"],pinned["count"])==(1,1)
    assert frozen.audit(tmp_path,station=report)["count"]==2


@pytest.mark.parametrize("column,other",[("sha256","f"*64),("ledger","wrong.jsonl"),("host_years",2)])
def test_frozen_rejects_mismatched_publication(tmp_path,frozen_publication,column,other):
    frozen,db,_,_,report,_=frozen_publication
    db.execute(f"UPDATE source_reviewed_publications SET {column}=?",(other,))
    with pytest.raises(ValueError,match="different checkpoint snapshots"):
        frozen.audit(tmp_path,station=report)


@pytest.mark.parametrize("case,error",[
    ("missing","published keys absent"),("duplicate","duplicate key"),
    ("unpublished","unpublished key"),("future","unpublished key")])
def test_frozen_checks_exact_file_membership(tmp_path,frozen_publication,case,error):
    from creeperman.core import canonical,sha
    frozen,db,ledger,head,report,record=frozen_publication
    db.execute("INSERT INTO discovery_seen VALUES('extra.org',1999,0,'1','extra')")
    if case in ("missing","duplicate","future"):
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES('extra',?)",
                   (2 if case=="future" else 1,))
    if case!="missing":
        second=record if case=="duplicate" else dict(record,hostname="extra.org")
        ledger.write_bytes(ledger.read_bytes()+canonical(second))
        db.execute("UPDATE source_reviewed_publications SET sha256=?,host_years=2",(sha(ledger),))
        save(ledger.parent/"current-reviewed.json",dict(head,sha256=sha(ledger),host_years=2),replace=True)
    with pytest.raises(ValueError,match=error):
        frozen.audit(tmp_path,station=report)
