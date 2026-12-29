"""Rule release holdout. These fixtures never open the production journals."""
import copy
import sqlite3

import pytest
from creeperman.d140 import directory_rulebook as rules, directory_edition_flow as flow
from creeperman.d140 import directory_corroboration as cross, philweb_directory as phil
from creeperman.d140.common import fingerprint,save,decode


def test_adoption_is_exact_and_idempotent():
    program = rules.manifest()
    db = sqlite3.connect(":memory:")
    db.executescript(flow.DDL)
    db.executemany("INSERT INTO jobs(aid,family,state) VALUES(?,?,?)", [
        ("verified","philweb","settled"), ("protected","philweb","blocked"),
        ("first","philweb","changed"),("other","adminet","changed"),
        ("fix","botany","unmatched"),("written","botany","error"),
        ("old","botany","covered"),("pending","botany","outbox")])
    db.execute("INSERT INTO decisions(aid,payload) VALUES('written','{}')")
    pin = fingerprint(program)
    with pytest.raises(ValueError):
        rules.adopt(db,program,"0"*64)
    assert rules.adopt(db,program,pin)==2
    assert rules.adopt(db,program,pin)==0
    assert {k for k, in db.execute("SELECT aid FROM jobs WHERE state='pending'")}=={"first","fix"}
    upd = copy.deepcopy(program)
    upd["recipes"]["botany"]["rules"]="a"*64
    assert rules.adopt(db,upd,fingerprint(upd))==1
    assert db.execute("SELECT count(*) FROM releases").fetchone()[0]==2
    assert {k["state"] for k in rules.failures(db,pin)["issues"]}=={"blocked","error","changed"}


def test_archive_candidate_must_have_compiled_root_and_exact_owner(tmp_path):
    save(tmp_path/"catalogs.json",dict(schema="d140.directory-catalogs.v1",sources=[]))
    save(tmp_path/"work-sources.json",dict(schema="d140.directory-candidates.v1",entries=[
        dict(host="philwebawardsarchive.org",url=phil.ROOT),
        dict(host="philwebawardsarchive.org",url=phil.ROOT+"elsewhere"),
        dict(host="other.org",url="https://other.org/page/3/")]))
    book=rules.manifest()
    counts=rules.discover(tmp_path,book,{"www.philwebawardsarchive.org":"wrong"})
    assert counts==dict(matched=1,active=0,unregistered=1)
    assert rules.discover(tmp_path,book,{"philwebawardsarchive.org":"publisher"})["active"]==1
    assert decode((tmp_path/"rule-catalogs.json").read_bytes())["sources"]==[
        dict(provider="publisher",url=phil.ROOT)]
    assert not decode((tmp_path/"catalogs.json").read_bytes())["sources"]


def test_corroboration_compares_every_retained_printed_record_in_order():
    def row(n):
        return dict(record_type="observation",record=dict(kind="text_url",position=["visible_character",n],
                    context="Archive",hostname="www.example.org",original_url="http://www.example.org"))
    first=[row(1),row(2)]
    assert cross.compare(first,first)==fingerprint(cross.printed(first))
    for wrong in ([],first[:1],first[::-1],first+[row(3)]):
        with pytest.raises(ValueError):
            cross.compare(first,wrong)
    for key in ("position","context","hostname","original_url"):
        other=copy.deepcopy(first)
        other[-1]["record"][key]="different"
        with pytest.raises(ValueError):
            cross.compare(first,other)
    with pytest.raises(ValueError):
        cross.compare([],[])


def test_separate_digests_date_and_worker_selector(monkeypatch):
    from creeperman import source_execution
    from test_d140_philweb_directory import example,ISSUE,TITLE
    import hashlib,json
    body=example()
    def pin(b):
        return dict(bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
    task=dict(schema=source_execution.SCHEMA,source_url=ISSUE,source_id="pwa",
              origin_family="philweb",format="html",contract="directory-philweb-v1")
    primary=body+b"<!-- theme -->"
    _,stream=source_execution.parse_bytes(dict(task,input=pin(primary)),primary)
    rows=list(map(json.loads,stream.splitlines()))
    task.update(input=pin(primary),provider="p",task_id="t")
    manifest=dict(task_id="t",binding=dict(input=pin(primary)),attempt_id="worker",batch_id="b")
    paid=dict(pin(body),provider="p",url=ISSUE,attempt_id="paid")
    other=dict(pin(b"calendar"),provider="p",url=phil.BASE+"page/4/",attempt_id="calendar")
    link=dict(url=ISSUE,title=TITLE,published="1999-11-17")
    monkeypatch.setattr(cross.site_awards,"parse",lambda *a:([],[link]))
    args=(task,rows,manifest,body,paid,(b"calendar",other))
    entries,proof=cross.join(*args)
    assert proof["sha256"]==pin(primary)["sha256"]!=paid["sha256"]
    w=entries[0]["witness"]
    assert w["date_witness"]["input_sha256"]==paid["sha256"]
    assert w["input_sha256"]==proof["sha256"]
    from creeperman.d140 import proposal_overlap
    assert proposal_overlap._entry(entries[0])[2]==(1999,"www.example.org")
    link["published"]="1998-11-17"
    with pytest.raises(ValueError):
        cross.join(*args)
    link["published"]="1999-11-17"
    paid["attempt_id"]="worker"
    with pytest.raises(ValueError):
        cross.join(*args)
    paid["attempt_id"]="paid"
    paid["sha256"]=proof["sha256"]
    with pytest.raises(ValueError):
        cross.join(*args)
