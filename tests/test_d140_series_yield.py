"""Read-only projection of legacy position decisions over D140 review receipts."""
import pytest

from creeperman.d140 import periodical, series_yield as fy
from creeperman.d140.common import database, decode, save, sha, wire
from test_d140_year_queue import planned


def sample(name, edition, units=1300, urls=1, value=700, ok=True):
    return dict(edition=edition,series=name,year=2001,units=units,urls=urls,url_units=value,
                terminal=1 if ok else -1,seconds=1.5,reported=500+edition)


def test_repeated_independent_literal_bonus_stock_and_year_gap():
    values = [sample("one",i) for i in (6,5,4)] + [sample("two",j) for j in (3,2,1)]
    values += [sample("bare",k,urls=0,value=0) for k in (9,8,7)]
    result = fy._sample(values,{},{"one":{"1999":9}},{"one":50},1000)
    assert result["sample"]==9 and result["series"]==3 and result["successes"]==9
    assert result["hints"]==[["two",[2000,1999,1998,1997,1996,2001],0],
                             ["one",[2000,1998,1997,1996,2001,1999],50]]
    assert result["data"]["one"]==dict(success=3,attempts=3,urls=3,url_units=2100,seconds=4.5)
    assert periodical.generator().valid_hints(result["hints"])==result["hints"]


def test_zero_returns_and_failures_retained_but_stale_does_not_refresh():
    rows = [sample("bad",i) for i in (4,3,2)] + [sample("bad",1,0,0,0)]
    rows += [sample("bad",j,0,0,0,False)for j in range(5,10)]
    result = fy._sample(rows,{}, {},{},1000)
    assert not result["hints"] and result["data"]["bad"]["attempts"]==9
    assert result["data"]["bad"]["success"]==4 and result["data"]["bad"]["urls"]==3
    assert not fy._sample(rows,{}, {},{},90001)["sample"]


def make(tmp_path):
    cfg,inbox,q,_ = planned(tmp_path)
    f = tmp_path/"cloud/frontier/frontier.sqlite"
    folder = tmp_path/"feedback"
    path = folder/"series.sqlite"
    folder.mkdir()
    source = folder/"source.json"
    save(source,dict(schema="d140.windows.series.v1", data_kind=q.kind,
                     history={},years={"one":{"1999":10000}},cursor=10000,prior=5000))
    pin=sha(source)
    size=source.stat().st_size
    source.rename(folder/f"series-{pin}.json")
    owner = q.authority["id"]
    save(folder/"series-input.json",dict(authority=owner,data_kind=q.kind,sha256=pin,size=size))
    with database(f) as db:
        now = db.execute("select max(reported)from attempts").fetchone()[0]+5
    return (path,inbox.root,q.path,f,inbox.limits,owner,q.kind,folder),now


def test_real_delivery_feedback_and_unchanged_authority(tmp_path):
    args, now = make(tmp_path)
    output=args[-1]/"periodical-live.json"
    pointer=args[1]/"authority/current-reviewed.json"
    original=sha(pointer)
    for _ in range(2):
        first=fy.refresh(*args, now=now)
        assert first["state"]=="published" and first["successes"]==1 and first["sample"]==1
        recent=decode(output.read_bytes())
        assert recent["annual"]=={} and not recent["hints"]
        with database(args[2]) as q:
            n=q.execute("""select count(*) from issue_points p join targets t using(hostname,year)
                        join origins o on t.id=o.target and o.batch=p.batch and o.line=p.line
                        and o.version=p.version where o.literal=1 and p.role='literal_web_address'""").fetchone()[0]
        assert sum(v["urls"]for v in recent["data"].values())==n
    assert original==sha(pointer)
    with database(args[1]/"inbox.sqlite",write=True) as db:
        db.execute("update reviews set result=?",(b"{}",))
    with pytest.raises(ValueError,match="different projection"):
        fy.refresh(*args,now=now)


def test_tampered_claim_is_not_a_success(tmp_path):
    args,now=make(tmp_path)
    with database(args[3],write=True) as front:
        front.execute("UPDATE batches SET receipt=?",(wire({"tampered":True}),))
    with pytest.raises(ValueError,match="unmatched"):
        fy.refresh(*args,now=now)
    assert not (args[-1]/"periodical-live.json").exists()
