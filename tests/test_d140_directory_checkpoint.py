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
