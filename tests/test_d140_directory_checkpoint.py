"""Rewards and publication/export snapshots must share one identity."""
import pytest
from creeperman.d140 import directory_engine as engine,directory_checkpoint as check
from creeperman.d140.common import save


@pytest.fixture
def publication(tmp_path,monkeypatch):
    monkeypatch.setattr(check,"AUTHORITY",tmp_path)
    data=dict(credit_trace=[dict(batch="a",weight="1")],excluded_published=[],
              baseline=101,program="p",knowledge_sha256="k",hours=[dict(closed=False)],
              unattended_by_format={"bookmarks":dict(net_eed="1")},
              per_search={"1":dict(unattended_net_eed="1",new_domains=7)})
    save(tmp_path/"current-reviewed.json",dict(sha256="q"))
    save(tmp_path/"fresh.json",data)
    return tmp_path,data


def seal(path,data):
    save(path/"growth-checkpoint.json",dict(schema="d141.growth-checkpoint.v1",ledger_sha256="q",
         basis=check.basis(data),export=dict(verified=len(data["credit_trace"])),hours=data["hours"]))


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
