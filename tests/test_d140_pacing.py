import io

import pytest

from d140_support import Fleet, SAMPLE, KIND, responses
from d140_document_support import Documents, source
from creeperman.d140 import pacing, gate
from creeperman.d140.acquire import Acquisition, Stop
from creeperman.d140.cli import _delay
from creeperman.d140.common import database, MIB
from creeperman.d140.frontier import Frontier


def setup(root, *, cls=Fleet, requests=None, size=None, floor=0, initial=1):
    f = cls(root)
    f.policy = {"hosts": ["archive.example.org"], "interval_s": floor,
                "requests": requests, "bytes": size, "window_seconds": 3600, "adaptive": {"initial_s": initial}}
    f.central = Frontier(root/"adaptive", workers=f.central.workers, consumer_id="pc", data_kind=KIND,
                         providers={"provider": f.policy}, clock=f.clock, lease_seconds=60)
    return f


def read(f):
    with database(f.central.path) as db:
        return dict(db.execute("SELECT * FROM providers JOIN provider_feedback USING(provider)").fetchone())


def sample(latency=.4, **extra):
    return dict(requests=2, bytes=len(SAMPLE), unknown=False, last_status=200, elapsed_ms=1234,
                pace=dict(seconds=latency, count=1, complete=True), **extra)


def turn(f, cost):
    with database(f.central.path, write=True) as db:
        row = dict(provider="provider", requests_max=2, bytes_max=MIB, reuse=None,
                   attempt_id=str(f.now))
        window, grant = f.central._reserve(db, row, f.now, row["attempt_id"])
        gate.reconcile(db, dict(window=window, **row), cost, f.now, "provider")
        return grant


def test_adaptation_and_persistence(tmp_path):
    f = setup(tmp_path)
    assert turn(f, sample())["feedback"]["delay"] == 1
    assert read(f)["delay"] == .7
    f.now += 2
    turn(f, sample(2))
    assert read(f)["delay"] == 1.35
    f.now += 2
    limited = sample(retry_after_s=90)
    limited["last_status"] = 429
    turn(f, limited)
    p = read(f)
    assert p["failures"] == 1 and p["next_epoch"] == f.now+90 and p["delay"] > 1.35
    f.now += 89
    f.enqueue(online=True)
    assert not f.central.claim_batch("w", f.claim())["tasks"]
    f.now += 2
    turn(f, sample(.1))
    assert read(f)["delay"] < p["delay"] and not read(f)["failures"]
    before = read(f)
    Frontier(tmp_path/"adaptive", workers=f.central.workers, consumer_id="pc", data_kind=KIND,
             providers={"provider": f.policy}, clock=f.clock, lease_seconds=60)
    assert before == read(f)


def test_real_rate_signal_can_relax_without_losing_operator_floor(tmp_path):
    f = setup(tmp_path, floor=1)
    cost = sample()
    cost["pace"].update(rate=5, robots=2)
    turn(f, cost)
    assert read(f)["next_epoch"] == f.now+5
    f.now += 6
    turn(f, sample())
    assert read(f)["next_epoch"] == f.now+5
    f.now += 6
    cost["pace"].update(rate=.5, robots=0)
    turn(f, cost)
    assert read(f)["next_epoch"] == f.now+1


def test_unknown_charge_and_explicit_limits(tmp_path):
    f = setup(tmp_path, requests=2, size=MIB)
    cost = sample()
    cost.update(unknown=True)
    turn(f, cost)
    state = read(f)
    assert (state["requests"],state["bytes"],state["busy_until"]) == (2,MIB,f.now+60)
    f.now += 70
    f.enqueue(online=True)
    assert not f.central.claim_batch("w", f.claim())["tasks"]
    f.now += 3600
    assert f.central.claim_batch("w", f.claim())["tasks"]


def test_null_quotas_need_explicit_opt_in():
    with pytest.raises(ValueError):
        pacing.ceiling({"requests":None},"requests")
    with pytest.raises(ValueError):
        pacing.ceiling({"requests":0,"adaptive":{"initial_s":1}},"requests")


def test_early_network_handoff_no_double_refund(tmp_path):
    f = setup(tmp_path)
    f.enqueue(online=True)
    f.enqueue(online=True, name="next",raw=SAMPLE+b"\n")
    lease, = f.central.claim_batch("w",f.claim())["tasks"]
    c = sample()
    renew = dict(attempt_id=lease["attempt_id"], grant_id=lease["grant"]["grant_id"],
                 task_id=lease["task_id"], stage="verify", progress=1, network_done=pacing.network_cost(c))
    assert not f.central.claim_batch("peer",f.claim("peer"))["tasks"]
    f.now += 2
    assert f.central.claim_batch("w", f.claim(limit=0,renew=renew))["renewal"]["active"]
    state = read(f)
    assert state["busy_until"] == 0 and state["bytes"] == MIB
    assert not f.central.claim_batch("peer",f.claim("peer"))["tasks"]
    f.now += 2
    other, = f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    before = read(f)
    assert other["task_id"] != lease["task_id"]
    with database(f.central.path,write=True) as db:
        row = db.execute("SELECT * FROM attempts WHERE attempt_id=?",(lease["attempt_id"],)).fetchone()
        gate.reconcile(db,row,c,f.now,"provider")
    after = read(f)
    assert after["active"] == other["attempt_id"] and after["busy_until"] == before["busy_until"]
    assert after["bytes"] == MIB+len(SAMPLE) and after["observations"] == 1
    with pytest.raises(ValueError,match="network changed"), database(f.central.path,write=True) as db:
        gate.reconcile(db,row,dict(c,bytes=1),f.now,"provider")


def test_contract_rotation_only_for_eligible_tasks(tmp_path):
    f = setup(tmp_path,cls=Documents,initial=.001)
    for k in range(3):
        raw = ("https://www.site" + str(k) + ".com/").encode()
        task = source("text", raw,source_id="fixture:doc"+str(k),
                      source_url=f"https://archive.example.org/{k}.txt")
        f.submit(task,contract="short" if k==2 else "primary",priority=1 if k==2 else 10)
    with database(f.central.path)as db:
        chosen = dict(db.execute("SELECT task_id,json_extract(description,'$.contract') FROM tasks"))
    for k, expected in [(0,"primary"),(2,"short"),(1,"primary")]:
        outcome = f.collect(("https://www.site"+str(k)+".com/").encode())
        assert outcome["state"]=="complete", outcome
        assert chosen[outcome["task_id"]]==expected
        f.now+=2


def test_forecast_does_not_override_capacity(tmp_path):
    f = setup(tmp_path)
    turn(f,sample())
    f.enqueue(online=True)
    result=f.central.claim_batch("w",f.claim())
    assert not result["tasks"] and result["retry_reason"]=="provider_forecast"
    wait=result["retry_after_s"]
    assert wait == pytest.approx(.7)
    assert _delay("work",dict(state="waiting",reason="provider_forecast",retry_after_s=wait))>=wait
    body=f.claim()
    body["available_scratch_bytes"]=0
    assert not f.central.claim_batch("w",body).get("retry_reason")


def test_clock_observes_body_success_only_and_preserves_retry(tmp_path):
    f = setup(tmp_path)
    f.enqueue(online=True)
    grant = f.central.claim_batch("w",f.claim())["tasks"][0]["grant"]
    cost = {"requests":0,"bytes":0,"unknown":False}
    def sleep(dt):
        f.now += dt
    start=f.now
    tx=Acquisition({"grant":grant},cost,lambda c:None, agent="test",timeout=1,clock=f.clock,sleep=sleep,
                   opener=responses((200,{"x-rate-limit-limit":"1","x-rate-limit-interval":"3s"},b"a"),
                                    (429,{"Retry-After":"150"},b"")))
    tx.get(grant["source_url"],io.BytesIO(),1)
    with pytest.raises(Stop):
        tx.get(grant["source_url"],io.BytesIO(),1)
    assert f.now>=start+3 and cost["pace"]["count"]==1 and cost["retry_after_s"]==150


def test_partial_body_after_good_robots_does_not_speed_up(tmp_path):
    f = setup(tmp_path)
    c = sample(.03)
    c["pace"]["complete"] = False
    turn(f,c)
    assert read(f)["delay"] == 1


def test_worker_releases_during_slow_verification(tmp_path,monkeypatch):
    from creeperman.d140 import worker
    f=setup(tmp_path, initial=.01)
    f.enqueue(online=True)
    f.enqueue(online=True,name="other",raw=SAMPLE+b"\n")
    original=worker._verify
    def verify(path,lease,progress):
        progress("verify",1)
        f.now+=1
        progress("verify",2)
        assert read(f)["busy_until"]==0
        f.now+=2
        other,=f.central.claim_batch("peer",f.claim("peer"))["tasks"]
        assert other["task_id"]!=lease["task_id"]
        return original(path,lease,progress)
    monkeypatch.setattr(worker,"_verify",verify)
    event=f.restart(opener=responses((404,{},b""),(200,{},SAMPLE))).tick()
    assert event["state"]=="complete"
    assert read(f)["busy_until"]>f.now and read(f)["observations"]==1
    assert read(f)["bytes"]==MIB+len(SAMPLE)
