"""Live node admission, origin pressure and local per-request spacing."""
from concurrent.futures import ThreadPoolExecutor

import pytest

from creeperman.d140 import outlets as ot, request_clock
from creeperman.d140.common import database, MIB, wire
from d140_support import Fleet
from test_d140_publication import enabled, release, sample


def configured(path, *, scope="address", nodes=None, budget=None, **rules):
    f=enabled(Fleet(path),requests=budget)
    ids=nodes or {"w":("west","gcp","w1"),"peer":("east","gcp","e1"),
                  "a":("uk","azure","lon"),"peer2":("west2","gcp","w1")}
    cfg=dict(schema="d140.outlets.v1",nodes={k:dict(exit=x,cloud=c,region=r)
             for k,(x,c,r) in ids.items()},sources={"provider":dict(scope=scope,**rules)})
    f.central.path.with_name("outlets.json").write_bytes(wire(cfg))
    return enabled(f,requests=budget)


def issue(f, node, name=None, db=None):
    if db is None:
        with database(f.central.path,write=True) as connection:
            return issue(f,node,name,connection)
    return f.central._reserve(db,dict(provider="provider",requests_max=2,bytes_max=MIB,reuse=None),
                              f.now,name or node,node=node)


def unavailable(f,node):
    with database(f.central.path) as db:
        return "provider" in ot.holds(db,node,f.now)


def refusal(f, node, status=429, delay=16):
    body=sample(retry_after_s=delay)
    body.update(last_status=status)
    release(f,node,body)


def test_independent_clock_shared_account_and_server_holds(tmp_path):
    f=configured(tmp_path,requests=250,seconds=60)
    assert issue(f,"w")[1]["outlet"] == dict(exit="west",spacing=.24,hold=0)
    assert issue(f,"peer")
    refusal(f,"w")
    assert issue(f,"w","retry") is None and unavailable(f,"w")
    release(f,"peer",sample())
    assert issue(f,"peer","again") and not unavailable(f,"a")
    assert not issue(f,"unregistered")
    f.now+=16
    assert issue(f,"w","retry")
    refusal(f,"retry",403)
    assert not issue(f,"a")
    f.now+=16
    assert issue(f,"a")


def test_one_shared_account_one_clock_even_on_success(tmp_path):
    f=configured(tmp_path,scope="account",requests=1,seconds=2)
    assert issue(f,"w") and not issue(f,"a")
    release(f,"w",sample())
    assert not issue(f,"a")
    f.now+=2
    assert issue(f,"peer")
    refusal(f,"peer")
    assert not issue(f,"a")


def test_distinct_cloud_episodes_only(tmp_path):
    f=configured(tmp_path,incident_s=120,quiet_s=90)
    for i in range(2):
        for node in ("w","peer"):
            assert issue(f,node)
            refusal(f,node,503,1)
        f.now+=2
    assert issue(f,"a")
    refusal(f,"a",503,1)
    f.now+=2
    assert issue(f,"peer2")
    assert issue(f,"a")
    refusal(f,"a",429,1)
    f.now+=2
    assert not issue(f,"w")
    f.now+=90
    assert issue(f,"w")


def test_machine_limits_are_not_task_counts(tmp_path):
    f=configured(tmp_path,max_inflight_global=3,max_per_cloud=2,max_per_region=1)
    assert issue(f,"w")
    release(f,"w",sample())
    assert issue(f,"w","w1") and issue(f,"w","w2")
    assert not issue(f,"peer2")
    assert issue(f,"peer") and issue(f,"a")
    assert not issue(f,"w","w3")
    release(f,"w1",sample())
    assert not issue(f,"peer2")
    release(f,"w2",sample())
    assert issue(f,"peer2")


def test_natted_nodes_and_lost_grants(tmp_path):
    f=configured(tmp_path,nodes={"w":("home","local","here"),"peer":("home","local","here")})
    assert issue(f,"w")
    body=sample()
    body.update(unknown=True)
    release(f,"w",body)
    assert not issue(f,"peer")
    f.now+=61
    assert issue(f,"peer")


def test_shared_absolute_budget_stays_bounded(tmp_path):
    f=configured(tmp_path,budget=3)
    assert issue(f,"w")
    assert not issue(f,"peer")
    body=sample()
    body.update(requests=1)
    release(f,"w",body)
    assert issue(f,"peer")


def test_clock_shared_across_threads_and_retry_not_a_repeated_sleep():
    def make(exit):
        return request_clock.shared(dict(provider="p",outlet=dict(exit=exit,spacing=.24,hold=0)))
    with ThreadPoolExecutor(16) as pool:
        indexes=list(pool.map(make,["west"]*32))
    assert len(set(indexes))==1 and make("east") not in indexes
    fake=[0.]
    def sleep(dt): fake[0]+=dt
    c=request_clock.Clock(lambda:fake[0])
    assert c.take(.24,lambda:1,sleep)
    assert c.take(.24,lambda:1,sleep)
    assert fake[0]==.24
    c.observe(retry=7)
    assert not c.take(.24,lambda:2,sleep)
    assert fake[0]==.24
    assert c.take(.24,lambda:10,sleep)
    assert fake[0]==7.24
    assert c.take(.24,lambda:1,sleep)
    assert fake[0]==pytest.approx(7.48)


def test_declared_robots_delay_not_downgraded(tmp_path):
    f=configured(tmp_path)
    assert issue(f,"peer")
    body=sample()
    body["pace"]["robots"]=5
    release(f,"peer",body)
    assert not issue(f,"w")
    f.now+=5
    assert issue(f,"w")
    assert not issue(f,"peer")
