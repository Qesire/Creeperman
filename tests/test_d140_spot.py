"""A fake provider and immutable billing export; no cloud calls."""
import pytest

from creeperman.d140 import spot
from creeperman.d140.common import database

STAMP = "2026-03-01T00:"
KEYS = dict(project="project01",zone="west-a",instance="sample",instance_id="2026",disk="collect",
            disk_id="1234",node_id="sample-node",data_kind="synthetic_fixture")


def configuration():
    return dict(KEYS, desired="running", allow_restart=True, valid_until=300,
                currency="USD", limit_micros=1000, release_sha256="f"*64,
                retry_seconds=15, approved_by="operator", reservation_micros=dict.fromkeys(spot.COSTS,20))


def bill():
    return dict(target=KEYS, currency="USD", through=70, valid_until=290, evidence_sha256="e"*64,
                actual_micros=dict.fromkeys(spot.COSTS,100))


def inventory():
    path = "https://www.googleapis.com/compute/v1/projects/project01/zones/west-a/"
    disk = dict(id="1234",selfLink=path+"disks/collect",status="READY")
    attach = dict(source=disk["selfLink"],mode="READ_WRITE",autoDelete=False,type="PERSISTENT")
    machine = dict(id="2026",status="TERMINATED",selfLink=path+"instances/sample",disks=[attach],
                   scheduling=dict(provisioningModel="SPOT",instanceTerminationAction="STOP"),
                   lastStartTimestamp=STAMP+"00:00Z",lastStopTimestamp=STAMP+"14:54Z")
    op = dict(name="preempted-1",targetId="2026",targetLink=machine["selfLink"],
              operationType=spot.PREEMPT,status="DONE",insertTime=STAMP+"14:50Z",endTime=STAMP+"14:56Z")
    return machine,disk,op


class Provider:
    def __init__(self):
        self.machine,self.disk,self.op = inventory()
        self.operations = [self.op]
        self.calls = 0
        self.now = 90
        self.interrupt = False

    def inspect(self):
        return spot.observe(KEYS,self.machine,self.disk,self.operations)

    def start(self):
        self.calls += 1
        if self.interrupt:
            raise TimeoutError
        return f"start-{self.calls}"

    def run(self, root, *, execute=True, meter=None, verify=lambda:True, **kwargs):
        return spot.reconcile(root,{**configuration(),**kwargs},meter or bill(),self,
                              execute=execute,clock=lambda:self.now,verify=verify)


@pytest.mark.parametrize("field,value",[("id","123"),("selfLink","other")])
def test_reject_replacement(tmp_path,field,value):
    for name in ("disk","machine"):
        cloud=Provider()
        getattr(cloud,name)[field]=value
        with pytest.raises(ValueError):
            cloud.run(tmp_path)
        assert not cloud.calls


def test_spot_stop_only(tmp_path):
    cloud=Provider()
    cloud.machine["scheduling"]["instanceTerminationAction"]="DELETE"
    with pytest.raises(ValueError):
        cloud.run(tmp_path)
    cloud.machine["scheduling"].pop("instanceTerminationAction")
    cloud.machine["disks"][0]["type"]="SCRATCH"
    with pytest.raises(ValueError):
        cloud.run(tmp_path)
    assert cloud.calls==0


def test_refuse_manual_stop_unknown_and_old_events(tmp_path):
    cloud=Provider()
    cloud.operations.clear()
    assert cloud.run(tmp_path)["state"]=="unconfirmed_preemption"
    for changes in (dict(operationType="stop"),dict(targetId="bad"),dict(targetLink="elsewhere"),
                    dict(status="RUNNING"),dict(endTime=STAMP+"14:51Z"),dict(error={"errors":[]})):
        cloud.operations=[dict(cloud.op,**changes)]
        assert cloud.run(tmp_path)["state"]=="unconfirmed_preemption"
    cloud.operations=[cloud.op,dict(cloud.op,operationType="stop",insertTime=STAMP+"15:00Z")]
    assert cloud.run(tmp_path)["state"]=="unconfirmed_preemption" and not cloud.calls


def test_billing_intention_and_expiry(tmp_path):
    c=Provider()
    assert c.run(tmp_path,desired="stopped")["state"]=="operator_hold"
    assert c.run(tmp_path,allow_restart=False)["state"]=="operator_hold"
    assert c.run(tmp_path,valid_until=c.now)["state"]=="expired_approval"
    assert c.run(tmp_path,limit_micros=479)["state"]=="budget_hold"
    assert c.run(tmp_path,execute=False)["state"]=="eligible" and not c.calls
    for bad in [dict(currency="EUR"),dict(actual_micros={"compute":1}),
                dict(valid_until=89),dict(through=91),dict(through=69),dict(target={}),
                dict(evidence_sha256="0"*64),dict(through=72,actual_micros=dict.fromkeys(spot.COSTS,0))]:
        with pytest.raises(ValueError):
            c.run(tmp_path,meter={**bill(),**bad})
    with pytest.raises(ValueError):
        c.run(tmp_path,verify=lambda:False)
    c.machine["status"]="RUNNING"
    assert c.run(tmp_path)["state"]=="no_start" and not c.calls


def test_restart_only_once_retry_only_on_confirmed_capacity(tmp_path):
    c=Provider()
    assert c.run(tmp_path)["state"]=="submitted"
    assert c.run(tmp_path)["state"]=="awaiting_cloud_confirmation"
    failed=dict(c.op,name="start-1",operationType="start",insertTime=STAMP+"15:00Z",
                error={"errors":[{"code":"ZONE_RESOURCE_POOL_EXHAUSTED"}]})
    c.operations.append(failed)
    assert c.run(tmp_path)["state"]=="capacity_backoff"
    c.now=119
    assert c.run(tmp_path,desired="stopped")["state"]=="operator_hold"
    assert c.run(tmp_path,limit_micros=555)["state"]=="budget_hold"
    result=c.run(tmp_path)
    assert result["state"]=="submitted" and result["budget"]["unsettled_micros"]==80
    assert c.calls==2
    c.machine["status"]="RUNNING"
    assert c.run(tmp_path)["state"]=="no_start"
    with database(tmp_path/"spot.sqlite") as db:
        assert db.execute("SELECT count(*) FROM spot_meter").fetchone()[0]==1


def test_durable_unknown_no_repeat(tmp_path):
    c=Provider()
    c.interrupt=True
    with pytest.raises(TimeoutError):
        c.run(tmp_path)
    c.interrupt=False
    c.now+=80
    result=c.run(tmp_path, meter={**bill(),"through":100})
    assert result["state"]=="unknown_start" and result["budget"]["unsettled_micros"]==80 and c.calls==1
    with pytest.raises(ValueError):
        c.run(tmp_path, disk_id="5678")
    with pytest.raises(ValueError):
        spot.reconcile(tmp_path,configuration(),bill(),spot.GCloud(KEYS))
