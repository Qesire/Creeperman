"""Local admission, delayed accounting and durable report recovery."""
import pytest

from creeperman.d140 import request_clock
from creeperman.d140.common import database
from test_d140_outlets import configured, issue, refusal, release, sample


def test_late_local_refusal_keeps_original_exit_after_reassignment(tmp_path):
    f = configured(tmp_path, budget=20)
    assert issue(f,"peer","old")
    f.now += 61
    assert issue(f,"w","new")
    refusal(f,"old",429,30)
    with database(f.central.path) as db:
        assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] <= f.now
        assert db.execute("SELECT until FROM outlet_path WHERE exit='east'").fetchone()[0] == f.now+30
        assert db.execute("SELECT requests FROM outlet_path WHERE exit='east'").fetchone()[0] == 2
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 4
        assert [r[0] for r in db.execute("SELECT attempt FROM outlet_receipts")] == ["new"]
    release(f,"new",sample())
    assert not issue(f,"peer","east-again") and issue(f,"w","west-again")
    f.now += 30
    assert issue(f,"peer","east-ok")


def test_late_global_refusal_still_holds_all_exits(tmp_path):
    f = configured(tmp_path)
    assert issue(f,"peer","old")
    f.now += 61
    assert issue(f,"w","new")
    refusal(f,"old",403,30)
    release(f,"new",sample())
    assert not issue(f,"a","other")
    f.now += 30
    assert issue(f,"a","other")


def test_unreported_expiry_keeps_the_last_possible_request_floor(tmp_path):
    f = configured(tmp_path,requests=1,seconds=5)
    assert issue(f,"w","unreported")
    f.now += 61
    assert issue(f,"peer","replacement")
    assert not issue(f,"w","premature")
    f.now += 4
    assert issue(f,"w","resumed")


def test_shared_service_replaces_rate_only_after_new_success(tmp_path):
    f = configured(tmp_path,scope="service")
    for i, rate in enumerate((10,None,1)):
        assert issue(f,"w",str(i))
        body = sample()
        if rate:
            body["pace"]["rate"] = rate
        release(f,str(i),body)
        with database(f.central.path) as db:
            assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] == f.now+(rate or 10)
        f.now += 86400


def test_rate_update_does_not_erase_declared_floor(tmp_path):
    f = configured(tmp_path,requests=1,seconds=2)
    for i, gap in enumerate((10,1,1)):
        assert issue(f,"w",str(i))
        body = sample()
        body["pace"]["rate"] = gap
        release(f,str(i),body)
        with database(f.central.path) as db:
            assert db.execute("SELECT rate FROM outlet_path WHERE exit='west'").fetchone()[0] == gap
        f.now += 86400
    assert issue(f,"w","next")[1]["outlet"]["spacing"] == 2
    clock = request_clock.Clock(lambda: f.now)
    clock.observe(rate=10,robots=3,retry=30)
    clock.observe(rate=1)
    assert clock.floor == 3 and clock.until == f.now + 30
    group = request_clock.shared(dict(provider="limited",outlet=dict(exit="test",spacing=5,hold=0)))
    group.observe(rate=1)
    assert group.floor == 5


def test_address_floor_serializes_only_that_exit_across_hub_connections(tmp_path):
    f = configured(tmp_path,requests=1,seconds=3)
    with database(f.central.path) as db:
        db.execute("UPDATE outlet_path SET width=4")
    assert issue(f,"w","first")
    assert not issue(f,"w","other-process")
    assert issue(f,"peer","east")
    release(f,"first",sample())
    next_grant = issue(f,"w","other-process")[1]
    assert next_grant["outlet"] == dict(exit="west",spacing=3,hold=3)


def test_directory_limit_revision_preserves_charges_hold_and_prior_policy(tmp_path):
    from test_d140_directory_registry import approve, entry, pair
    from creeperman.d140.common import decode
    node, hub, ctrl = pair(tmp_path)
    path = tmp_path / "registry.json"
    service = entry()
    approve(path, peer=service)
    hub.directory_registry.refresh(hub)
    with database(hub.path) as db:
        db.execute("UPDATE providers SET requests=11,bytes=303,next_epoch=123 WHERE provider='peer'")
    service["policy"].update(requests=7,interval_s=5)
    approve(path, peer=service)
    ctrl.directory_registry.refresh(ctrl)
    with database(hub.path) as db:
        hub.directory_registry.sync(db, hub)
        assert tuple(db.execute("""SELECT requests,bytes,next_epoch,interval FROM providers
                                 WHERE provider='peer'""").fetchone()) == (11,303,123,5)
        assert decode(db.execute("SELECT entry FROM directory_policy_history").fetchone()[0]) == entry()
        assert hub.providers["peer"]["requests"] == 7
    assert node.frontier().providers["peer"] == service["policy"]
    service["policy"].update(requests=None,interval_s=1)
    approve(path,peer=service)
    ctrl.directory_registry.refresh(ctrl)
    service["policy"]["window_seconds"] *= 2
    approve(path,peer=service)
    with pytest.raises(ValueError, match="reconcile"):
        ctrl.directory_registry.refresh(ctrl)
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM directory_policy_history").fetchone()[0] == 2
        assert tuple(db.execute("""SELECT requests,bytes,next_epoch,interval FROM providers
                                 WHERE provider='peer'""").fetchone()) == (11,303,123,1)


def test_one_authentic_failed_deposit_only_blocks_its_service(tmp_path, monkeypatch):
    from creeperman.d140 import direct
    from creeperman.d140.frontier import Frontier
    from d140_support import cdx, MIB
    from relevance_fixtures import target_task
    from test_d140_intake_overlap import cohort, deposit
    f, intake, inbox, items = cohort(tmp_path,n=1)
    deposit(intake,items[0])
    cfg = dict(reserve_bytes=0,parallel=["provider"],claimants=["w"])
    services = {**f.central.providers,"another":dict(f.policy,hosts=["also.example.org"])}
    hub = Frontier(f.central.path.parent, workers=f.central.workers, consumer_id="pc",data_kind=f.central.kind,
                   providers=services,publisher=cfg)
    intake = direct.Intake(hub,intake.root,nodes=["w"],reserve=0)
    second = f.source(cdx("other.net"),"second")
    second["source_url"] = "https://also.example.org/another.cdxj"
    second.pop("source_semantics")
    key = hub.enqueue(target_task(second),provider="another",contract="fixture",transport="retained",
                      requests_max=0,bytes_max=0,output_max_bytes=MIB)["task_id"]
    def fail(*args, **kw):
        raise OSError("local registration busy")
    with monkeypatch.context() as patch:
        patch.setattr(hub,"report_batch",fail)
        assert intake.before_claim("w") == 0
        held, = intake.blocked()
        assert held["provider"] == "provider" and held["pending"] == 1 and held["staged_bytes"] > 0
        assert [x["task_id"] for x in hub.claim_batch("w", f.claim())["tasks"]] == [key]
        assert intake.before_claim("w") == 0
        assert intake.blocked() == [held]
    restarted = direct.Intake(hub,intake.root,nodes=["w"],reserve=0)
    assert restarted.before_claim("w") == 1 and not restarted.blocked()
    assert direct.absorb(hub,intake.root,inbox)["acked"] == 1
    empty = f.claim()
    assert not hub.claim_batch("w",empty)["tasks"]
    before = restarted.retention()
    assert before["empty_claims"]["response_bytes"] and before["claim_samples"]["empty"]
    assert not hub.claim_batch("w",empty)["tasks"] and restarted.retention() == before


def _second_process(path, now, result):
    from creeperman.d140 import outlets
    with database(path,write=True) as db:
        result.put((outlets.reserve(db,"provider","w","child",now,now+60),
                    outlets.room(db,"peer",now)["provider"]))


def test_same_exit_across_processes_inherits_quiet_time(tmp_path):
    import multiprocessing
    ctx = multiprocessing.get_context("spawn")
    f = configured(tmp_path,requests=1,seconds=3)
    with database(f.central.path) as db:
        db.execute("UPDATE outlet_path SET width=4")
    assert issue(f,"w","first")
    def second():
        result = ctx.Queue()
        proc = ctx.Process(target=_second_process,args=(f.central.path,f.now,result))
        proc.start()
        proc.join(30)
        assert proc.exitcode == 0
        return result.get(timeout=2)
    assert second() == (False,1)
    release(f,"first",sample())
    assert second() == (dict(exit="west",spacing=3,hold=3),1)
