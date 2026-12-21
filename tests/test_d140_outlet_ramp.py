"""Controller-local owners, saturated windows, control pressure and rolling switches."""
import pytest

from creeperman.d140 import outlets
from creeperman.d140.common import database
from test_d140_outlets import configured, issue, release, refusal, sample


def progress(f):
    with database(f.central.path) as db:
        return tuple(db.execute("SELECT width,credit FROM outlet_path WHERE exit='west'").fetchone())


def test_growth_requires_a_healthy_loaded_flight(tmp_path):
    f = configured(tmp_path)
    for total, expected in [(1,2), (2,3), (3,4), (4,6), (6,8), (8,10), (10,13)]:
        for n in range(total):
            assert issue(f, "w", str(n))
        assert not issue(f,"w","over")
        for n in range(total):
            release(f,str(n),sample())
        assert progress(f)==(expected,0)
    for n in range(26):
        assert issue(f,"w",str(n))
        release(f,str(n),sample())
    assert progress(f)==(13,0)
    assert issue(f,"w")
    refusal(f,"w",429,2)
    assert progress(f)==(6,0)
    assert issue(f,"peer")
    f.now+=2
    for n in range(6):
        assert issue(f,"w",str(n))
        release(f,str(n),sample())
    assert progress(f)==(6,0)


@pytest.mark.parametrize("key", ["robots","rate","late","serial","address"])
def test_explicit_clock_or_late_is_not_free_capacity(tmp_path,key):
    options = dict(requests=20,seconds=60) if key=="address" else dict(serial=key=="serial")
    f = configured(tmp_path,**options)
    assert issue(f,"w")
    body=sample()
    if key in ("robots","rate"):
        body["pace"][key]=2
    if key=="late":
        f.now+=70
    release(f,"w",body)
    assert progress(f)==(1,0)


def test_refusal_without_header_yields_service_pause(tmp_path):
    f=configured(tmp_path,quiet_s=45)
    assert issue(f,"w")
    refusal(f,"w",403,0)
    assert not issue(f,"peer")
    f.now+=45
    assert issue(f,"peer")


def test_local_controller_attempts_survive_reopen(tmp_path):
    f=configured(tmp_path,nodes={"seeder":("local","gcp","us")})
    with database(f.central.path,write=True) as db:
        db.execute("CREATE TABLE carrier_scan(attempt_id text,issued real)")
        db.execute("CREATE TABLE catalogue_copy_attempt(id text,issued real)")
        for kind in ("carrier_scan","catalogue_copy_attempt"):
            db.execute("INSERT INTO "+kind+" VALUES(?,?)",(kind,f.now))
            db.execute("INSERT INTO origin_grants VALUES(?,?,?)",(kind,"provider",f.now+42))
        db.execute("INSERT INTO origin_grants VALUES('unmatched','provider',?)",(f.now+44,))
        for _ in range(2):
            assert outlets.configure(db, f.central.path.with_name("outlets.json"),["provider"],["provider"])
            assert [tuple(x) for x in db.execute("select node,issued,deadline from outlet_owners")]==[("seeder",f.now,f.now+42)]*2
            assert not issue(f,"seeder","no",db)
        f.now+=43
        assert not issue(f,"seeder","no",db)
        f.now+=2
        assert issue(f,"seeder","yes",db)
