from creeperman.d140 import carriers, gate, native
from creeperman.d140.common import database, MIB, uid, wire
from test_d140_elastic_supply import authority


def announce(db, node, slot, caps=("text", "html"), at=10000):
    gate.observe(db, node, at, caps, versions=list(native.versions(caps).values()),
                 capacity=64*MIB, scratch=125*MIB, volume=1024*MIB, memory=160*MIB, slot=slot)


def add(db, state, due=0, fmt="text", node=None):
    desc = wire(dict(contract="member-range-v1", format=fmt, input={"bytes": 100}))
    db.execute("""INSERT INTO tasks(task_id,description,provider,state,enqueued,not_before,parser_version,node)
        VALUES(?,?,'ia',?,9900,?,?,?)""", (uid(), desc, state, due, native.version(fmt), node))


def test_deferred_members_do_not_monopolize_four_nodes(tmp_path):
    c = authority(tmp_path)
    c.publisher = {"reserve_bytes": 0, "dedicated": [], "claimants": None}
    with database(c.path, write=True, schema=carriers.DDL) as db:
        for i in range(4):
            announce(db, f"w{i}", 1)
            add(db, "DEFERRED", 10020, fmt="text")
            add(db, "LEASED", fmt="html")
        assert carriers.demand(c, db, 10000)[0] == 4
        assert carriers.demand(c, db, 10020)[0] == 0
        assert carriers.demand(c, db, 10019)[0] == 4
        assert db.execute("SELECT count(*) FROM tasks WHERE state='DEFERRED'").fetchone()[0] == 4


def test_active_group_specific_versions_no_phantom_readers(tmp_path):
    c = authority(tmp_path)
    c.publisher = {"reserve_bytes": 0, "dedicated": [], "claimants": None}
    with database(c.path, write=True, schema=carriers.DDL) as db:
        announce(db, "w0", 9, ("html",), at=9410)
        announce(db, "w0", 0, ("text",))
        announce(db, "w0", 1, ("html",))
        announce(db, "w0", 2, ("html",))
        announce(db, "w1", None, ("html",))
        announce(db, "w2", 1, ("text",))
        announce(db, "w2", 1, ("html",))
        add(db, "READY", fmt="text", node="w2")
        add(db, "READY", fmt="html", node="w1")
        add(db, "READY", fmt="html", node="w0")
        count, slots = carriers.demand(c, db, 10011)
        assert count == 3
        assert {n for n in slots} == {("w0", 0), ("w0", 2), ("w2", 1)}
        assert not carriers.allocate(slots, "text", 100, owner="w2")
        assert carriers.allocate(slots, "text", 100, owner="w0")
        assert not carriers.allocate(slots, "text", 100)
        assert carriers.allocate(slots, "html", 100)


def test_no_publish_over_disk_or_user_budget(tmp_path):
    c = authority(tmp_path, cap=8)
    with database(c.path, write=True, schema=carriers.DDL) as db:
        announce(db, "w1", 0)
        for _ in range(8):
            add(db, "DEFERRED", 12700)
        assert carriers.demand(c, db, 10000)[0] == 0
        c.publisher = {"reserve_bytes": 1 << 60, "dedicated": [], "claimants": None}
        assert carriers.demand(c, db, 10000)[0] == 0
