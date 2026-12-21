"""The fast counts are a prefilter. Compare with authoritative per-row checks."""
from d140_support import Fleet, cdx
from test_d140_publication import enabled
from creeperman.d140 import dispatch, native, queue_shapes as groups, resources
from creeperman.d140.common import database, MIB


def verify(db):
    columns = groups._KEYS
    def tuples(statement):
        return sorted(tuple(r) for r in db.execute(statement))
    assert tuples("SELECT task,"+columns+" FROM ready_shape") == tuples(groups._SELECT)
    assert tuples("SELECT * FROM shape_counts") == tuples(groups._GROUP)


def test_transition_and_resource_binding(tmp_path):
    f = enabled(Fleet(tmp_path))
    one = f.enqueue()
    two = f.enqueue(cdx("two.org"), "two", online=True)
    with database(f.central.path, write=True) as db:
        verify(db)
        for change in (lambda: resources.reserve(db, one, 3*MIB), lambda: resources.reserve(db, one, 7*MIB),
                       lambda: db.execute("UPDATE tasks SET node='peer',scratch=0,output_max=1"),
                       lambda: db.execute("DELETE FROM working_sets WHERE task_id=?", (one,)),
                       lambda: db.execute("UPDATE tasks SET state='LEASED' WHERE task_id=?", (two,)),
                       lambda: db.execute("UPDATE tasks SET state='READY',node=NULL,priority=19"),
                       lambda: db.execute("UPDATE tasks SET state='BLOCKED'"),
                       lambda: db.execute("UPDATE tasks SET state='READY'")):
            change()
            verify(db)
        db.execute("DELETE FROM identity WHERE name='shape-counts-v1'")
        db.execute("DELETE FROM ready_shape")
        groups.initialize(db)
        verify(db)
        db.execute("SAVEPOINT dispose")
        db.execute("UPDATE tasks SET state='TERMINAL'")
        assert not db.execute("SELECT 1 FROM shape_counts").fetchone()
        db.execute("ROLLBACK TO dispose")
        verify(db)


def test_group_depth_matches_full_scan_with_owners_versions_and_unusual_costs(tmp_path, monkeypatch):
    f = enabled(Fleet(tmp_path))
    for i in range(6):
        f.enqueue(cdx(str(i)+".org"), str(i), output=(1+i%3)*MIB,
                  online=bool(i%2), node_id="peer" if i in (1, 2) else None)
    with database(f.central.path, write=True) as db:
        db.execute("INSERT INTO working_sets SELECT task_id,? FROM tasks WHERE node IS NULL", (2*MIB,))
        version = list(native.versions(["cdxj"]).values())
        workers = {"w": ["cdxj"], "peer": ["cdxj"]}
        rooms = {n: dict(versions=version, capacity=limit*MIB, scratch=10*MIB, volume=20*MIB,
                         memory=limit*MIB, fallback=MIB) for n, limit in zip(workers, (1,3))}
        args = (db, f.now, list(workers), 7, workers)
        def stock():
            return dispatch.depth(*args, rooms=rooms, published=(["cdxj"], "provider"))
        a = stock()
        with monkeypatch.context() as m:
            m.setattr(groups, "stock", lambda *a, **kw: None)
            assert stock() == a
        assert a[0]["peer"] > 0
        db.execute("UPDATE tasks SET not_before=? WHERE node IS NULL", (f.now+60,))
        assert stock()[0]["peer"] < a[0]["peer"]


def make_rows(db, count):
    cols = [r[1] for r in db.execute("PRAGMA table_info(tasks)") if r[1] != "task_id"]
    names = ",".join(cols)
    db.execute(f"""WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<?),
            first AS (SELECT * FROM tasks LIMIT 1) INSERT INTO tasks(task_id,{names})
            SELECT printf('%064x',i),{names} FROM first CROSS JOIN ids""", (count,))


def test_empty_claim_never_scans_thousands_of_oversize_tasks(tmp_path):
    f = enabled(Fleet(tmp_path))
    f.enqueue(online=True)
    with database(f.central.path, write=True) as db:
        make_rows(db, 3267)
        assert db.execute("SELECT n FROM shape_counts").fetchone()[0] == 3268
        def select(memory, publisher):
            return dispatch.candidates(db, f.now, "w", MIB, MIB, 4*MIB, None, publisher=publisher,
                                       versions=list(native.versions(["cdxj"]).values()), auxiliary=True,
                                       memory=memory, fallback=64*MIB)
        ticks = []
        db.set_progress_handler(lambda: ticks.append(1) or 0, 1000)
        try:
            assert not select(35*MIB, f.central.publisher)
            assert len(ticks) < 4
            fast = len(ticks)
            assert not select(35*MIB, None)
            assert len(ticks) > fast+20
        finally:
            db.set_progress_handler(None, 0)
        assert len(select(64*MIB, f.central.publisher)) == 1
        resources.reserve(db, "0"*63+"1", 10*MIB)
        pick, = select(35*MIB, f.central.publisher)
        assert pick["task_id"] == "0"*63+"1"
