import sqlite3
from types import SimpleNamespace

from creeperman.d140 import carriers, portfolio_runtime as live, portfolio
from creeperman.d140.common import fingerprint, wire


def test_durable_dispatch_only_existing_and_verified(tmp_path, monkeypatch):
    front = SimpleNamespace(path=tmp_path/"frontier.sqlite")
    hist = sqlite3.connect(":memory:")
    hist.execute("CREATE TABLE source_jobs(id TEXT PRIMARY KEY, task, state)")
    checksum = fingerprint("verified-index")
    q = sqlite3.connect(front.path)
    q.executescript("CREATE TABLE tasks(state,description); CREATE TABLE identity(name primary key,value);"
                    + carriers.DDL)
    q.execute("INSERT INTO identity VALUES('legacy-queue',?)", (checksum,))
    seen = {}

    def add(name, *, state="pending", source_state="queued"):
        job = fingerprint(name)
        kind = "archive-zip" if name.endswith(".zip") else "iso9660"
        url = "https://archive.org/download/"+name
        t = dict(source_url=url, format=kind, expected_bytes=19034523, candidate_id=fingerprint(url))
        hist.execute("INSERT INTO source_jobs VALUES(?,?,?)", (job, wire(t), source_state))
        q.execute("INSERT INTO carrier_scan(job,kind,available,priority,state)VALUES(?,?,0,16,?)", (job, kind, state))
        seen[job] = t
        return job
    a, b, c = add("aol-your-webpage/directory.iso"), add("apc410/apc410.iso"), add("yellow-pages/01.zip")
    d = add("angelfire/broken.iso")
    add("freenet/test.iso", state="reserved")
    add("compuserve/retired.iso", source_state="done")
    add("unknown/other.zip")
    q.commit()

    def check(queue, source, job):
        if job == d:
            raise ValueError("candidate_changed")
        return seen[job], None

    monkeypatch.setattr(carriers, "current", check)
    args = front, hist, None, checksum
    assert not live.refresh(*args)
    preview = live.update(*args, mode="preview", now=1)
    assert preview["candidates"] == {"A1": 1, "A2": 1, "A4": 1}
    assert not q.execute("SELECT 1 FROM sqlite_master WHERE name='discovery_portfolio'").fetchone()
    res = live.update(*args, mode="activate", now=2)
    assert res["assigned"] == 3 and res["digest"] == preview["digest"]
    assert set(res["directions"]) == set(portfolio.DIRECTIONS)
    assert res["directions"]["B2"]["status"] == "waiting" and res["directions"]["C"]["trial"] == "T7"
    assert {r[0] for r in q.execute("SELECT job FROM carrier_scan WHERE priority>16")} == {a, b, c}
    assert not live.refresh(*args)["assigned"]
    cost = wire(dict(requests=2, bytes=108, elapsed_ms=21, unknown=False))
    q.execute("UPDATE carrier_scan SET state='mapped',attempt_id='done',cost=? WHERE job=?", (cost, a))
    q.execute("UPDATE carrier_scan SET state='reserved' WHERE job=?", (b,))
    q.commit()
    assert live.refresh(*args)["costs"] == 1 and live.refresh(*args)["costs"] == 0
    assert q.execute("SELECT count(1),sum(requests),sum(net) FROM portfolio_receipt").fetchone() == (1, 2, 0)
    assert live.update(*args, mode="withdraw", now=3)["withdrawn"] == 1
    assert q.execute("SELECT priority FROM carrier_scan WHERE job=?", (c,)).fetchone() == (16,)
    assert not live.refresh(*args)
    assert live.update(*args, mode="activate", resuming=True)["skipped"] == "withdrawn"
    assert live.update(*args, mode="preview", now=4)["candidates"] == {"A4": 1}
    assert live.update(*args, mode="activate", now=5)["assigned"] == 1
    assert not live.refresh(*args)["assigned"]
    assert q.execute("SELECT job,generation,restored FROM portfolio_dispatch_history").fetchall() == [(c, 1, 3)]
    assert q.execute("SELECT count(1),sum(requests),sum(net) FROM portfolio_receipt").fetchone() == (1, 2, 0)
    q.close()
    hist.close()
