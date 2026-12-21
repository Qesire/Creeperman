import sqlite3
from contextlib import closing

from creeperman.d140 import carriers, frontier
from creeperman.d140.common import decode, wire


def test_restart_does_not_refund_or_repeat_interrupted_scans():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(frontier.DDL + carriers.DDL)
        cost = wire({"requests": 5, "bytes": 5605, "unknown": True})
        db.execute("INSERT INTO carrier_scan VALUES('a','iso9660',0,1,'reserved','t',7,?,?,NULL)",
                   (wire({"expires_at": 99}), cost))
        db.execute("INSERT INTO carrier_scan(job,kind,state) VALUES('b','archive-zip','pending')")
        assert carriers.recover_interrupted(db, 10) == 1
        assert carriers.recover_interrupted(db, 11) == 0
        state, attempt, raw, result = db.execute(
            "SELECT state,attempt_id,cost,result FROM carrier_scan WHERE job='a'").fetchone()
        assert (state, attempt, raw) == ("unresolved", "t", cost)
        assert decode(result)["error"] == "interrupted_directory_scan"
        assert db.execute("SELECT state FROM carrier_scan WHERE job='b'").fetchone()[0] == "pending"
