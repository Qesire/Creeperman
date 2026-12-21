import sqlite3
from types import SimpleNamespace

import pytest

from creeperman.d140 import carriers, portfolio as p
from creeperman.d140.common import fingerprint


def example():
    db = sqlite3.connect(":memory:")
    db.executescript("PRAGMA foreign_keys=ON; CREATE TABLE tasks(state,description);" + carriers.DDL + p.DDL)
    key = fingerprint("abc")
    db.execute("INSERT INTO carrier_scan(job,kind,available,priority,state)VALUES(?,'iso9660',0,16,'pending')", (key,))
    return db, key


@pytest.mark.parametrize(("path", "expected"), [
    ("AOL-Your-Webpage-Companion/YOURWEB.iso", "A1"),
    ("Demon-dispatches-cd-11/demon.iso", "A2"),
    ("apc410/APC4101.iso", "A2"),
    ("T/Komputer%20F%C3%B6r%20Alla.iso", "A5"),
    ("Edition/BestRatedEducationalInternetSites.iso", "A6"),
    ("TheHistoryOfTheTripod/game.iso", None), ("xoom-office-suite/a.zip", None),
    ("www/member.exe", None), ("compuserve/a_logs.zip", None),
    ("lineone/program.warc.gz.zip", None), ("internet-world-98/file.zip", "A6")
])
def test_routing(path, expected):
    assert p.classify("https://archive.org/download/" + path) == expected


def test_promotion_once_and_rollback_only_if_pending():
    db, job = example()
    trial = p.ticket("A2", job, "inventory", fingerprint("locator"))
    plan = [dict(job=job, previous=16, priority=32, ticket=trial)]
    with db:
        assert p.assign(db, plan, now=1) == [job]
        assert p.assign(db, plan, now=2) == []
        db.execute("UPDATE carrier_scan SET state='reserved'")
        assert p.withdraw(db, [job], 3) == []
        db.execute("UPDATE carrier_scan SET state='pending'")
        assert p.withdraw(db, [job], 4) == [job]
        assert db.execute("SELECT priority FROM carrier_scan").fetchone() == (16,)
        assert p.withdraw(db, [job], 5) == []
    db.close()


def test_live_receipt_no_synthetic_or_double_gain():
    db, _ = example()
    key = p.enqueue(db, p.ticket("A4", "edition", "publisher", fingerprint("book")), 100)
    obs = dict(evidence=fingerprint("exact"), requests=1, bytes=123, wall_ms=32, observed=100,
               novel=3, qualified=2, net=1, gain="0.1")
    with pytest.raises((KeyError, ValueError)):
        p.record(db, key, obs, 101)
    obs.update(published=fingerprint("published"), settlement=fingerprint("accepted"))
    assert p.record(db, key, obs, 102)
    assert not p.record(db, key, obs, 103)
    with pytest.raises(ValueError):
        p.record(db, key, dict(obs, net=3), 104)
    assert db.execute("select gain from portfolio_receipt").fetchall() == [("0.1",)]
    db.close()


def test_fairness_uses_only_runnable_offers():
    offers = [dict(id=fingerprint([j, rank]), rank=rank, units=1) for j in range(10)
              for rank in ("A1", "A5", "B3", "C")]
    offers += [dict(id="test", rank="A2", units=1, dependency="original")]
    order = [r["rank"] for r in p.schedule(offers)]
    assert order[0] == "A1" and len(order) == 30 and order[:11].count("A1") == 6
    assert order[-1] == "B3"
    with pytest.raises(ValueError):
        p.ticket("B2", "restricted", "publisher", fingerprint("restricted"))
    assert list(p.schedule([dict(id="a", rank="A1", units=1, verified_rate="0.1"),
                            dict(id="b", rank="A1", units=1, verified_rate="0.2")]))[0]["id"] == "b"


def test_root_readme_does_not_hide_website_directory(monkeypatch):
    class Disc:
        issues = []

        def list_dir(self, path):
            if path == "/":
                return [dict(is_dir=False, member_path="/README.TXT", bytes=30),
                        dict(is_dir=True, member_path="/SETUP"), dict(is_dir=True, member_path="/LINKS")]
            assert path == "/LINKS"
            return [dict(is_dir=False, member_path="/LINKS/ISP.HTM", bytes=120),
                    dict(is_dir=False, member_path="/LINKS/SETUP.EXE", bytes=600)]
    monkeypatch.setattr(carriers, "ISOReader", lambda _: Disc())
    track = {}
    assert carriers.files(None, "iso9660", focused=True, traversal=track) == [
        ("/LINKS/ISP.HTM", 120), ("/README.TXT", 30)]
    assert track["visited"] == ["/", "/LINKS"] and track["deferred"] == 1
    reader = SimpleNamespace(transfer=SimpleNamespace(grant=dict(bytes_max=9999, requests_max=2),
                                                       cost=dict(bytes=100, requests=2)))
    assert carriers.files(reader, "iso9660", focused=True, traversal=track) == [("/README.TXT", 30)]
    assert track["recommended"] == ["/LINKS"]
