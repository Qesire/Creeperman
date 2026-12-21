"""The portal is an aggregate projection. No provisional points may pay out."""
from decimal import Decimal
from pathlib import Path

from creeperman.d140 import operations, probe
from creeperman.d140.common import database, save, wire
from test_d140_year_queue import planned


def test_leads_stay_separate_from_credit_through_reprojection(tmp_path):
    cfg, box, q, _ = planned(tmp_path)
    with database(q.path) as db:
        at = db.execute("SELECT max(processed) FROM issue_points").fetchone()[0]
    cache = operations.ReviewBins()
    def stats(now):
        return operations.period(box.root, now, followup=q.path, cache=cache)

    first = stats(at)
    points = first["issues"]
    assert points["count"] == points["hour_count"] > 0
    assert points["units"] == points["hour_units"] > 0
    assert first["keys"] == 0 and first["gain"] == "0" and first["review_cursor"] == points["cursor"]
    with database(q.path, write=True) as db:
        db.execute("UPDATE progress SET last=0,anchor=NULL")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as frozen:
        q.project(frozen)
    assert stats(at)["issues"] == points
    day = stats(at+3600.5)
    assert day["issues"]["count"] == points["count"] and day["issues"]["hour_count"] == 0
    assert stats(at+86401)["issues"]["count"] == 0
    assert stats(at)["processed"] == 1


def test_rolling_cache_agrees_on_edges_new_rows_duplicates_and_rewind(tmp_path):
    path = tmp_path / "inbox.sqlite"
    (tmp_path / "authority").mkdir()
    save(tmp_path / "authority/current-reviewed.json", dict(host_years=0, revision=0, sha256="a"*64))
    with database(path, write=True, schema="""
          CREATE TABLE incoming(state);
          CREATE TABLE reviews(batch_id,version,result,processed REAL);
    """):
        pass

    def add(seq, timestamp, award):
        row = dict(observations=4, rejected=1, undated=2, gaps=3, qualified_keys=1, new_count=1,
                   settlement_id=award, net_eed="0.5000")
        with database(path, write=True) as db:
            db.execute("INSERT INTO reviews VALUES(?,?,?,?)", (str(seq), "v", wire(row), timestamp))
    add(1, 60.1, "a")
    add(2, 60.6, "b")
    add(3, 120.1, "b")
    add(4, 200.0, "c")
    cache = operations.ReviewBins()
    for i, (at, n, credit) in enumerate([(60.1, 1, 1), (155, 3, 2), (300, 4, 3),
                                          (86460.5, 3, 2), (86460.8, 2, 2), (86520.2, 1, 1),
                                          (87120, 0, 0), (250, 4, 3)]):
        report = operations.period(tmp_path, at, cache=cache)
        assert (report["processed"], report["settled"]) == (n, credit)
        assert report["records"] == n * 5 and Decimal(report["gain"]) == Decimal("0.5") * credit
        assert report["keys"] == credit
    add(5, 301.0, "e")
    assert operations.period(tmp_path, 302, cache=cache)["processed"] == 5
    with database(path, write=True) as db:
        db.execute("DELETE FROM reviews WHERE rowid>=4")
    assert operations.period(tmp_path, 303, cache=cache)["processed"] == 3
