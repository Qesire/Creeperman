import sqlite3

from creeperman.a_sync import DDL
from creeperman.year_masks import MembershipScreen


def test_membership_screen_counts_all_keys_across_spill_batches():
    class Baseline:
        def contains(self, year, hostname):
            return (year, hostname) == (1996, "b.com")

    baseline = Baseline()
    db = sqlite3.connect(":memory:")
    db.executescript(DDL)
    db.executemany("INSERT INTO a_sync_accepted VALUES(?,?,1)", [("b.com", 1996), ("a.com", 1997)])
    screen = MembershipScreen(index=baseline, reviewed_db=db, synchronized=True, max_keys=2)
    try:
        for hostname, year in [
            ("b.com", 1996), ("a.com", 1997), ("c.com", 1996), ("b.com", 1996),
            ("a.com", None), ("b.com", None), ("a.com", None), ("c.com", None),
        ]:
            screen.observe(hostname, year)
        profile = screen.finalize()
        assert profile["unique_host_years"] == 3
        assert profile["duplicate_host_year_records"] == 1
        assert profile["undated_unique_hosts"] == 3
        assert profile["baseline_keys"] == 1
        assert profile["outside_baseline_keys"] == 2
        assert profile["accepted_keys"] == 1
        assert profile["outside_both_keys"] == 1
        assert not profile["keys_truncated"]
        assert screen.cached_baseline(baseline, "b.com", 1996) is True
        assert screen.cached_baseline(baseline, "absent.com", 1996) is None
    finally:
        screen.close()
        db.close()
