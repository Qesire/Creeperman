"""Directory buffer sizing and physical backpressure share actual Frontier receipts."""
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed, directory_stock as stock
from creeperman.d140.common import database
from test_d140_directory_feed import EDUCATION, setup


def test_serial_pass_reserve_uses_completions_not_refusals():
    row = stock.target(100, [(80, 83, 84), (90, 93, 94)], [], 1, 2, 12)
    quota = (120, 64 * stock.MIB)
    def reserve(sample=row, seconds=40, room=quota):
        return stock.serial_reserve(sample, seconds, room, 3)
    assert reserve()["low"] == 5 and reserve()["target"] == 7
    assert reserve(seconds=200)["target"] == 12
    assert reserve(room=(12, quota[1]))["target"] == 4
    assert reserve(room=(120, 20 * stock.MIB))["target"] == 5
    assert reserve(room=(0, 0))["target"] == row["target"]
    for key, val in (("interval_s", 0), ("samples", 1), ("completions_s", 0)):
        ignored = dict(row, **{key: val})
        assert reserve(ignored) == ignored


@pytest.mark.parametrize("explicit", [True, False])
def test_only_automatic_feed_covers_median_pass_time(tmp_path, explicit):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path / "idx", providers={"education": "education"},
                      max_pending=8 if explicit else None)
    now = hub.clock()
    item = feed.candidates("education", EDUCATION)[0]
    with database(hub.path, write=True) as db:
        task = hub.register(db, feed.prepare(hub, "education", "education", item))["task_id"]
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE task_id=?", (task,))
        db.execute("UPDATE providers SET interval=1 WHERE provider='education'")
        for gap in (20, 10):
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                          VALUES(?,?,?,?,0,0,2,'complete')""", (str(gap), task, now-gap, now-gap+2))
    owner._pass_times.extend([39, 39])
    assert owner._demand(owner.indexes["education"])[0] == 3
    owner._pass_times.append(500)
    assert owner._demand(owner.indexes["education"])[0] == (3 if explicit else 7)


def test_thresholds_track_rate_search_delay_network_delay_and_staleness():
    jobs = [(80, 82, 83), (90, 92, 93)]
    def measure(samples=jobs, latency=13, now=100, cap=12):
        return stock.target(now, samples, [latency], 2, 2, cap)

    steady = measure()
    assert steady["low"] == 2 and steady["target"] == 4
    assert measure(latency=25)["target"] > steady["target"]
    assert measure([(80, 90, 91), (90, 99, 99)])["target"] > steady["target"]
    assert measure(jobs+[(95, 96, 97)])["target"] > steady["target"]
    assert measure(now=200)["target"] < steady["target"]
    assert measure([])["target"] == 3
    assert measure(latency=1000)["target"] == 12
    assert measure(cap=1)["low"] == measure(cap=1)["target"] == 1


def test_only_successful_local_transfers_and_indexes_affect_estimate(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    with database(hub.path, write=True) as db:
        for i, key in enumerate(("education", "lsm")):
            item = feed.candidates("education", EDUCATION)[i]
            if key == "lsm":
                from test_d140_directory_feed import LSM
                item, = feed.candidates("lsm", LSM)
            task = hub.register(db, feed.prepare(hub, key, key, item))["task_id"]
            for j in range(5):
                aid = f"{key}-{j}"
                db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                              VALUES(?,?,70,99,?,?,?,?)""",
                           (aid, task, int(j == 1), int(j == 2), int(j != 3), "retry" if j == 4 else "complete"))
                db.execute("INSERT INTO network_finished VALUES(?,?,?)", (aid, 74+10*i, b"{}"))
            for k, reason in enumerate(("directory_index_received", "service_backoff_503")):
                db.execute("""INSERT INTO discovery_attempts(attempt_id,provider,lane,issued,reported,expires,reason)
                              VALUES(?,?,'pages',50,?,101,?)""", (f"index-{key}-{k}", key, 99 if k else 57+20*i, reason))
        reading = stock.measure(db, 100, "education", 80, 2, 8)
        assert reading["samples"] == reading["indexes"] == 1
        assert reading["index_p90_s"] == 7 and reading["network_p90_s"] == 4
        assert stock.measure(db, 500, "education", 80, 2, 8)["samples"] == 0


def test_new_search_cannot_bypass_occupied_cap_but_receipts_can_replay(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    service = feed.Feed(hub, tmp_path/"idx", providers={"education": "education", "edu01": "education"},
                        acquire=True, max_pending=1)
    with database(hub.path, write=True) as db:
        task = hub.register(db, feed.prepare(hub, "education", "education", feed.candidates("education", EDUCATION)[0]))
        db.execute("UPDATE tasks SET state='DEFERRED' WHERE task_id=?", (task["task_id"],))
    calls = []
    monkeypatch.setattr(feed.Index, "read", lambda self, acquire: calls.append(self.key) or EDUCATION)
    with ThreadPoolExecutor(2) as pool:
        buffered = service.once(pool)
        assert set(buffered["pending"].values()) == {"buffered"} and calls == []
        metrics = buffered["inventory"]["education"]
        assert metrics["ready"] == 0 and metrics["occupied"] == metrics["limit"] == 1
        service.indexes["education"].snapshot.touch()
        service.once(pool)
        assert calls == ["education"]


def test_measurement_changes_real_registration_and_shrink_preserves_ready(tmp_path, monkeypatch):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education"}, max_pending=8)
    items = [dict(feed.candidates("education", EDUCATION)[0],
                  url=f"https://www.educationworld.com/awards/past/r0599-{n:02d}.shtml") for n in range(12)]
    owner.pending["education"] = items
    now = hub.clock()
    with database(hub.path, write=True) as db:
        task = hub.register(db, feed.prepare(hub, "education", "education", items.pop()))["task_id"]
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE task_id=?", (task,))
        db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                      VALUES('job',?,?,?,0,0,2,'complete')""", (task, now-6, now-1))
        db.execute("""INSERT INTO discovery_attempts(attempt_id,provider,lane,issued,reported,expires,reason)
                      VALUES('seed','education','pages',?,?,?,'directory_index_received')""",
                   (now-60, now-10, now+1))
    with ThreadPoolExecutor(1) as pool:
        state = owner.tick(pool)
        assert state["created"]["education"] == state["inventory"]["education"]["target"] == 8
        with database(hub.path, write=True) as db:
            db.execute("UPDATE attempts SET issued=0 WHERE attempt_id='job'")
        state = owner.tick(pool)
        assert state["inventory"]["education"]["target"] == 3
        assert state["inventory"]["education"]["ready"] == 8 and not state["created"]["education"]


def test_index_defers_to_last_request_budget_without_affecting_original(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education"})
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "education", "education", feed.candidates("education", EDUCATION)[0]))
        db.execute("UPDATE providers SET window=?,requests=20 WHERE provider='education'", (int(hub.clock()//3600),))
        assert stock.protects_download(hub, db, hub.clock(), "education", 2, 1000)
        assert not stock.protects_download(hub, db, hub.clock()+3600, "education", 2, 1000)
    idx = owner.indexes["education"]
    assert idx.read(acquire=True) is None and idx.wait_reason == "original_reserved"
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert db.execute("SELECT requests FROM providers WHERE provider='education'").fetchone()[0] == 20
    with database(hub.path, write=True) as db:
        db.execute("UPDATE providers SET requests=22 WHERE provider='education'")
    owner._demand(idx)
    assert owner.inventory["education"]["ready"] == 1
    assert owner.inventory["education"]["provider_open"] == 0


def test_duplicate_prefix_on_restart_yields_to_independent_provider(tmp_path):
    from test_d140_directory_feed import LSM
    hub, worker, _ = setup(tmp_path)
    worker.close()
    first, second = feed.candidates("education", EDUCATION)
    with database(hub.path, write=True) as db:
        task = hub.register(db, feed.prepare(hub, "education", "education", first))["task_id"]
        db.execute("UPDATE tasks SET state='PRODUCED' WHERE task_id=?", (task,))
    owner = feed.Feed(hub, tmp_path/"idx", providers={"education": "education", "lsm": "lsm"})
    owner.pending.update(education=[second]+[first]*17, lsm=feed.candidates("lsm", LSM))
    result = owner.tick(None)
    assert result["created"] == {"education": 0, "lsm": 1}
    assert result["pending"]["education"] == 2
    assert owner.tick(None)["created"]["education"] == 1


def test_2001_explicit_first_subsection_only():
    source = b'<title>D-Lib Magazine (January 2001)</title><a href="01clips.html">In Print</a>'
    item, = feed.candidates("dlib01", source)
    assert item["years"] == [2001] and item["url"].endswith("january01/01clips.html")
    for wrong in (source.replace(b"01clips", b"02clips"), source.replace(b"In Print", b"News")):
        assert not feed.candidates("dlib01", wrong)


def test_terminal_404_depletes_stock_and_live_robots_extends_refill(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    with database(hub.path, write=True) as db:
        for i, item in enumerate(feed.candidates("education", EDUCATION)):
            task = hub.register(db, feed.prepare(hub, "education", "education", item))["task_id"]
            db.execute("""INSERT INTO attempts(attempt_id,task_id,issued,reported,late,unknown,requests,outcome)
                          VALUES(?,?,90,92,0,0,1,?)""",
                       (f"done-{i}", task, "blocked" if i else "complete"))
        first = stock.measure(db, 100, "education", 80, 2, 12)
        assert first["consumption_s"] == .2 and first["completions_s"] == .1
        db.execute("INSERT INTO provider_feedback(provider,delay,robots) VALUES('education',5,10)")
        paced = stock.measure(db, 100, "education", 80, 2, 12)
        assert paced["interval_s"] == 10 and paced["target"] > first["target"]
        db.execute("UPDATE provider_feedback SET header_rate=20")
        assert stock.measure(db, 100, "education", 80, 2, 12)["interval_s"] == 20


def test_measured_parallelism_preserves_runway_when_wave_exceeds_sample():
    # 24 simultaneous downloads, four seconds of network time. Sixteen
    # completed jobs alone cannot describe the next 8.5-second index wait.
    sample = stock.target(20, [(12, 16, 17)] * 16, [8], 0, 2, 48)
    measured = stock.runway(sample, 27, 24, True)
    assert measured["wave"] == 24 and measured["low"] == 24 + 51
    assert measured["target"] == 24 + 102 and measured["limit"] == 24 + measured["target"]
    assert stock.runway(sample, 12, 24, True)["limit"] < measured["limit"]
    assert stock.runway(sample, 24, 24, False)["limit"] == 48
    for stale in (dict(sample, interval_s=3), dict(sample, network_p90_s=0), dict(sample, index_p90_s=0)):
        assert stock.runway(stale, 24, 24, True) == stale
    assert stock.runway(sample, 1, 24, True) == sample


@pytest.mark.parametrize("reset", [True, False])
def test_remote_counter_protects_the_last_fundable_original(tmp_path, reset):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    now = hub.clock()
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "education", "education", feed.candidates("education", EDUCATION)[0]))
        db.execute("INSERT INTO provider_allowance VALUES('education',3,?,?)", (now+30 if reset else None, now))
        assert stock.protects_download(hub, db, now, "education", 2, 1000)
        assert not stock.protects_download(hub, db, now+31+hub.discovery["online_s"], "education", 2, 1000)
        db.execute("UPDATE provider_allowance SET remaining=2")
        assert not stock.protects_download(hub, db, now, "education", 2, 1000)
