from contextlib import closing

from creeperman import source_capture_feed
from creeperman.core import canonical
from creeperman.source_capture_evidence import SCREEN_REVISION
from creeperman.source_settlement import Coordinator

from test_source_capture_evidence import Capture, lane, pending_result
from test_source_settlement import configured  # noqa: F401


def test_feed_idle_cache_observes_new_sources_and_retry_time(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    calls = []
    parser = source_capture_feed.parser

    def traced_parser(*args, **kwargs):
        calls.append(args[1])
        return parser(*args, **kwargs)

    monkeypatch.setattr(source_capture_feed, "parser", traced_parser)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        evidence.clock = lambda: 100
        assert evidence._feed_row("parser") is None
        assert evidence._feed_row("parser") is None
        assert calls == [100]
        job = pending_result(coordinator, ["new.com"])
        assert evidence._feed_row("parser")["id"] == job
        with evidence.db:
            evidence.db.execute("INSERT INTO screens VALUES(?,?,'parser_wait',101,?)", (job, job,
                canonical({"screen_revision": SCREEN_REVISION, "review_sha256": None,
                           "review_policy_sha256": None}).decode()))
        assert evidence._feed_row("parser") is None
        assert evidence._feed_row("parser") is None
        evidence.clock = lambda: 101
        assert evidence._feed_row("parser")["id"] == job
        assert calls == [100, 100, 100, 101]


def test_both_providers_cooling_skip_picker_but_new_source_is_screened(configured, tmp_path):
    config, _, _ = configured
    capture = Capture()
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        evidence.clock = lambda: 100
        with evidence.db:
            evidence.db.executemany("INSERT INTO provider_wait VALUES(?,?)", [("ia", 101), ("arquivo", 120)])
        assert evidence.tick()["probe"] is None
        pending_result(coordinator, ["new.com"])
        statements = []
        evidence.db.set_trace_callback(statements.append)
        report = evidence.tick()
        assert report["screen"]["state"] == "screened"
        assert report["targets"]["queued"] == 1
        assert not capture.calls
        assert not any("prior_attempt" in sql or "ORDER BY evidence IS NULL" in sql for sql in statements)
        statements.clear()
        assert evidence.tick()["targets"]["queued"] == 1
        assert not any("SELECT state,count(*)" in sql for sql in statements)
        evidence.clock = lambda: 101
        assert evidence.tick()["probe"]["requests"] == 1
        assert len(capture.calls) == 1


def test_idle_reports_observe_external_review_and_cache_expiry(configured, tmp_path):
    config, _, _ = configured
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Capture())) as evidence:
        evidence.clock = lambda: 100
        with evidence.db:
            evidence.db.execute("""INSERT INTO targets(year,host,url,origin,state)
                VALUES(1996,'new.com','http://new.com','{}','ready_for_review')""")
            evidence.db.execute("""INSERT INTO empty_queries
                VALUES('ia','new.com',1996,0,'http://new.com',100,101)""")
        assert evidence.tick()["negative_cache_entries"] == 1
        assert evidence.tick()["settled_reconciled"] == 0
        evidence.clock = lambda: 101
        assert evidence.tick()["negative_cache_entries"] == 0
        with coordinator.f.db:
            coordinator.f.db.execute("INSERT INTO discovery_seen VALUES('new.com',1996,'fixture',1,'1')")
        report = evidence.tick()
        assert report["settled_reconciled"] == 1
        assert report["targets"] == {"settled": 1}
