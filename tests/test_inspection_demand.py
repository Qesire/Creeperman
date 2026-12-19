from contextlib import closing
from types import SimpleNamespace
import pytest
from creeperman import source_inspection as si, source_worker as worker
from creeperman.source_inspection_worker import GatedRanges
from test_source_inspection import URL, _queue


def test_worker_windows_grow_shrink_and_replay_without_global_ceiling(tmp_path):
    with closing(_queue(tmp_path, count=18)) as q:
        revision = si._settings(q)["revision"]
        si.configure(q, {"max_concurrency": "auto"})
        assert si._settings(q)["revision"] == revision
        def pull(w, n, key, space=1 << 30):
            return q.claim(w, n, ["warc"], key, inspection_capable=True,
                           storage={"available_bytes": space})["items"]
        a = pull("one", 8, "a")
        b = pull("two", 3, "b")
        assert (len(a), len(b)) == (8, 3)
        assert len({x["id"] for x in a + b}) == 11
        assert [x["token"] for x in b] == [x["token"] for x in pull("two", 3, "b")]
        assert not pull("full", 4, "no-space", 0)
        assert len(pull("two", 1, "shrink")) == 1
        assert len(pull("two", 4, "grow")) == 4
        si.configure(q, {"max_concurrency": 2})
        assert not pull("three", 1, "fixed")
        assert q.db.execute("select count(*) from source_jobs where state='leased'").fetchone()[0] == 16


@pytest.mark.parametrize("bad", [{"max_concurrency": 0}, {"max_concurrency": False},
                                  {"step_bytes": "auto"}, {"max_concurrency": "unlimited"}])
def test_other_limits_remain_numeric(tmp_path, bad):
    with closing(_queue(tmp_path)) as q, pytest.raises(ValueError):
        si.configure(q, bad)


def test_iso_fallback_cannot_turn_provider_defer_into_rollover(tmp_path):
    journal = worker.Journal(tmp_path / "w", "https://hub.example.org", "one")
    job = journal.add({"id": "iso", "token": "old", "task": {}})
    directory = journal.root / "inspections" / job["id"]
    directory.mkdir(parents=True)
    calls = []
    def call(route, body):
        calls.append(route)
        return dict(allowed=False, retryable=True, inspection_defer_supported=True,
                    inspection_ungranted=True, reason="upstream_cooldown", wait_seconds=167)
    with journal.space.reserve("inspection", 0) as reservation:
        with closing(GatedRanges(SimpleNamespace(call=call), journal, job, directory, reservation,
                                 lambda: None, lambda *_: None)) as tr:
            with pytest.raises(worker.SourceRecovery) as first:
                tr.prepare(URL, {"Range": "bytes=39256064-39321599"}, 65536)
            before = tr.pending_path.read_bytes()
            for fallback in (lambda: tr.prepare(URL, {"Range": "bytes=0-65535"}, 65536), tr.settle):
                with pytest.raises(worker.SourceRecovery) as again:
                    fallback()
                assert again.value.outcome == "inspection_deferred"
                assert again.value.details == first.value.details
                assert again.value.details["retry_after"] == 167
                assert tr.pending_path.read_bytes() == before
            assert calls == ["inspection-permit"]


def test_cooling_first_hop_defers_without_a_lease_and_reuses_due_time(tmp_path):
    with closing(_queue(tmp_path, count=2)) as q:
        si.configure(q, {"max_concurrency": "auto"})
        now = q.clock()
        q.clock = lambda: now
        with q.db:
            q.db.execute("CREATE TABLE IF NOT EXISTS source_network_hosts(host TEXT PRIMARY KEY, next_epoch REAL)")
            q.db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES('archive.example',?)", (now + 93,))
        def claim(pull):
            return q.claim("one", 2, ["warc"], pull, inspection_capable=True,
                           storage={"available_bytes": 1 << 28})
        first = claim("a")
        assert not first["items"] and not claim("a")["items"]
        assert q.db.execute("SELECT count(*) FROM source_leases").fetchone()[0] == 0
        assert q.db.execute("SELECT count(*) FROM source_record_members WHERE available=? AND attempts=0",
                            (now + 93,)).fetchone()[0] == 2
        now += 93
        assert len(claim("b")["items"]) == 2


def test_cooldown_does_not_defer_a_continuation_or_another_host(tmp_path):
    with closing(_queue(tmp_path, count=2)) as q:
        si.configure(q, {"max_concurrency": "auto"})
        now = q.clock()
        first, = q.claim("one", 1, ["warc"], "first", inspection_capable=True)["items"]
        q.fail("one", first["token"], "retry", retry_after=0)
        with q.db:
            q.db.execute("CREATE TABLE IF NOT EXISTS source_network_hosts(host TEXT PRIMARY KEY, next_epoch REAL)")
            q.db.execute("INSERT INTO source_network_hosts(host,next_epoch) VALUES('archive.example',?)", (now + 93,))
            assert not q._cooling_first_inspection(first["id"], {"source_url": URL}, now + 1)
            other = q.db.execute("SELECT id FROM source_jobs WHERE id<>?", (first["id"],)).fetchone()[0]
            assert not q._cooling_first_inspection(other, {"download_url": "https://other.example/file",
                                                          "source_url": URL}, now + 1)
        assert [j["id"] for j in q.claim("one", 2, ["warc"], "next", inspection_capable=True)["items"]] == [first["id"]]


def test_owned_downloads_use_transfer_capacity_when_prefetch_shrinks():
    assert worker._download_dispatch_limit(True, 3, 13) == 13
    assert worker._download_dispatch_limit(True, 3, 2) == 2
    assert worker._download_dispatch_limit(False, 3, 13) == 3
