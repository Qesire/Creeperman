"""Exercise real native journals, SQLite and ownership. All GETs are in-memory fixtures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
import sqlite3
from threading import Event
from types import SimpleNamespace

import pytest

from creeperman.d140 import catalog, cli
from creeperman.locking import CollectorBusy, collector_lock
from test_d140_catalog import HOST, KIND, LANDING, ROUTE, _catalog, _landing, _lines, _producer


def _pair(root):
    scopes, seeds = _producer(root).scopes, _catalog(root).seeds

    def make():
        return catalog.Producer(root / "catalog", root / "feeds", data_kind=KIND, seeds=seeds,
                                scopes=scopes, providers=["ia"], detail_providers=["ia"],
                                routes={HOST: ROUTE, "archive.org": {**ROUTE, "provider": "ia"}})
    return make(), make()


def _fixture(url):
    if url.endswith("/robots.txt"):
        return 200, {"content-type": "text/plain"}, b"User-agent: *\nAllow: /\n"
    if url == LANDING:
        return 200, {"content-type": "text/html"}, _landing("sites.txt", None)
    if "/advancedsearch.php" in url:
        body = {"response": {"docs": [{"identifier": "fixture-1", "title": "Internet directory 1997"}]}}
    else:
        assert "/metadata/fixture-1" in url
        body = {"metadata": {"identifier": "fixture-1", "title": "Internet directory 1997",
                              "temporalCoverage": "1998/2000"},
                "files": [{"name": "links.txt", "source": "original", "size": "42", "format": "Text"}]}
    return 200, {}, json.dumps(body).encode()


def _concurrent(owners, first, *, deny=None, interrupt_seal=False):
    started = {lane: Event() for lane in owners}
    leaving = {lane: Event() for lane in owners}
    resume = Event()
    calls, jobs = {}, {}

    def run(lane):
        def wait(url, *, headers=None):
            assert lane not in calls
            calls[lane] = url
            started[lane].set()
            assert resume.wait(15)
            leaving[lane].set()
            if lane == deny:
                raise catalog.NotReady(23)
            return _fixture(url)
        return owners[lane].tick(wait, lane=lane)

    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            for lane in (first, "catalog" if first == "pages" else "pages"):
                jobs[lane] = executor.submit(run, lane)
                if not started[lane].wait(8):
                    jobs[lane].result(timeout=2)
                    pytest.fail("no request for " + lane)
            p = owners[first]
            # Neither native lock may be released during the network gap.
            for lane in owners:
                with pytest.raises(catalog.ProducerBusy):
                    owners[lane].tick(lambda *a, **kw: pytest.fail("second GET"), lane=lane)
            # A read/project turn can run. It cannot recover the live attempts.
            assert not p.tick(lane="project")["feed"]
            with collector_lock(p.lock):
                resume.set()
                assert all(event.wait(8) for event in leaving.values())
                # Both transports have now returned to their locked caller.
                with closing(sqlite3.connect(p.path)) as db:
                    for table in ("attempts", "page_requests"):
                        assert db.execute(f"SELECT count(*) FROM {table} WHERE ended IS NULL").fetchone()[0] == 1
                assert not any(job.done() for job in jobs.values())
        finally:
            resume.set()
        results = {}
        for lane, job in jobs.items():
            if lane == deny:
                with pytest.raises(catalog.NotReady) as error:
                    job.result(timeout=10)
                assert error.value.retry_after_s == 23
            else:
                try:
                    results[lane] = job.result(timeout=10)
                except OSError as exc:
                    if not interrupt_seal or str(exc) != "seal interrupted":
                        raise
        return results


@pytest.mark.parametrize("first", ["pages", "catalog"])
def test_different_owners_overlap_but_serialize_cursor_and_receipts(tmp_path, first):
    pages, search = _pair(tmp_path)
    owners = {"pages": pages, "catalog": search}
    initial = _concurrent(owners, first)
    assert all(not r["feed"] for r in initial.values())
    issued = _concurrent(owners, first)
    assert [r["counts"] for r in issued.values()] == [{"consume": 1}, {"consume": 1}]
    assert len({r["feed"] for r in issued.values()}) == 2
    assert not pages.pending.exists() and not search.tick(lane="project")["decisions"]
    lines = _lines(pages)
    assert len(lines) == len({line["source"]["candidate_id"] for line in lines}) == 2
    assert len(list(pages.directory.glob("*.receipt.json"))) == 2
    with pages.snapshot() as db:
        for line in lines:
            assert catalog.verify(line["source"], db)["allowed"]
        for table, status in (("attempts", "parsed"), ("page_requests", "received")):
            assert db.execute(f"SELECT count(*) FROM {table} WHERE status=? AND ended IS NOT NULL",
                              (status,)).fetchone()[0] == 2
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


@pytest.mark.parametrize("denied", ["pages", "catalog"])
def test_unspent_undo_only_touches_its_own_started_row(tmp_path, denied):
    pages, search = _pair(tmp_path)
    owners = {"pages": pages, "catalog": search}
    _concurrent(owners, denied, deny=denied)
    with pages.snapshot() as db:
        for lane, table in (("pages", "page_requests"), ("catalog", "attempts")):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == int(lane != denied)
            assert not db.execute(f"SELECT 1 FROM {table} WHERE ended IS NULL").fetchone()
    owners[denied].tick(lambda url, **kw: _fixture(url), lane=denied)
    with pages.snapshot() as db:
        for table, status in (("attempts", "parsed"), ("page_requests", "received")):
            assert db.execute(f"SELECT count(*) FROM {table} WHERE status=?", (status,)).fetchone()[0] == 1


def test_first_seal_interrupted_while_other_get_finishes(tmp_path, monkeypatch):
    pages, search = _pair(tmp_path)
    owners = {"pages": pages, "catalog": search}
    _concurrent(owners, "catalog")
    seal, names = catalog.supply.seal, []

    def once(path, *args, **kw):
        names.append(path.name)
        if len(names) == 1:
            raise OSError("seal interrupted")
        return seal(path, *args, **kw)

    with monkeypatch.context() as m:
        m.setattr(catalog.supply, "seal", once)
        issued = _concurrent(owners, "pages", interrupt_seal=True)
    # The returning peer must replay exactly the failed release before it
    # projects its own response, irrespective of which GET returned first.
    release, = issued.values()
    assert names == [release["feed"]] * 2 and not pages.pending.exists()
    restarted, _ = _pair(tmp_path)
    second = restarted.tick(lambda *a, **kw: pytest.fail("duplicate GET"), lane="pages")
    assert second["feed"] and second["feed"] != release["feed"]
    assert not restarted.tick(lane="project")["decisions"]
    assert len(_lines(restarted)) == len(list(pages.directory.glob("*.receipt.json"))) == 2


def test_recovery_uses_only_unfinished_pages_and_robots_on_upgrade(tmp_path):
    pages, _ = _pair(tmp_path)
    pages.tick(lane="project")
    with closing(sqlite3.connect(pages.path)) as db, db:
        db.execute("DROP INDEX page_unfinished")
        scope, = db.execute("SELECT scope FROM page_tasks LIMIT 1").fetchone()
        db.executemany("""INSERT INTO page_requests(url, host, scope, kind, started, ended, status)
                        VALUES (?, ?, ?, 'page', 'prior', 'complete', 'received')""",
                       ((LANDING + str(i), HOST, scope) for i in range(1000)))
        db.executemany("""INSERT INTO page_requests(url, host, scope, kind, started, status)
                        VALUES (?, ?, ?, ?, 'now', 'started')""",
                       [(LANDING, HOST, scope, "page"), (f"https://{HOST}/robots.txt", HOST, scope, "robots")])
        db.execute("UPDATE page_tasks SET state='started' WHERE url=?", (LANDING,))
    pages.tick(lane="pages")  # offline recovery, no GET
    with pages.snapshot() as db:
        assert dict(db.execute("SELECT status,count(*) FROM page_requests GROUP BY status")) == {
            "received": 1000, "interrupted": 2}
        assert db.execute("SELECT state FROM page_tasks WHERE url=?", (LANDING,)).fetchone()[0] == "queued"
        assert any("page_unfinished" in row[-1] for row in db.execute(
            "EXPLAIN QUERY PLAN UPDATE page_requests SET ended=?,status='interrupted' WHERE ended IS NULL", ("now",)))


def test_relock_failure_never_becomes_a_transport_receipt(tmp_path, monkeypatch):
    pages, _ = _pair(tmp_path)
    actual_lock = catalog.collector_lock

    @contextmanager
    def broken(path, **kwargs):
        if path == pages.lock and kwargs.get("wait"):
            raise OSError("local lock fault")
        with actual_lock(path, **kwargs):
            yield
    with monkeypatch.context() as m:
        m.setattr(catalog, "collector_lock", broken)
        with pytest.raises(CollectorBusy, match="ownership lost"):
            pages.tick(lambda url, **kw: _fixture(url), lane="pages")
    with pages.snapshot() as db:
        assert tuple(db.execute("SELECT status,ended FROM page_requests").fetchone()) == ("started", None)
    pages.tick(lane="pages")
    with pages.snapshot() as db:
        assert db.execute("SELECT status FROM page_requests").fetchone()[0] == "interrupted"


def test_only_entrance_contention_gets_short_poll(tmp_path, monkeypatch):
    pages, _ = _pair(tmp_path)
    with collector_lock(pages.lock), pytest.raises(catalog.ProducerBusy):
        pages.tick(lane="project")
    args = SimpleNamespace(command="discover", continuous=True, stop_file=tmp_path / "stop", pause_file=None)
    outcomes = iter([OSError(), catalog.ProducerBusy(), catalog.ProducerBusy(), CollectorBusy()])
    logs = []

    def job():
        raise next(outcomes)

    def logged(row):
        logs.append(row)
        if len(logs) == 4:
            args.stop_file.touch()

    clock = iter(range(0, 10000, 100))
    monkeypatch.setattr(cli, "_log", logged)
    monkeypatch.setattr(cli, "time", SimpleNamespace(time=lambda: 1, monotonic=lambda: next(clock)))
    cli._run(job, args)
    assert [row["state"] for row in logs] == ["unavailable", "producer_busy", "producer_busy", "unavailable"]
    assert logs[0]["retry_after_s"] == 30 and logs[-1]["retry_after_s"] == 60
    assert .25 <= cli._delay("discover", logs[1]) <= .55
