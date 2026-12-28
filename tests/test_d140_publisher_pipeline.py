"""The discovery owner must deliver a fast search before a slow sibling returns."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event, Lock
from time import monotonic, sleep

import pytest

from creeperman.d140.common import MIB, database, decode
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_publisher_feed import FORM, ROBOTS, book, content, d, feed, pw, store


TERMS = ["中学", "开发区", "免费空间", "校友", "同学录", "网络"]


def setup(root, opener, *, pending=6, high=6, spacing=0, interval=0, width="auto", requests=32):
    store(root, d.HOME, FORM)
    store(root, d.PRINT+"/books", ('<title>Books - pastinter.net directory</title><table>'+
                                    book("Directory")+'</table>').encode())
    hub = Frontier(root/"hub", workers={"d":["discovery"],"w":["html"]}, consumer_id="pc",
                   data_kind="recorded", publisher=dict(reserve_bytes=0, parallel=["p"]),
                   providers={"p":dict(hosts=[pw.HOST], window_seconds=3600, requests=requests,
                                       bytes=128*MIB, interval_s=interval, adaptive=dict(initial_s=.01))},
                   discovery=dict(node="d", low=high, high=high, publisher_provider="p",
                                  providers={"p":dict(requests_max=2, bytes_max=6*MIB)}))
    out = Outbox(root/"w", "w", "recorded", soft=96*MIB, hard=128*MIB, reserve=0)
    worker = Worker(out, hub, inputs=root/"print")
    assert worker.tick()["state"] == "waiting"
    return feed.Feed(hub,root,terms={"zh": TERMS},provider="p",shared_inputs=True,
                     max_pending=pending,acquire=True,opener=opener,
                     concurrency=width,start_interval_s=spacing), worker


class Search:
    def __init__(self, *, robots=ROBOTS):
        self.calls, self.pages = [], []
        self.robots = robots
        self.lock = Lock()
        self.slow, self.release = Event(), Event()
        self.block = self.fail = None
        self.delay = 0

    @contextmanager
    def __call__(self, uri, agent, timeout):
        with self.lock:
            self.calls.append(monotonic())
            if uri == d.HOME+"robots.txt":
                result = self.robots
                n = 0
            else:
                assert uri not in self.pages
                self.pages.append(uri)
                n = len(self.pages)
                term = next(t for t in TERMS if d.query(t, "zh") == uri)
                raw = content(1,1).replace("工作室".encode(), term.encode())
                result = (429, {"Retry-After":"30"}, b"") if n == self.fail else (200, {}, raw)
        if n == self.block:
            self.slow.set()
            assert self.release.wait(8)
        if self.delay:
            sleep(self.delay)
        with responses(result)(uri, agent, timeout) as stream:
            yield stream


def test_roll_past_slow_sibling_and_admit_before_last_body(tmp_path):
    server = Search()
    server.block = 2
    f, w = setup(tmp_path, server)
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(f.tick)
        try:
            assert server.slow.wait(4)
            end = monotonic()+4
            with database(f.frontier.path) as db:
                while db.execute("SELECT count(*) FROM publisher_inputs").fetchone()[0] < 3:
                    if work.done():
                        pytest.fail(str(work.result()))
                    assert monotonic() < end, server.pages
                    sleep(.01)
            assert not work.done()
            assert all(w.tick()["state"] == "complete" for _ in range(2))
        finally:
            server.release.set()
        r = work.result()
    assert r["created"] == 6 and r["wave"]["peak"] >= 2
    assert r["wave"]["requests"] == len(server.calls) == 7
    with database(f.frontier.path) as db:
        assert tuple(db.execute("SELECT count(*),count(DISTINCT url_sha256),count(reported) "
                                "FROM discovery_attempts").fetchone()) == (6,6,6)
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 7
        assert not db.execute("SELECT 1 FROM origin_grants").fetchone()
    assert not list(f.owner.state.rglob("request.json"))


def test_paced_starts_include_rules_without_a_completion_barrier(tmp_path):
    server = Search()
    # Exceed durable-claim overhead so overlap, not disk speed, controls this assertion.
    server.delay = .3
    f, w = setup(tmp_path, server, spacing=.03)
    r = f.tick()
    assert r["created"] == 6 and r["wave"]["peak"] >= 2
    gaps = [b-a for a,b in zip(server.calls,server.calls[1:])]
    assert min(gaps) >= .029 and min(gaps) < server.delay


@pytest.mark.parametrize("high,pending,requests,expected", [(2,6,32,2),(6,3,32,3),(6,6,4,2)])
def test_each_start_reserves_real_demand_buffer_and_budget(tmp_path, high, pending, requests, expected):
    server = Search()
    f, w = setup(tmp_path, server, high=high, pending=pending, requests=requests)
    r = f.tick()
    assert r["created"] == len(server.pages) == expected
    assert len(server.calls) == expected+1
    assert f.tick()["created"] == 0


def test_no_store_rules_are_rechecked_in_single_flight(tmp_path):
    server = Search(robots=(404,{"Cache-Control":"no-store"},b""))
    f, w = setup(tmp_path, server)
    r = f.tick()
    assert r["created"] == 6 and r["wave"]["peak"] == 1
    assert len(server.calls) == 12


def test_explicit_completion_interval_is_preserved(tmp_path):
    server = Search()
    f,w = setup(tmp_path, server, interval=3)
    r = f.tick()
    assert r["created"] == 1 and r["wave"]["peak"] == 1
    assert f.tick()["state"] == "cooldown" and len(server.pages) == 1


def test_throttle_stops_refill_and_keeps_slow_paid_sibling(tmp_path):
    server = Search()
    server.block, server.fail = 2, 3
    f,w = setup(tmp_path, server)
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(f.tick)
        try:
            assert server.slow.wait(4)
            end = monotonic()+4
            def refused():
                with database(f.frontier.path) as db:
                    return db.execute("SELECT 1 FROM discovery_attempts WHERE reason='publisher_http_429'").fetchone()
            while not refused():
                assert monotonic() < end
                sleep(.01)
        finally:
            server.release.set()
        r = work.result()
    assert r["created"] == 2 and r["wave"]["failed_pages"] == 1
    assert len(server.pages) == 3
    assert f.tick()["state"] == "cooldown"
    assert len(server.pages) == 3


def test_recover_all_confirmed_or_staged_slots_after_downgrade(tmp_path, monkeypatch):
    server = Search()
    server.block = 2
    f,w = setup(tmp_path, server)
    report = f.frontier.report_batch
    attempts = []
    def lose(node, body):
        attempts.append(body["discovery"]["attempt_id"])
        reply = report(node,body)
        if len(attempts) == 2:
            server.release.set()
            raise ConnectionError("lost after commit")
        return reply
    monkeypatch.setattr(f.frontier,"report_batch",lose)
    with pytest.raises(ConnectionError, match="lost after commit"):
        f.tick()
    staged = [decode(p.read_bytes()) for p in f.owner.state.rglob("request.json")]
    assert len(staged) == 2 and all(r["phase"] == "REPORT" for r in staged)
    f = feed.Feed(f.frontier, tmp_path, terms={"zh":TERMS}, provider="p", shared_inputs=True,
                  max_pending=6, acquire=True, opener=server, concurrency=1)
    r = f.tick()
    assert r["created"] == 2 and not r["wave"] and len(server.pages) == 3
    assert not list(f.owner.state.rglob("request.json"))
    with database(f.frontier.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 3


@pytest.mark.parametrize("high,pending", [(2,6),(6,2)])
def test_rolling_resumes_when_previous_task_drains_during_slow_download(tmp_path, high, pending):
    from creeperman.d140.inbox import Inbox
    inbox = Inbox(tmp_path/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=32*MIB)
    server = Search()
    server.block = 2
    f, w = setup(tmp_path, server, high=high, pending=pending)
    stop = Event()
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(f.tick, stop=stop.is_set)
        try:
            assert server.slow.wait(4)
            sleep(.15)
            assert len(server.pages) == 2
            assert w.tick()["state"] == "complete"
            assert inbox.pull(f.frontier, {"w":w.box})["acked"] == 1
            end = monotonic()+2
            while len(server.pages) == 2 and monotonic() < end:
                sleep(.01)
            assert len(server.pages) >= 3
        finally:
            stop.set()
            server.release.set()
        assert work.result()["created"] >= 3


def test_old_unknown_reservation_pauses_paced_pipeline_without_infinite_timer(tmp_path):
    server = Search()
    f, w = setup(tmp_path, server, spacing=.1)
    path = tmp_path/"print"/"attempts"
    path.mkdir()
    from creeperman.d140.common import save, wire
    save(path/"old.json", dict(url=d.query(TERMS[0],"zh"), state="reserved"))
    result = f.tick()
    assert result["state"] == "outstanding" and result["poll_after_s"] == 30
    assert wire(result) and not server.calls


def test_paused_authorized_socket_is_not_charged_or_opened(tmp_path, monkeypatch):
    from creeperman.d140.publisher_pipeline import Starts
    server = Search()
    f, w = setup(tmp_path, server)
    open_once = Starts.before_open

    def held(self, tx):
        if tx.cost["requests"] == 2:
            self.stop()
        open_once(self, tx)

    monkeypatch.setattr(Starts,"before_open", held)
    r = f.tick()
    assert r["created"] == 0 and r["wave"]["statuses"] == {"publisher_paused": 1}
    assert len(server.calls) == 1 and not server.pages
    with database(f.frontier.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 1
