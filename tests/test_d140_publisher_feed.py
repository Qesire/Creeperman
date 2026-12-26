"""A real Frontier, demand, confirmed grants, retained inputs and application ACKs."""

import pytest

from creeperman.d140 import publisher_feed as feed, publisher_window as pw
from creeperman.d140.common import MIB, database, fingerprint, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from d140_support import responses
from test_d140_publisher_directories import book, results
from test_d140_publisher_discovery import d, FORM, KEY, body, url

ROBOTS = (404, {}, b"")


def content(i, total=3):
    heading = body(i, [i], next_url=url(i+1) if i < total else None, count=total, total=total)
    markup = results("Directory").split(b"</title>")[1]
    return heading + markup.replace(b"Music.Example", b"site%d.Example" % i)


def store(root, uri, raw):
    p = root/"print"
    p.mkdir(exist_ok=True)
    save(p/(fingerprint(uri)+".json"), dict(url=uri, code=200, sha256=pw._store(p, raw),
                                             bytes=len(raw), at=1, seconds=1))


def setup(tmp_path):
    now = [1700000000]
    clock = lambda: now[0]
    store(tmp_path, d.HOME, FORM)
    store(tmp_path, d.PRINT+"/books", ('<title>Books - pastinter.net directory</title><table>'+
                                    book("Directory")+'</table>').encode())
    hub = Frontier(tmp_path/"hub", workers={"d": ["discovery"], "w": ["html"]}, data_kind="recorded",
                   consumer_id="pc", clock=clock, publisher=dict(reserve_bytes=0),
                   providers={"p": dict(hosts=[pw.HOST], window_seconds=3600, requests=30,
                                        bytes=64*MIB, interval_s=0)},
                   discovery=dict(node="d", low=1, high=2, publisher_provider="p",
                                  providers={"p": dict(requests_max=2, bytes_max=6*MIB)}))
    out = Outbox(tmp_path/"w", "w", "recorded", soft=12*MIB, hard=18*MIB, reserve=0)
    worker = Worker(out, hub, inputs=tmp_path/"print", clock=clock)
    reader = Inbox(tmp_path/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=16*MIB, clock=clock)
    return hub, worker, reader, out, now


def make(tmp_path, hub, opener, acquire=True):
    return feed.Feed(hub, tmp_path, terms={"zh": [KEY]}, provider="p", shared_inputs=True,
                     max_pending=1, acquire=acquire, opener=opener)


def take(worker, reader, out, hub):
    response = worker.tick()
    assert response["state"] == "complete" and response["cost"]["requests"] == 0
    assert reader.pull(hub, {"w": out})["acked"] == 1


def test_no_grant_without_live_demand_backpressure_ack_and_restart(tmp_path):
    hub, w, pc, out, now = setup(tmp_path)
    opener = responses(ROBOTS, (200, {}, content(1)), ROBOTS, (200, {}, content(2)), (200, {}, content(3)))
    f = make(tmp_path, hub, opener)
    assert f.tick()["state"] == "no_online_capacity"
    assert w.tick()["state"] == "waiting"
    a = f.tick()
    assert a["created"] == a["entries"] == 1 and a["wave"]["requests"] == 2
    assert f.tick()["state"] == "backpressure"
    assert w.tick()["state"] == "complete"
    assert f.tick()["state"] == "backpressure"
    assert pc.pull(hub, {"w": out})["acked"] == 1
    f = make(tmp_path, hub, opener)
    b = f.tick()
    assert b["created"] == 1 and b["wave"]["requests"] == 2 and b["pages"] == 2
    take(w, pc, out, hub)
    c = f.tick()
    assert c["created"] == 1 and c["wave"]["requests"] == 1 and c["pending"] == 0
    take(w, pc, out, hub)
    assert make(tmp_path, hub, responses()).tick()["state"] == "exhausted"
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 3
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 5
        assert db.execute("SELECT count(*) FROM publisher_inputs").fetchone()[0] == 3


@pytest.mark.parametrize("cache", ["max-age=1", "no-store"])
def test_expired_and_uncacheable_robots_can_deny_next_request(tmp_path, cache):
    hub, w, pc, out, now = setup(tmp_path)
    assert w.tick()["state"] == "waiting"
    f = make(tmp_path, hub, responses((404, {"Cache-Control": cache}, b""),
                                      (200, {}, content(1)),
                                      (200, {}, b"User-agent: *\nDisallow: /search\n")))
    assert f.tick()["created"] == 1
    take(w, pc, out, hub)
    now[0] += 2
    blocked = f.tick()
    assert blocked["created"] == 0 and blocked["wave"]["statuses"] == {"robots_denied": 1}
    assert not d.retained(tmp_path)("print", url(2))


def test_retained_mode_never_grants_and_bad_body_is_not_exhaustion(tmp_path):
    hub, w, pc, out, now = setup(tmp_path)
    w.tick()
    f = make(tmp_path, hub, responses(), acquire=False)
    assert f.tick()["state"] == "awaiting_input"
    store(tmp_path, d.query(KEY, "zh"), content(1))
    assert f.tick()["created"] == 1
    take(w, pc, out, hub)
    store(tmp_path, url(2), b"<title>challenge</title>")
    r = f.tick()
    assert r["state"] == "review_needed" and r["problems"] == 1 and not r["created"]
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 0


def test_registered_grant_only_and_changed_input_refused(tmp_path):
    hub, w, pc, out, now = setup(tmp_path)
    w.tick()
    f = make(tmp_path, hub, responses())
    with pytest.raises(ValueError, match="unregistered publisher"):
        f.owner.reserve(d.HOME+"unrelated")
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 0
    store(tmp_path, d.query(KEY, "zh"), content(1))
    offline = make(tmp_path, hub, responses(), acquire=False)
    raw = d.retained(tmp_path)("print", d.query(KEY, "zh"))
    (tmp_path/"print"/(pw._store(tmp_path/"print", raw)+".body")).write_bytes(b"corrupt")
    assert offline.tick()["state"] == "review_needed"
    assert w.tick()["state"] == "waiting"


def test_report_lost_after_server_commit_resumes_without_second_get(tmp_path, monkeypatch):
    hub, w, pc, out, now = setup(tmp_path)
    w.tick()
    f = make(tmp_path, hub, responses(ROBOTS, (200, {}, content(1))))
    original = hub.report_batch

    def disconnect(*a):
        original(*a)
        raise ConnectionError("reply lost")

    with monkeypatch.context() as patch:
        patch.setattr(hub, "report_batch", disconnect)
        with pytest.raises(ConnectionError):
            f.tick()
    assert f.owner.journal.is_file()
    r = make(tmp_path, hub, responses()).tick()
    assert r["created"] == 1 and r["wave"] is None and not f.owner.journal.is_file()
    take(w, pc, out, hub)
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
