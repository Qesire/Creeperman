"""The public publisher receipt is the last step of a confirmed grant."""
import pytest

from creeperman.d140 import publisher_feed
from creeperman.d140.common import database, decode, fingerprint, save
from test_d140_publisher_feed import ROBOTS, KEY, content, d, make, responses, setup, take


def disconnect(*args, **kwargs):
    raise ConnectionError("lost process")


def interrupted(root, patch, boundary):
    hub, worker, inbox, outbox, _ = setup(root)
    worker.tick()
    feed = make(root, hub, responses(ROBOTS, (200, {}, content(1))))
    uri = d.query(KEY, "zh")
    path = root/"print"/(fingerprint(uri)+".json")
    with patch.context() as p:
        if boundary == "staged":
            p.setattr(feed.owner, "finish", disconnect)
        elif boundary == "bare":
            p.setattr(feed.owner, "stage", disconnect)
        elif boundary == "reply":
            original = hub.report_batch

            def lost_reply(*args):
                original(*args)
                disconnect()

            p.setattr(hub, "report_batch", lost_reply)
        elif boundary == "marker":
            def lost_receipt(name, *args, **kwargs):
                if name == path:
                    disconnect()
                save(name, *args, **kwargs)
            p.setattr(publisher_feed, "save", lost_receipt)
        with pytest.raises(ConnectionError, match="lost process"):
            feed.tick()
    assert not path.exists()
    assert make(root, hub, responses(), acquire=False).tick()["state"] == "awaiting_input"
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == int(
            boundary in ("reply", "marker"))
    return hub, worker, inbox, outbox, feed.owner.journal


@pytest.mark.parametrize("boundary", ["staged", "reply", "marker", "old-run", "old-report"])
def test_visibility_follows_durable_grant_and_replays_once(tmp_path, monkeypatch, boundary):
    hub, worker, inbox, outbox, journal = interrupted(
        tmp_path, monkeypatch, "staged" if boundary.startswith("old") else boundary)
    record = decode(journal.read_bytes())
    page = record["publication"]
    marker = tmp_path/"print"/"attempts"/(page["attempt"]+".json")
    assert decode(marker.read_bytes())["state"] == ("received" if boundary == "marker" else "reserved")
    if boundary.startswith("old"):
        # The previous version published the attempt marker before REPORT.
        save(marker, record.pop("publication"), replace=True)
        if boundary == "old-run":
            record["phase"] = "RUN"
            event = record["report"]["discovery"]
            event["reason"] = "interrupted"
            event.pop("response")
        save(journal, record, replace=True)

    restored = make(tmp_path, hub, responses())
    assert restored.tick()["created"] == 1
    assert not journal.exists()
    assert decode(marker.read_bytes()) == page
    assert d._receipt(tmp_path, "print", page["url"]) == (page, content(1))
    take(worker, inbox, outbox, hub)
    assert make(tmp_path, hub, responses(), acquire=False).tick()["created"] == 0
    with database(hub.path) as db:
        rows = list(db.execute("""SELECT a.reason,a.url_sha256,r.sha256,r.bytes FROM discovery_attempts a
                                  LEFT JOIN discovery_responses r USING(attempt_id)"""))
        assert [tuple(r) for r in rows] == [
            ("publisher_http_200", fingerprint(page["url"]), page["sha256"], page["bytes"])]
        assert db.execute("SELECT requests FROM providers WHERE provider='p'").fetchone()[0] == 2
    worker.close()


@pytest.mark.parametrize("tamper", ["url", "attempt", "response", "file"])
def test_foreign_publication_does_not_close_or_replace_grant(tmp_path, monkeypatch, tamper):
    hub, worker, _, _, journal = interrupted(tmp_path, monkeypatch, "staged")
    record = decode(journal.read_bytes())
    page = record["publication"]
    marker = tmp_path/"print"/"attempts"/(page["attempt"]+".json")
    if tamper == "url":
        page["url"] += "&other=1"
        prior = decode(marker.read_bytes())
        save(marker, dict(prior, url=page["url"]), replace=True)
    elif tamper == "attempt":
        page["discovery_attempt"] = "wrong"
    elif tamper == "response":
        record["report"]["discovery"]["response"]["sha256"] = "e"*64
    else:
        (tmp_path/"print"/(page["sha256"]+".body")).write_bytes(b"!"*page["bytes"])
    save(journal, record, replace=True)
    with pytest.raises(ValueError, match="unbound publisher|wrong publisher response|digest mismatch"):
        make(tmp_path, hub, responses()).tick()
    assert journal.exists() and decode(marker.read_bytes())["state"] == "reserved"
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
    worker.close()


def test_unbound_body_alone_never_creates_a_response(tmp_path, monkeypatch):
    hub, worker, _, _, journal = interrupted(tmp_path, monkeypatch, "bare")
    feed = make(tmp_path, hub, responses())
    assert feed.tick()["state"] == "cooldown"
    assert not journal.exists() and not d.retained(tmp_path)("print", d.query(KEY, "zh"))
    with database(hub.path) as db:
        assert db.execute("SELECT reason FROM discovery_attempts").fetchone()[0] == "interrupted"
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 0
    worker.close()


@pytest.mark.parametrize("starts", [0, 7])
def test_restart_keeps_dispatch_turn_but_denied_reservation_does_not_spend_it(tmp_path, monkeypatch, starts):
    from creeperman.d140 import publisher_window as pw
    from test_d140_publisher_discovery import body
    from test_d140_publisher_efficiency import period, credits
    from test_d140_publisher_feed import store

    hub, worker, _, _, now = setup(tmp_path)
    state, source = period(["快", "慢"])
    for uri, raw in source.items():
        if uri != d.HOME:
            store(tmp_path, uri, raw)
    prices = credits(state, lambda t, i: (10 if t == "快" else 1, 1000))
    target = "慢" if starts == 7 else "快"
    expected = next(t for t in state["pending"] if t["term"] == target)
    latest = tmp_path/"print"/"latest.json"
    save(latest, dict(at=now[0], until=now[0], host=pw.HOST, width=1, cost={},
                      page_rotation=dict(starts=starts, cursor="")))
    raw = body(2, [2], term=target, total=2, count=2)
    feed = make(tmp_path, hub, responses(ROBOTS, (200, {}, raw)))

    def advance():
        return pw.advance(tmp_path, state, prices, agent=feed.agent, opener=feed.opener, clock=hub.clock,
                          capacity=1, max_starts=1, owner=feed.owner)

    before = latest.read_bytes()
    assert advance()["state"] == "no_online_capacity" and latest.read_bytes() == before
    assert worker.tick()["state"] == "waiting"
    monkeypatch.setattr(feed.owner, "finish", disconnect)
    with pytest.raises(ConnectionError, match="lost process"):
        advance()
    restored = make(tmp_path, hub, responses())
    restored.owner.recover()
    assert d._receipt(tmp_path, "print", expected["url"])[1] == raw
    rotation = decode(latest.read_bytes())["page_rotation"]
    assert rotation == dict(starts=(starts+1)%8, cursor=fingerprint(["zh", target]) if starts == 7 else "")
    restored.owner.recover()
    assert decode(latest.read_bytes())["page_rotation"] == rotation
    worker.close()
