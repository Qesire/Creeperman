"""The verifier uses the full range of HTTP outcomes and can replay every request."""
from contextlib import contextmanager

import pytest

from creeperman import annual, cdx
from creeperman.d140 import annual_http as http, annual_service as service
from creeperman.d140.common import database, decode, wire
from d140_support import responses
from test_d140_year_queue import planned


def observation(row, status="200", mime="text/html", name=None):
    return [str(row["year"])+"0908082742", "http://"+(name or row["hostname"])+"/a", status, mime, "A"*32, "240"]


def record(q, identity):
    with database(q.path) as db:
        return dict(db.execute("SELECT * FROM targets WHERE id=?", (identity,)).fetchone())


def fake(q, pages, *, directory=None):
    opened = []
    robots = (200, {"Content-Type": "text/plain", "Cache-Control": "public, max-age=60"}, b"User-agent: *\nAllow: /\n")
    reply = responses(robots, *[(200, {}, wire(p)) if not isinstance(p, tuple) else p for p in pages])
    @contextmanager
    def opener(url, agent, timeout):
        opened.append(url)
        with reply(url, agent, timeout) as r:
            yield r
    window = http.Window((directory or q.path.parent)/"network.sqlite", q.authority["id"], q.kind,
                         "Creeperman", opener=opener)
    return window, opened


def witness(q):
    row = q.ready(1)[0]
    window, opened = fake(q, [2, [cdx.FIELDS, observation(row, "302", "text/plain")],
                                  [cdx.FIELDS, observation(row)]])
    assert service.run_one(q, window, row, q.current(row)) == "witness"
    assert len(opened) == 4
    assert not any("statuscode%3A" in url or "mimetype%3A" in url for url in opened)
    return window, record(q, row["id"]), opened


def test_full_frame_replay_and_cache(tmp_path):
    _, _, q, _ = planned(tmp_path)
    window, row, opened = witness(q)
    result = decode(row["result"])
    assert result["first_witness"]["statuscode"] == "200" and result["rows_seen"] == 2
    with database(window.path) as db:
        assert http.replay(db, result) == result
        assert db.execute("SELECT sum(requests) FROM annual_attempt").fetchone()[0] == 4
        assert db.execute("SELECT count(*) FROM origin_grants").fetchone()[0] == 0
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 4
    assert window.query(row, q.current(row), lambda: None) == result
    assert len(opened) == 4
    with database(window.path, write=True) as db:
        db.execute("UPDATE annual_attempt SET body=? WHERE id=?", (b"1", result["request_ids"][0]))
    with database(window.path) as db, pytest.raises(ValueError, match="different retained"):
        http.replay(db, result)


def test_zero_must_be_rechecked_and_failures_never_mean_empty(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t1, t2, t3 = q.ready(3)
    window, opened = fake(q, [0, [], 1, [cdx.FIELDS, observation(t2, name="bad.com")],
                              (429, {"Retry-After": "123"}, b"")])
    assert service.run_one(q, window, t1, q.current(t1)) == "empty"
    assert len(opened) == 3 and "pageSize" not in opened[-1]
    assert service.run_one(q, window, t2, q.current(t2)) == "query_review"
    start = window.clock()
    assert service.run_one(q, window, t3, q.current(t3)) == "pending"
    assert window.ready()["next_epoch"] >= start+123
    assert record(q, t3["id"])["due"] >= start+123
    before = len(opened)
    assert service.run_one(q, window, t3, q.current(t3)) == "pending"
    assert len(opened) == before


def test_synthetic_cannot_open_network_and_superseded_job_never_spends(tmp_path):
    _, inbox, q, _ = planned(tmp_path)
    with pytest.raises(ValueError):
        http.Window(tmp_path/"bad.sqlite", q.authority["id"], q.kind, "test")
    window, opened = fake(q, [])
    row = q.ready(1)[0]
    origin = q.current(row)
    inbox.rereview(origin["batch"])
    assert service.run_one(q, window, row, origin) == "superseded"
    assert not opened
