"""Annual page count capability, local-only synthetic responses and old ledger replay."""

from __future__ import annotations

import pytest

from creeperman import cdx
from creeperman.d140 import annual_http as http, annual_service as service, annual_awards as awards
from creeperman.d140.common import database, decode, save, wire
from test_d140_local import current
from test_d140_year_http import fake, observation, record
from test_d140_year_queue import planned


def page(n, *rows, extra=None):
    headers = {} if n is None else {"X-CDX-Num-Pages": str(n)}
    return 200, {**headers, **(extra or {})}, wire([cdx.FIELDS, *rows])


def warm(q, replies, *, writer=True):
    first, second = q.ready(2)
    window, opened = fake(q, [1, page(1), 1, page(1), *replies])
    window.header_ready = lambda: writer
    for row in (first, second):
        assert service.run_one(q, window, row, q.current(row)) == "empty"
        old = decode(record(q, row["id"])["result"])
        with database(window.path) as db:
            assert "pagination" not in old and http.replay(db, old) == old
    with database(window.path) as db:
        assert http.page_status(db)["calibrated"]
    assert sum("showNumPages" in url for url in opened) == 2
    return window, opened


def four_targets(tmp_path):
    # Two calibration requests and two follow-ups need four actual sites.
    raw = b"https://one.com/ https://two.org/ https://three.com/ https://four.org/\n" + b" " * 2200
    return planned(tmp_path, raw)[2]


def test_one_request_after_independent_calibration_and_legacy_awards(tmp_path):
    cfg, box, q, _ = planned(tmp_path)
    target = q.ready(3)[2]
    window, opened = warm(q, [page(1, observation(target, "403", "text/plain"))])
    assert service.run_one(q, window, target, q.current(target)) == "witness"
    assert len(opened) == 6 and "page=0" in opened[-1]  # once for robots, five CDX
    result = decode(record(q, target["id"])["result"])
    assert result["pagination"] == http.PAGE_MODE and len(result["request_ids"]) == 1
    assert result["reported_pages"] == result["completed_pages"] == 1
    with database(window.path) as db:
        assert http.replay(db, result) == result and http.page_status(db)["header_queries"] == 1
    assert window.query(target, q.current(target), lambda: None) == result and len(opened) == 6
    assert awards.settle(box, cfg, q, window.path, limit=8)["net"] == 1
    assert current(box.root).keys() == {(target["hostname"], target["year"])}
    assert awards.settle(box, cfg, q, window.path, limit=8) is None


def test_missing_header_goes_counted_reusing_first_page_then_disarms(tmp_path):
    q = four_targets(tmp_path)
    t, u = q.ready(4)[2:4]
    win, opened = warm(q, [page(None, observation(t)), 1, 1, page(None)])
    assert service.run_one(q, win, t, q.current(t)) == "witness"
    assert len(opened) == 7 and "showNumPages" in opened[-1]
    result = decode(record(q, t["id"])["result"])
    assert "pagination" not in result
    assert result["request_ids"][0] > result["request_ids"][1]
    with database(win.path) as db:
        assert http.replay(db, result) == result and not http.page_status(db)["calibrated"]
    assert service.run_one(q, win, u, q.current(u)) == "empty"
    assert len(opened) == 9 and "showNumPages" in opened[-2]
    with database(win.path) as db:
        assert http.page_status(db)["missing"] == 2


@pytest.mark.parametrize(
    "menu",
    [
        [page(2), page(1)],
        [page(2), page(2, ["20141126010203", "http://example.org/", "200", "text/plain", "-", "1"])],
        [page(0, ["19990101010101", "http://example.com/", "200", "text/plain", "-", "1"])],
        [page(1, extra={"x-cdx-num-pages": "2"})],
    ],
)
def test_conflicting_counts_or_year_or_duplicate_header_never_complete(tmp_path, menu):
    _, _, q, _ = planned(tmp_path)
    win, opened = warm(q, menu)
    t = q.ready(1)[0]
    assert service.run_one(q, win, t, q.current(t)) == "query_review"
    assert "query_scope_complete" not in decode(record(q, t["id"])["result"])


def test_every_page_even_after_empty_or_prior_hit_and_tamper_detection(tmp_path):
    cfg, box, q, _ = planned(tmp_path)
    t = q.ready(3)[2]
    win, opened = warm(q, [page(3), page(3, observation(t, "302")), page(3, observation(t))])
    assert service.run_one(q, win, t, q.current(t)) == "witness"
    result = decode(record(q, t["id"])["result"])
    assert len(opened) == 8 and len(result["request_ids"]) == 3
    assert result["first_witness"]["statuscode"] == "200"
    with database(win.path, write=True) as db:
        assert http.replay(db, result) == result
        with pytest.raises(ValueError, match="wrong annual receipt"):
            http.replay(db, dict(result, request_ids=list(reversed(result["request_ids"]))))
        key = result["request_ids"][0]
        meta = decode(db.execute("SELECT meta FROM annual_attempt WHERE id=?", (key,)).fetchone()[0])
        meta["cdx_pages"] = 1
        db.execute("UPDATE annual_attempt SET meta=? WHERE id=?", (wire(meta), key))
    with pytest.raises(ValueError, match="changed CDX page count"):
        awards.settle(box, cfg, q, win.path, limit=1)
    assert not current(box.root)


def test_zero_still_rechecked_and_writer_without_capability_never_uses_optimization(tmp_path):
    q = four_targets(tmp_path)
    win, opened = warm(q, [page(0), [], 0, []])
    t, u = q.ready(2)
    assert service.run_one(q, win, t, q.current(t)) == "empty"
    assert len(opened) == 7 and "page=0" in opened[-2] and "pageSize" not in opened[-1]
    result = decode(record(q, t["id"])["result"])
    with database(win.path) as db:
        assert http.replay(db, result) == result and result["reported_pages"] == 0
    win.header_ready = lambda: False
    assert service.run_one(q, win, u, q.current(u)) == "empty"
    assert len(opened) == 9 and "showNumPages" in opened[-2]


def test_cached_scalar_and_interrupted_target_survive_upgrade(tmp_path):
    _, _, q, _ = planned(tmp_path)
    win, opened = warm(
        q, [1, (503, {}, b""), (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"), page(1)]
    )
    t = q.ready(1)[0]
    win.header_ready = lambda: False
    assert service.run_one(q, win, t, q.current(t)) == "pending"
    original = win.clock()
    restart = http.Window(
        win.path,
        q.authority["id"],
        q.kind,
        "Creeperman",
        opener=win.opener,
        header_ready=lambda: True,
        clock=lambda: original + 120,
    )
    assert service.run_one(q, restart, t, q.current(t)) == "empty"
    result = decode(record(q, t["id"])["result"])
    assert "pagination" not in result and sum("showNumPages" in s for s in opened) == 3
    with database(win.path) as db:
        assert http.replay(db, result) == result


def test_writer_capability_requires_live_matching_authority(tmp_path):
    p = tmp_path / "writer.json"
    assert not service.writer_supports_pages(p, "A", 100)

    def good(**changes):
        save(p, {"at": 90, "state": "idle", "cdx_page_v1": True, "cdx_authority": "A", **changes}, replace=True)
        return service.writer_supports_pages(p, "A", 100)

    assert good() and good(state="consumed")
    assert not any(
        (good(state="error"), good(at=101), good(at=9), good(cdx_page_v1=False), good(cdx_authority="B"))
    )


def test_previous_scalar_always_wins_after_later_warmup(tmp_path):
    _, _, q, _ = planned(tmp_path)
    win, opened = warm(q, [])
    with database(q.path) as db:
        row = dict(db.execute("SELECT * FROM targets WHERE state='empty' ORDER BY id LIMIT 1").fetchone())
    original = decode(row["result"])
    assert win.query(row, q.current(row), lambda: None) == original
    assert len(opened) == 5


def test_scalar_conflict_disarms_and_quarantines_without_skipping_pages(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t = q.ready(1)[0]
    win, opened = fake(q, [1, page(2, observation(t))])
    win.header_ready = lambda: True
    assert service.run_one(q, win, t, q.current(t)) == "query_review"
    with database(win.path) as db:
        assert http.page_status(db)["conflict"] == 1 and not http.page_status(db)["calibrated"]


def test_runtime_error_on_200_is_not_a_complete_page(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t = q.ready(1)[0]
    win, _ = fake(q, [1, page(1, extra={"X-Archive-Wayback-Runtime-Error": "private-response"})])
    assert service.run_one(q, win, t, q.current(t)) == "pending"
    with database(win.path) as db:
        meta = decode(db.execute("SELECT meta FROM annual_attempt ORDER BY id DESC LIMIT 1").fetchone()[0])
        assert meta["state"] == "cdx_runtime_error" and "private-response" not in repr(meta)
        assert not http.page_status(db)["matched"]


def test_old_writer_reappears_mid_query_reuse_page_and_publish_old_shape(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t = q.ready(3)[2]
    win, opened = warm(q, [page(1, observation(t)), 1])
    replies = iter([True, False])
    win.header_ready = lambda: next(replies)
    assert service.run_one(q, win, t, q.current(t)) == "witness"
    result = decode(record(q, t["id"])["result"])
    assert "pagination" not in result and len(opened) == 7 and "showNumPages" in opened[-1]
    with database(win.path) as db:
        assert http.replay(db, result) == result


def test_empty_intermediate_page_and_recovery_after_429_preserve_existing_costs(tmp_path):
    _, _, q, _ = planned(tmp_path)
    t = q.ready(3)[2]
    win, opened = warm(
        q,
        [
            page(2),
            (429, {"Retry-After": "432"}, b""),
            (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
            page(2, observation(t)),
        ],
    )
    stamp = win.clock()
    assert service.run_one(q, win, t, q.current(t)) == "pending"
    assert win.ready()["next_epoch"] >= stamp + 432
    assert service.run_one(q, win, t, q.current(t)) == "pending"
    assert len(opened) == 7
    again = http.Window(
        win.path,
        q.authority["id"],
        q.kind,
        "Creeperman",
        opener=win.opener,
        header_ready=lambda: True,
        clock=lambda: stamp + 520,
    )
    assert service.run_one(q, again, t, q.current(t)) == "witness"
    assert opened[-1] == opened[-3] and len(opened) == 9
    result = decode(record(q, t["id"])["result"])
    assert result["pagination"] == http.PAGE_MODE and result["request_ids"] == [5, 7]
    with database(win.path) as db:
        assert http.replay(db, result) == result
        assert db.execute("SELECT sum(requests) FROM annual_attempt").fetchone()[0] == 9
