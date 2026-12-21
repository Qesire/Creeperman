from contextlib import contextmanager
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition, source

from creeperman.d140 import native, periodical_feedback as feedback
from creeperman.d140.common import database, decode, fingerprint, wire


RAW = b"http://example.org/path"


def collect(fleet, index, *, valid=False):
    hit, md = edition(fleet.root, RAW, item=f"issue-{index}", date="1999-06-01" if valid else "2000")
    fleet.submit(hit)
    event = fleet.collect(md, RAW)
    assert event["state"] == ("complete" if valid else "blocked")
    fleet.now += 1
    return event


def project(fleet, *, owner="fixture", **kwargs):
    return feedback.refresh(fleet.root / "cache.sqlite", fleet.central.path, owner, fleet.central.kind,
                            fleet.root / "diagnostics.json", now=fleet.now, **kwargs)


def test_controller_feedback_uses_configured_paths_and_never_submits_work(tmp_path):
    fleet = Documents(tmp_path)
    events = [collect(fleet, i, valid=i == 2) for i in range(3)]
    fleet.submit(source("text"))
    fleet.collect(b"text")
    cfg = tmp_path / "front.json"
    cfg.write_bytes(wire(dict(role="frontier", data_kind=fleet.central.kind, state="frontier")))
    controller = SimpleNamespace(fcfg=cfg, node=SimpleNamespace(kind=fleet.central.kind),
                                 status=tmp_path / "status", owner={"authority": "fixture"})
    with database(fleet.central.path) as db:
        before = [tuple(row) for row in db.execute("SELECT * FROM attempts ORDER BY rowid")]
    result = feedback.tick(controller)
    assert (tmp_path / "periodical-feedback.sqlite").is_file()
    data = decode((tmp_path / "periodical-diagnostics.json").read_bytes())
    assert result == dict(state="published", cursor=4, target=4, attempts=3, pending=False,
                          awaiting_report=0, open_tickets=1, leased_tickets=0, sha256=fingerprint(data))
    assert data["schema"] == feedback.SCHEMA and data["authority"] == "fixture"
    assert sum(c["requests"] for c in data["counts"]) == sum(e["cost"]["requests"] for e in events)
    assert sum(c["bytes"] for c in data["counts"]) == sum(e["cost"]["bytes"] for e in events)
    assert data["recent"]["by_parser"] == []  # fixture clock is far outside the last 24 UTC hour buckets
    ticket, = data["tickets"]
    assert ticket["observed"]["attempts"] == 2
    assert ticket["observed"]["category"] == "publication"
    assert ticket["observed"]["parser_version"] == native.version("periodical")
    assert ticket["network"] is ticket["requeue"] is ticket["settlement"] is False
    assert feedback.tick(controller)["attempts"] == 3
    with database(fleet.central.path) as db:
        assert before == [tuple(row) for row in db.execute("SELECT * FROM attempts ORDER BY rowid")]


def test_late_attempt_is_counted_once_and_does_not_block_later_reports(tmp_path):
    fleet = Documents(tmp_path)
    first = collect(fleet, 1)
    collect(fleet, 2, valid=True)
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE attempts SET reported=NULL WHERE attempt_id=?", (first["attempt_id"],))
    page = project(fleet, limit=1)
    assert page["cursor"] == 1 and page["pending"] and page["awaiting_report"] == 1
    page = project(fleet, limit=1)
    assert page["cursor"] == 2 and not page["pending"] and page["attempts"] == 1
    with database(fleet.central.path, write=True) as db:
        db.execute("UPDATE attempts SET reported=?,late=1 WHERE attempt_id=?", (fleet.now, first["attempt_id"]))
    for _ in range(2):
        done = project(fleet, limit=1)
        assert done["attempts"] == 2 and done["awaiting_report"] == 0
    current = decode((tmp_path / "diagnostics.json").read_bytes())
    assert {r["category"] for r in current["recent"]["by_parser"]} == {"complete", "late"}
    assert current["tickets"][0]["deliverable"] == "inspect_lease_timing"
    with pytest.raises(ValueError, match="identity mismatch"):
        project(fleet, owner="another")
    with database(tmp_path / "cache.sqlite", write=True) as db:
        db.execute("UPDATE progress SET anchor='different'")
    with pytest.raises(ValueError, match="different Frontier"):
        project(fleet)


def test_claim_freezes_observations_and_retry_only_renews_the_offline_ticket(tmp_path):
    fleet = Documents(tmp_path)
    collect(fleet, 1)
    project(fleet)
    cache = tmp_path / "cache.sqlite"
    one = feedback.claim(cache, "workerA", now=fleet.now, seconds=5)
    assert one["observed"]["attempts"] == 1
    assert feedback.claim(cache, "workerB", now=fleet.now) is None
    collect(fleet, 2)
    report = project(fleet)
    assert report["open_tickets"] == report["leased_tickets"] == 1
    assert feedback.claim(cache, "workerB", now=fleet.now) is None
    fleet.now += 10
    two = feedback.claim(cache, "workerB", now=fleet.now, seconds=5)
    assert one["ticket"] == two["ticket"] and two["lease"] != one["lease"]
    assert one["observed"] == two["observed"]
    with pytest.raises(ValueError, match="superseded"):
        feedback.resolve(cache, one["ticket"], one["lease"], "a"*64, now=fleet.now)
    for _ in range(2):
        assert feedback.resolve(cache, two["ticket"], two["lease"], "b"*64, now=fleet.now)["state"] == "DONE"
    with pytest.raises(ValueError, match="conflicting"):
        feedback.resolve(cache, two["ticket"], two["lease"], "c"*64, now=fleet.now)
    three = feedback.claim(cache, "workerC", now=fleet.now)
    assert three["ticket"] != one["ticket"] and three["scope"] == one["scope"]
    assert three["observed"]["attempts"] == 1
    assert project(fleet)["attempts"] == 2


def test_idle_poll_does_not_rescan_attempt_history(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    collect(fleet, 1)
    with database(fleet.central.path, write=True) as db:
        db.execute("""WITH RECURSIVE seq(n) AS (VALUES(2) UNION ALL SELECT n+1 FROM seq WHERE n<12000)
            INSERT INTO attempts(attempt_id,task_id,reported,outcome,reason,requests,bytes,elapsed_ms)
            SELECT printf('%032x',n),task_id,reported,outcome,reason,requests,bytes,elapsed_ms
            FROM seq CROSS JOIN (SELECT * FROM attempts LIMIT 1)""")
    assert project(fleet, limit=10000)["pending"]
    assert project(fleet, limit=10000)["attempts"] == 12000
    readonly = feedback.portal.readonly

    @contextmanager
    def guarded(path):
        with readonly(path) as db:
            # A full scan needs at least one opcode per attempt.
            db.set_progress_handler(lambda: 1, 4000)
            yield db

    monkeypatch.setattr(feedback.portal, "readonly", guarded)
    assert project(fleet)["attempts"] == 12000
    ticket, = decode((tmp_path / "diagnostics.json").read_bytes())["tickets"]
    assert ticket["observed"]["attempts"] == 12000


def test_bound_paths_and_categories(tmp_path):
    fleet = Documents(tmp_path)
    with pytest.raises(ValueError, match="separate"):
        feedback.refresh(fleet.central.path, fleet.central.path, "fixture", fleet.central.kind,
                         tmp_path / "out.json", now=1)
    groups = {"invalid_or_restricted_edition": "legacy", "periodical_dark": "access",
              "periodical_ocr_private": "access", "periodical_ocr_checksum_mismatch": "integrity",
              "periodical_ocr_missing": "ocr", "periodical_metadata_invalid": "metadata",
              "source_http_500": "transport", "request_grant_exhausted": "grant"}
    for code, expected in groups.items():
        assert feedback.category("blocked", code) == expected
        assert feedback.category("blocked", code, unknown=True) == "unknown"
