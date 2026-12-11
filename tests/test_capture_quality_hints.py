"""Replay hints affect review routing, never source qualification or settlement."""
from contextlib import closing
import json

import pytest

from creeperman import source_capture_evidence
from creeperman.cdx import FIELDS
from creeperman.core import canonical
from creeperman.source_capture_evidence import export
from creeperman.source_settlement import Coordinator

from test_source_capture_evidence import CAPTURE, Capture, lane, pending_result
from test_source_settlement import configured  # noqa: F401


HINT = "possible_placeholder_or_parking"
GUIDE = b"<title>Server administration guide</title><body>How to replace the Apache test page.</body>"
DEFAULT = b"<title>Apache Test Page</title><body>The server is working.</body>"
SOFT_ERROR = b"<title>404 Not Found</title><body>The Apache test page is unavailable.</body>"


class BodyCapture(Capture):
    def __init__(self, body):
        super().__init__()
        self.body = body

    def fetch(self, endpoint, params):
        self.calls.append((endpoint, params))
        meta = {"state": "received", "requests": 1, "http_status": 200, "truncated": False}
        if "cdx" in endpoint:
            return meta, canonical([FIELDS, [CAPTURE, params["url"], "200", "text/html", "-",
                                             str(len(self.body))]])
        url = endpoint.split("id_/", 1)[1]
        return {**meta, "headers": {"memento-datetime": "Mon, 01 Jan 1996 00:00:00 GMT",
            "link": f'<{url}>; rel="original"', "content-type": "text/html"}}, self.body


def complete_replays(evidence, count=1):
    assert evidence.tick()["screen"]["enqueued"] == count
    for _ in range(2 * count):
        report = evidence.tick()
    return report


@pytest.mark.parametrize("body,flags,disposition", [
    (GUIDE, [HINT], "ready_for_review"),
    (DEFAULT, [HINT], "ready_for_review"),
    (SOFT_ERROR, ["soft_http_error", HINT], "replay_quality_review"),
])
def test_placeholder_hint_routes_to_review_without_qualifying_the_page(
        configured, tmp_path, body, flags, disposition):
    config, pointer, prior = configured
    pointer_before = pointer.read_bytes()
    capture = BodyCapture(body)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        pending_result(coordinator, ["new.com"])
        assert complete_replays(evidence)["targets"] == {disposition: 1}
        saved = json.loads(evidence.db.execute("SELECT evidence FROM targets").fetchone()[0])
        receipt = json.loads(evidence.db.execute(
            "SELECT receipt FROM attempts WHERE state='replay_review'").fetchone()[0])
        assert saved["replay"]["quality_flags"] == receipt["quality_flags"] == flags
        before = list(evidence.db.iterdump())
        calls = list(capture.calls)

        out = tmp_path / "review.jsonl"
        assert export(evidence.state, out)["dispositions"] == {disposition: 1}
        row = json.loads(out.read_bytes())
        assert row["replay"]["quality_flags"] == flags
        assert row["validation_status"] == "pending_review"
        assert row["replay"]["qualification"] == "review_required"
        assert row["source_ref"] == saved["source_ref"]
        assert row["replay_ref"] == receipt["response_ref"] == saved["replay_ref"]
        assert evidence.store.get_local_bytes(row["replay_ref"], limit=len(body)) == body
        assert list(evidence.db.iterdump()) == before
        assert capture.calls == calls
        assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert pointer.read_bytes() == pointer_before and prior.read_bytes() == b""


@pytest.mark.parametrize("body,stored_flags,expected_flags,disposition", [
    (GUIDE, ["soft_http_error"], [HINT], "ready_for_review"),
    (SOFT_ERROR, [HINT], ["soft_http_error", HINT], "replay_quality_review"),
])
def test_export_rechecks_body_instead_of_trusting_changed_flags(
        configured, tmp_path, body, stored_flags, expected_flags, disposition):
    config, _, _ = configured
    capture = BodyCapture(body)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, capture)) as evidence:
        pending_result(coordinator, ["new.com"])
        complete_replays(evidence)
        receipts = list(evidence.db.execute("SELECT id,receipt FROM attempts ORDER BY id"))
        saved = json.loads(evidence.db.execute("SELECT evidence FROM targets").fetchone()[0])
        saved["replay"]["quality_flags"] = stored_flags
        with evidence.db:
            evidence.db.execute("UPDATE targets SET state='ready_for_review',evidence=?",
                                (canonical(saved).decode(),))
        before = list(evidence.db.iterdump())
        calls = list(capture.calls)

        out = tmp_path / "rechecked.jsonl"
        assert export(evidence.state, out)["dispositions"] == {disposition: 1}
        row = json.loads(out.read_bytes())
        assert row["replay"]["quality_flags"] == expected_flags
        assert row["validation_status"] == "pending_review"
        assert evidence.store.get_local_bytes(row["replay_ref"], limit=len(body)) == body
        assert list(evidence.db.execute("SELECT id,receipt FROM attempts ORDER BY id")) == receipts
        assert list(evidence.db.iterdump()) == before
        assert capture.calls == calls


def test_unknown_replay_quality_flag_still_requires_quality_review(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    original = source_capture_evidence.replay_result

    def classify_with_additional_condition(*args, **kwargs):
        result = original(*args, **kwargs)
        if result.get("state") == "replay_review":
            result["quality_flags"].append("unclassified_replay_warning")
        return result

    monkeypatch.setattr(source_capture_evidence, "replay_result", classify_with_additional_condition)
    with closing(Coordinator(config)) as coordinator, closing(
            lane(tmp_path, config, BodyCapture(GUIDE))) as evidence:
        pending_result(coordinator, ["new.com"])
        assert complete_replays(evidence)["targets"] == {"replay_quality_review": 1}
        out = tmp_path / "unknown-flag.jsonl"
        assert export(evidence.state, out)["dispositions"] == {"replay_quality_review": 1}
        row = json.loads(out.read_bytes())
        assert row["replay"]["quality_flags"] == [HINT, "unclassified_replay_warning"]
        assert row["validation_status"] == "pending_review"


def test_shared_body_with_placeholder_hint_keeps_attribution_review(configured, tmp_path):
    config, _, _ = configured
    body = b"<title>Apache Test Page</title><body>" + b"Shared server configuration documentation. " * 8 + b"</body>"
    hosts = ["mirror1.com", "mirror2.com", "mirror3.com"]
    with closing(Coordinator(config)) as coordinator, closing(
            lane(tmp_path, config, BodyCapture(body))) as evidence:
        pending_result(coordinator, hosts)
        assert complete_replays(evidence, len(hosts))["targets"] == {"ready_for_review": 3}
        before = list(evidence.db.iterdump())
        out = tmp_path / "shared.jsonl"
        assert export(evidence.state, out)["dispositions"] == {"replay_attribution_review": 3}
        rows = [json.loads(raw) for raw in out.read_bytes().splitlines()]
        assert all(row["replay"]["quality_flags"] == [HINT] for row in rows)
        assert all(row["shared_replay"]["distinct_hosts"] == 3 for row in rows)
        assert all(row["validation_status"] == "pending_review" for row in rows)
        assert list(evidence.db.iterdump()) == before
