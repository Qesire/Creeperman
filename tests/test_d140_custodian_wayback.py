"""Authenticated IA availability statements always use the native capture year."""
from __future__ import annotations

from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import custodian_awards as ca
from creeperman.d140.common import wire
from test_d140_custodian_awards import acquired, drain, enqueue
from test_d140_local import current, start

URL = "https://archive.org/wayback/available?url=http%3A%2F%2Fsite.com%2F&timestamp=20000101"
CAPTURE = "19991231193004"
ORIGINAL = "http://www.site.com:80/"
CLOSEST = {"available": True, "status": "200", "url": "http://web.archive.org/web/" + CAPTURE + "/" + ORIGINAL,
           "timestamp": CAPTURE}
RESPONSE = {"url": "http://site.com/", "timestamp": "20000101", "archived_snapshots": {"closest": CLOSEST}}


def build(box, cfg, row=RESPONSE, *, url=URL, wanted=None):
    data = row if isinstance(row, bytes) else wire(row)
    receipt = acquired(data, url)
    plan = ca.propose(box, cfg, profile="ia-wayback", original=data, receipt=receipt,
                      reviewer="snapshot reviewer", wanted=wanted)
    return plan, receipt


def test_wayback_uses_actual_capture_not_request_date_or_alias(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    plan, receipt = build(box, cfg)
    assert plan == build(box, cfg, wanted=[("www.site.com", 1999)])[0]
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 1
    assert not ca.paths(box).exists()
    for key in (("site.com", 1999), ("www.site.com", 2000)):
        with pytest.raises(ca.ResearchOnly):
            build(box, cfg, wanted=[key])
    assert enqueue(box, cfg, plan, receipt)["state"] == "queued"
    result = drain(box, cfg)
    assert result["profile"] == "ia-wayback" and result["net"] == 1
    assert enqueue(box, cfg, plan, receipt)["state"] == "settled" and not drain(box, cfg)
    ledger = current(box.root)
    assert set(ledger) == {("www.site.com", 1999)}
    row = ledger["www.site.com", 1999]
    assert row["original_url"] == ORIGINAL and row["verification_receipt"] == receipt
    assert row["date_semantics"] == "wayback_closest_capture_timestamp"
    assert row["record_locator"] == "json:/archived_snapshots/closest"
    evidence = row["evidence"]
    assert evidence["capture_timestamp"] == CAPTURE and evidence["capture_status"] == "200"
    assert evidence["field_provenance"]["snapshot_url"] == CLOSEST["url"]
    assert ca.preview(box, cfg, plan)["current_a"] == 1


def test_wayback_missing_contradictory_or_cross_site_returns_are_not_captures(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    for changed in ({"available": False}, {"available": 1}, {"status": "404"}, {"status": None},
                    {"url": "https://web.archive.org.evil.com/web/" + CAPTURE + "/" + ORIGINAL},
                    {"url": "https://web.archive.org/web/" + CAPTURE + "/http://other.com/"},
                    {"url": "https://web.archive.org/web/" + CAPTURE + "/http://user@www.site.com/"},
                    {"timestamp": "19991231193005"}, {"timestamp": CAPTURE[:8]}, {"timestamp": None}):
        row = deepcopy(RESPONSE)
        row["archived_snapshots"]["closest"].update(changed)
        with pytest.raises(ValueError):
            build(box, cfg, row)
    data = wire(RESPONSE)
    for bad in (data.replace(CAPTURE.encode(), b"20140101100000"),
                data.replace(CAPTURE.encode(), b"19990230100000"),
                data.replace(b'"available":true', b'"available":false,"available":true'),
                {**RESPONSE, "timestamp": "19991231"}, {**RESPONSE, "url": "http://other.com/"},
                {**RESPONSE, "archived_snapshots": {}}):
        with pytest.raises(ValueError):
            build(box, cfg, bad)
    for bad in (URL.replace("archive.org", "archive.org.invalid"), URL.replace("https:", "http:"),
                URL + "&timestamp=20000101", URL + "&other=1", URL.replace("site.com", "other.com")):
        with pytest.raises(ValueError):
            build(box, cfg, url=bad)
    assert not ca.next_request(box) and not current(box.root)
