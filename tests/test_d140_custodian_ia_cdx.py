"""Returned CDX URLs identify host-years. Query aliases never manufacture a key."""
from __future__ import annotations

from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import custodian_awards as ca
from creeperman.d140.common import wire
from test_d140_custodian_awards import acquired, drain, enqueue, fence
from test_d140_local import current, start

HEADER = ["timestamp", "original", "statuscode", "mimetype", "digest", "length"]
QUERY = ("https://web.archive.org/cdx/search/cdx?url=http%3A%2F%2Fsite.com%2F&output=json"
         "&fl=timestamp,original,statuscode,mimetype,digest,length&from=1999&to=1999&limit=100")
ROW = ["19990610132209", "http://www.Site.com:80/", "200", "text/html", "A" * 32, "982"]


def build(box, cfg, *rows, url=QUERY, header=HEADER, wanted=None):
    body = wire([header, *rows])
    receipt = acquired(body, url)
    plan = ca.propose(box, cfg, profile="ia-cdx", original=body, receipt=receipt,
                      reviewer="retained index auditor", wanted=wanted)
    return plan, receipt


def test_cdx_replay_preserves_exact_url_and_private_writer(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    rows = [ROW[:2] + ["404"] + ROW[3:], ROW, ROW]
    plan, receipt = build(box, cfg, *rows)
    assert plan == build(box, cfg, *rows, wanted=[("www.site.com", 1999)])[0]
    assert [(r["hostname"], r["year"], r["line"]) for r in plan["entries"]] == [("www.site.com", 1999, 2)]
    with pytest.raises(ca.ResearchOnly):
        build(box, cfg, *rows, wanted=[("site.com", 1999)])
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 1
    assert not ca.paths(box).exists()
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, {**receipt, "sha256": "b" * 64})
    assert enqueue(box, cfg, plan, receipt)["state"] == "queued"
    ca.set_enabled(box, False, fence=fence, profile="ia-cdx")
    assert not drain(box, cfg) and not current(box.root)
    ca.set_enabled(box, True, fence=fence, profile="ia-cdx")
    result = drain(box, cfg)
    assert result["profile"] == "ia-cdx" and result["net"] == 1
    assert enqueue(box, cfg, plan, receipt)["state"] == "settled" and not drain(box, cfg)
    ledger = current(box.root)
    assert set(ledger) == {("www.site.com", 1999)}
    row = ledger["www.site.com", 1999]
    assert row["original_url"] == ROW[1] and row["parser_record_line"] == 2
    assert row["source_sha256"] == receipt["sha256"] and row["record_locator"] == "cdx-json:/2"
    assert row["verification_receipt"] == receipt
    assert ca.preview(box, cfg, plan)["current_a"] == 1


def test_cdx_can_prove_both_hosts_only_when_both_are_returned(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    bare = [ROW[0], "https://site.com/", *ROW[2:]]
    plan, _ = build(box, cfg, bare, ROW)
    assert {r["hostname"] for r in plan["entries"]} == {"site.com", "www.site.com"}
    plan, _ = build(box, cfg, ROW, url=QUERY.replace("site.com", "www.site.com"))
    assert [r["hostname"] for r in plan["entries"]] == ["www.site.com"]
    _, cfg, box = start(tmp_path / "filtered", cold=False, prior=[("www.same.org", 1999)])
    plan, _ = build(box, cfg, *([ROW[0], "http://" + h + "/", *ROW[2:]]
                               for h in ("same.org", "www.same.org")), url=QUERY.replace("site.com", "same.org"))
    result = ca.preview(box, cfg, plan)
    assert (result["qualified"], result["baseline"], result["current_a"], result["prospective_keys"]) == (2, 1, 1, 0)


def test_cdx_tamper_and_bad_shape_rejected_before_dispatch(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    plan, receipt = build(box, cfg, ROW)
    for field, changed in (("hostname", "site.com"), ("year", 1998), ("line", 7)):
        altered = deepcopy(plan)
        altered["entries"][0][field] = changed
        with pytest.raises(ValueError):
            ca.preview(box, cfg, altered)
    for field, changed in (("sha256", "b" * 64), ("bytes", receipt["bytes"] + 1), ("http", 404)):
        with pytest.raises(ValueError):
            ca.propose(box, cfg, profile="ia-cdx", original=wire([HEADER, ROW]),
                       receipt={**receipt, field: changed}, reviewer="auditor")
    for header, content in ((HEADER[:-1], ROW[:-1]), (HEADER[::-1], ROW),
                            (HEADER + ["digest"], ROW + [ROW[4]]), (HEADER, ROW[:-1])):
        with pytest.raises(ValueError):
            build(box, cfg, content, header=header)
    for url in (QUERY.replace("web.archive.org", "web.archive.org.example.com"),
                QUERY.replace("https://", "http://"), QUERY.replace("1999", "2014"),
                QUERY + "&output=json", QUERY + "&from=2001", QUERY + "&other=1",
                QUERY.replace("from=1999", "from=199912"), QUERY.replace("to=1999", "to=199903"),
                QUERY.replace("site.com", "other.com")):
        with pytest.raises(ValueError):
            build(box, cfg, ROW, url=url)
    assert not ca.next_request(box) and not current(box.root)


def test_cdx_core_window_and_capture_predicates(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    for i, value in ((0, "19990231000000"), (0, "1999"), (0, "20140101000000"), (0, "19980101000000"),
                     (1, "ftp://www.site.com/"), (1, "http://user@www.site.com/"),
                     (1, "http://www.site.com.invalid/"), (1, "http://www.site.com:99999/"),
                     (2, "302"), (3, "image/png"), (4, "-"), (5, "0"), (5, "-1")):
        row = list(ROW)
        row[i] = value
        with pytest.raises(ca.ResearchOnly):
            build(box, cfg, row)
    assert not ca.next_request(box) and not current(box.root)
