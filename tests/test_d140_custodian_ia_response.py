"""Retained CDX response outcome and native snapshot identity remain distinct."""
from __future__ import annotations

from copy import deepcopy

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import custodian_awards as ca, custodian_ia_response
from creeperman.d140.common import wire
from test_d140_custodian_awards import acquired, drain, enqueue, fence
from test_d140_custodian_ia_cdx import HEADER, QUERY, ROW, build as strict
from test_d140_local import current, start

REDIRECT = [*ROW[:2], "302", "httpd/unix-directory", *ROW[4:]]


def propose(box, cfg, *rows, url=QUERY, header=HEADER, wanted=None):
    body = wire([header, *rows])
    receipt = acquired(body, url)
    plan = ca.propose(box, cfg, profile="ia-cdx-response", original=body, receipt=receipt,
                      reviewer="archive response auditor", wanted=wanted)
    return plan, receipt


def test_redirect_credits_only_returning_host_and_preserves_status(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    with pytest.raises(ca.ResearchOnly):
        strict(box, cfg, REDIRECT)
    header = HEADER + ["redirect"]
    url = QUERY.replace("length", "length,redirect")
    response = [*REDIRECT, "https://other.com/"]
    for key in (("other.com", 1999), ("site.com", 1999)):
        with pytest.raises(ca.ResearchOnly):
            propose(box, cfg, response, url=url, header=header, wanted=[key])
    plan, receipt = propose(box, cfg, response, url=url, header=header)
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 1
    altered = deepcopy(plan)
    altered["entries"][0]["hostname"] = "other.com"
    with pytest.raises(ValueError):
        ca.preview(box, cfg, altered)
    assert enqueue(box, cfg, plan, receipt)["state"] == "queued"
    ca.set_enabled(box, False, profile="ia-cdx-response", fence=fence)
    assert not drain(box, cfg)
    assert {"ia-cdx", "ia-wayback"} <= ca._active(box)
    ca.set_enabled(box, True, profile="ia-cdx-response", fence=fence)
    result = drain(box, cfg)
    assert result["profile"] == "ia-cdx-response" and result["net"] == 1
    assert not drain(box, cfg) and enqueue(box, cfg, plan, receipt)["state"] == "settled"
    ledger = current(box.root)
    assert set(ledger) == {("www.site.com", 1999)}
    row = ledger["www.site.com", 1999]
    assert row["verification_receipt"]["http"] == 200
    assert row["original_url"] == ROW[1]
    evidence = row["evidence"]
    assert evidence["capture_status"] == "302" and evidence["capture_mimetype"] == "httpd/unix-directory"
    assert evidence["field_provenance"]["index_record"]["redirect"] == "https://other.com/"
    assert evidence["field_provenance"]["response_rank"] == 1


def test_retained_rank_and_cursor_do_not_require_fetch_or_reassign_year(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    missing = [*ROW[:2], "-", "-", *ROW[4:]]
    error = [*ROW[:2], "404", *ROW[3:]]
    plain = [*ROW[:3], "text/plain", *ROW[4:]]
    for sequence in ((missing,), (missing, error), (missing, error, REDIRECT), (missing, error, REDIRECT, plain)):
        plan, _ = propose(box, cfg, *sequence, [], ["resume"], url=QUERY + "&showResumeKey=true")
        assert plan["entries"][0]["line"] == len(sequence)
    no_length = QUERY.replace(",length", "") + "&showResumeKey=true"
    plan, _ = propose(box, cfg, REDIRECT[:-1], url=no_length, header=HEADER[:-1])
    assert plan["entries"][0]["hostname"] == "www.site.com"
    with pytest.raises(ca.ResearchOnly):
        propose(box, cfg, missing[:-1], url=no_length, header=HEADER[:-1])
    for args in ((REDIRECT, [], ["resume"]), (REDIRECT, []), (REDIRECT, ["bad"])):
        with pytest.raises(ValueError):
            propose(box, cfg, *args)
    with pytest.raises(ValueError):
        propose(box, cfg, REDIRECT, [], [""], url=QUERY + "&showResumeKey=true")
    with pytest.raises(ValueError):
        propose(box, cfg, REDIRECT, url=QUERY + "&showResumeKey=true&showResumeKey=true")
    assert not current(box.root)


def test_response_rejects_bad_or_unbound_facts_before_review(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    for i, value in ((0, "19990231000000"), (0, "20140201000000"), (1, "http://other.com/"),
                     (1, "http://www.site.com@other.com/"), (1, "file:///www.site.com"),
                     (2, "700"), (2, "2xx"), (4, "not-a-digest"), (5, "-1")):
        bad = list(REDIRECT)
        bad[i] = value
        with pytest.raises(ca.ResearchOnly):
            propose(box, cfg, bad)
    with pytest.raises(ValueError):
        propose(box, cfg, REDIRECT, url=QUERY.replace("web.archive.org", "archive.org"))
    with pytest.raises(ValueError):
        propose(box, cfg, REDIRECT, url=QUERY.replace("original", "redirect"))
    with pytest.raises(ValueError):
        propose(box, cfg, REDIRECT, header=HEADER + ["timestamp"])
    with pytest.raises(ValueError):
        propose(box, cfg, [*REDIRECT[:-1], 47])
    assert not ca.next_request(box) and not current(box.root)


def test_domain_request_binds_only_explicit_chosen_subdomains():
    domain = QUERY.replace("http%3A%2F%2Fsite.com%2F", "%2A.site.com")
    sub = [ROW[0], "http://pages.site.com:80/view", *ROW[2:]]
    foreign = [ROW[0], "http://pages.longsite.com/view", *ROW[2:]]
    rows = custodian_ia_response._observations(wire([HEADER, sub, foreign]), domain)
    assert set(rows) == {("pages.site.com", 1999)}
