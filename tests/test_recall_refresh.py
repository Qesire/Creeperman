from hashlib import sha256
import json
from urllib.parse import parse_qs, urlparse

import pytest
from creeperman.recall_refresh import TOPICS, query, merge_page, retry_once


def sample():
    docs = [{"identifier": k, "date": "1998-04", "year": 1998}
            for k in ("read", "Kept", "kept", "../escape", "wrong", "hidden", "restricted")]
    docs[4]["year"] = 1999
    docs[5]["is_dark"] = True
    docs[6]["access-restricted-item"] = "1"
    raw = json.dumps({"response": {"numFound": len(docs), "docs": docs}}).encode()
    return raw, dict(url=query("guides"), sha256=sha256(raw).hexdigest())


def test_preserve_new_catalogue_locator_and_skip_previous():
    raw, receipt = sample()
    row, = merge_page("guides", raw, receipt, {"READ"})
    assert row[0] == "Kept"
    assert row[2]["query_sha256"] == receipt["sha256"]
    assert row[2]["query_url"] == receipt["url"]
    assert row[2]["doc_index"] == 1
    assert merge_page("guides", raw, receipt, {"read", row[0]}) == []


@pytest.mark.parametrize("topic", TOPICS)
def test_queries_are_bounded_and_only_address_public_archive(topic):
    url = urlparse(query(topic))
    assert url.scheme == "https" and url.netloc == "archive.org"
    assert url.path == "/advancedsearch.php"
    p = parse_qs(url.query)
    assert p["rows"] == ["2500"]
    for required in ["1996 TO 2001", "NOT collection:inlibrary", "NOT access-restricted-item:true"]:
        assert required in p["q"][0]


def test_mismatched_results_or_receipt_rejected():
    raw, receipt = sample()
    with pytest.raises(ValueError):
        merge_page("trade", raw, receipt, set())
    with pytest.raises(ValueError):
        merge_page("guides", raw + b" ", receipt, set())
    with pytest.raises(ValueError):
        merge_page("guides", raw, dict(receipt, count=9), set())
    with pytest.raises(KeyError):
        query("https://outside.invalid/")


def test_recovered_timeout_cannot_reenter_fast_lane():
    events = [{"id": "r", "recovery": True}, {"id": "f", "recovery": False}]
    assert retry_once(events, {"r", "f", "older"}) == {"f", "older"}

