import hashlib
import json
import pytest
from creeperman.recall_catalog import expand, timeout_recovery, read_timeout


def catalogue(*rows):
    raw = json.dumps({"response": {"docs": list(rows)}}).encode()
    return raw, dict(sha256=hashlib.sha256(raw).hexdigest(), count=len(rows),
                     url="https://archive.org/advancedsearch.php?q=sample")


def issue(name="issue.2", **opts):
    return dict({"identifier": name, "year": 1999, "date": "1999-03-01T00:00:00Z",
                 "collection": ["fav-private", "MySeries", "magazine_rack"]}, **opts)


def test_unlisted_series_and_casefolded_overlap():
    item = catalogue(issue("known"), issue(), issue("issue.3"))
    (name, series, proof), = expand([item, item], ["KNOWN", "Issue.3"])
    assert name == "issue.2" and series == "myseries"
    assert proof["year"] == 1999 and proof["doc_index"] == 1
    assert proof["query_sha256"] == item[1]["sha256"]
    assert "private" not in str(proof)


@pytest.mark.parametrize("change", [{"url": "https://example.invalid"}, {"count": 0}, {"sha256": "fake"}])
def test_quarantine_bad_search_result(change):
    raw, meta = catalogue(issue())
    with pytest.raises(ValueError):
        list(expand([(raw, dict(meta, **change))], []))


@pytest.mark.parametrize("row", [issue("../a"), issue("aux"), issue("com1.txt"), issue("x."),
                                  issue(date=""), issue(date="1998-07-01"), issue(year=2003),
                                  issue(is_dark=True), issue(collection=["inlibrary"]),
                                  issue(**{"access-restricted-item": True})])
def test_unusable_catalogue_row(row):
    assert not list(expand([catalogue(row)], []))


def test_retry_only_after_delay_and_only_transport_timeout():
    event = dict(id="issue-1", complete=False, at=100, rule="parallel-v2")
    log = ["issue-1.ocr ReadTimeout"]
    assert not timeout_recovery([event], log, 1899)
    assert timeout_recovery([event], log, 1900) == {"issue-1"}
    for later in [dict(event, complete=True), dict(event, failure="HTTP 503"),
                  dict(event, failure=""), dict(event, at=1801)]:
        assert not timeout_recovery([event, later], log, 1900)
    assert not timeout_recovery([event], log + ["issue-1.ocr response 429"], 1900)
    assert timeout_recovery([dict(event, failure="ReadTimeout")], [], 1900) == {"issue-1"}
    assert read_timeout(True) > read_timeout(False)

