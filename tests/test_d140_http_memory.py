"""Reconcile actual request costs across old RetryMetadata and fresh HTTP permissions."""
import pytest

pytest.importorskip("zstandard")

from d140_document_support import Documents, edition
from d140_support import Fleet, cdx, responses

from creeperman.d140.common import database, decode, uid

MISSING = 404, {}, b""


def test_reuse_per_path_and_paid_receipt_validation(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    raw = cdx()
    for i in range(2):
        f.enqueue(raw + (i * b"\n"), name=str(i), online=True)
    w = f.restart(reuse_http=True, opener=responses(MISSING, (200, {}, raw), (200, {}, raw+b"\n")))
    first = w.tick()
    assert first["cost"]["requests"] == 2 and first["state"] == "complete"
    f.now += 1
    real = f.central.report_batch
    def report(node, body):
        assert body["cost"]["rules_from"] == first["attempt_id"]
        for changed in ({"rules_from": uid()}, {"requests": 0}):
            with pytest.raises(ValueError):
                real(node, {**body, "cost": {**body["cost"], **changed}})
        return real(node, body)
    monkeypatch.setattr(f.central, "report_batch", report)
    assert w.tick()["state"] == "complete"
    with database(f.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 3


def test_recheck_rules_against_each_path(tmp_path):
    f = Fleet(tmp_path)
    f.enqueue(cdx(), name="first", online=True)
    f.enqueue(cdx("next.org"), name="second", online=True)
    rules = b"User-agent: *\nDisallow: /indexes/second"
    w = f.restart(reuse_http=True, opener=responses((200, {}, rules), (200, {}, cdx())))
    assert w.tick()["state"] == "complete"
    f.now += 1
    denied = w.tick()
    assert denied["reason"] == "robots_denied" and denied["cost"]["requests"] == 0


@pytest.mark.parametrize("headers", [
    {"Vary": "*"}, {"Vary": "accept"}, {"Cache-Control": "no-store"}, {"Cache-Control": "no-cache"},
    {"Cache-Control": "max-age=1"}, {"Age": "60", "Cache-Control": "max-age=30"},
    {"Set-Cookie": "fixture"},
])
def test_expired_and_private_responses_are_retrieved_again(tmp_path, headers):
    f = Fleet(tmp_path)
    f.enqueue(cdx(), online=True)
    f.enqueue(cdx("next.org"), name="second", online=True)
    w = f.restart(reuse_http=True, opener=responses((200, headers, b"User-agent: *\nAllow: /"),
        (200, {}, cdx()), MISSING, (200, {}, cdx("next.org"))))
    assert w.tick()["state"] == "complete"
    f.now += 2
    other = w.tick()
    assert other["state"] == "complete" and other["cost"]["requests"] == 2


@pytest.mark.parametrize("status", [500, 502])
def test_retry_metadata_bound_to_committed_ocr_500(tmp_path, status):
    f = Documents(tmp_path)
    raw = b"A line http://example.com/report\n" + b" " * 2400
    task, md = edition(tmp_path, raw)
    f.submit(task)
    retry = [] if status == 500 else [(200, {}, md)]
    w = f.restart(reuse_http=True, opener=responses(MISSING, (200, {}, md), (status, {}, b""),
                                                    *retry, (200, {}, raw)))
    failed = w.tick()
    assert failed["state"] == "retry" and len(w.http_memory.metadata) == (status == 500)
    assert w.tick()["state"] == "waiting"
    f.now += 65
    result = w.tick()
    assert result["state"] == "complete" and not w.http_memory.metadata
    assert result["cost"]["requests"] == (1 if status == 500 else 2)
    if status == 500:
        assert result["cost"]["metadata_from"] == result["cost"]["rules_from"] == failed["attempt_id"]
