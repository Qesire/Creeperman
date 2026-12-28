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


def test_concurrent_slots_share_only_rules_acknowledged_before_claim():
    from types import SimpleNamespace
    from creeperman.d140.http_memory import Memory

    origin = "https://library.example.org/robots.txt"
    url = "https://library.example.org/index"
    one = Memory()
    two = Memory(shared=one)
    transfer = SimpleNamespace(url=url, agent="test", clock=lambda: 16, cost={})
    key = origin, transfer.agent

    def commit(owner, attempt, at, late=False):
        spec = dict(at=at, until=20)
        owner.pending["rules"] = (key, spec, None, {})
        owner.commit(dict(attempt_id=attempt, cost=dict(rules_saved=spec, unknown=False),
                          outcome="complete"), {"late": late})

    one.before_claim(replay=False)
    two.before_claim(replay=False)
    commit(one, "late", 14, late=True)
    assert not two.rules
    commit(one, "first", 11)
    # A sibling's in-flight or recovered claim predates this ACK.
    assert two.rule(transfer, origin) is None
    two.before_claim(replay=True)
    assert two.rule(transfer, origin) is None
    two.before_claim(replay=False)
    assert two.rule(transfer, origin) == (None, {})
    assert transfer.cost["rules_from"] == "first"
    assert two.pending is not one.pending and two.metadata is not one.metadata
    commit(one, "newer", 15)
    commit(two, "slow_report", 12)
    assert two.rule(transfer, origin) is None
    two.before_claim(replay=False)
    assert two.rule(transfer, origin) and transfer.cost["rules_from"] == "newer"
    transfer.agent = "other"
    assert two.rule(transfer, origin) is None
    transfer.agent, transfer.clock = "test", lambda: 20
    assert two.rule(transfer, origin) is None


def test_identical_fresh_replies_do_not_invalidate_an_earlier_safe_snapshot():
    from types import SimpleNamespace
    from creeperman.d140.http_memory import Memory

    url = "https://example.org/robots.txt"
    first, key = Memory(), (url, "test")
    sibling = Memory(shared=first)
    first.before_claim(replay=False)
    for n in range(2):
        spec = dict(at=10+n, until=20+n, status=200, sha256="a"*64)
        first.pending["rules"] = (key, spec, None, {})
        first.commit(dict(attempt_id=str(n), cost=dict(rules_saved=spec, unknown=False),
                          outcome="complete"), {"late": False})
        if n == 0:
            sibling.before_claim(replay=False)
    request = SimpleNamespace(url=url, agent="test", clock=lambda: 16, cost={})
    assert sibling.rule(request, url) == (None, {})
    assert request.cost["rules_from"] == "0" and request.rules_expiry == 20


@pytest.mark.parametrize("expires", [False, True])
def test_slow_permissive_reply_cannot_replace_a_newer_denial_even_after_expiry(expires):
    from types import SimpleNamespace
    from creeperman.d140.http_memory import Memory

    url = "https://example.org/robots.txt"
    first, key = Memory(), (url, "test")
    worker = Memory(shared=first)
    first.before_claim(replay=False)
    request = SimpleNamespace(url=url, agent="test", clock=lambda: 17, cost={})

    def confirm(at, until, policy):
        spec = dict(at=at, until=until, status=200, sha256=sha(policy))
        first.pending["rules"] = (key, spec, policy, {})
        first.commit(dict(attempt_id=str(at), cost=dict(rules_saved=spec, unknown=False),
                          outcome="complete"), {"late": False})

    from creeperman.d140.common import fingerprint as sha
    if expires:
        confirm(15, 16, "deny")
        worker.before_claim(replay=False)
        assert worker.rule(request, url) is None
    else:
        confirm(10, 30, "deny")
        confirm(14, 34, "deny")
    confirm(12, 50, "allow")
    worker.before_claim(replay=False)
    if expires:
        assert worker.rule(request, url) is None
    else:
        assert worker.rule(request, url)[0] == "deny" and request.cost["rules_from"] == "10"


@pytest.mark.parametrize("headers", [{"cache-control": "no-store"}, {"cache-control": "max-age=0"}, {"vary": "*"}])
def test_uncacheable_policy_invalidates_permission_across_slots(headers):
    from types import SimpleNamespace
    from creeperman.d140.http_memory import Memory

    a = Memory()
    b = Memory(shared=a)
    a.before_claim(replay=False)
    b.before_claim(replay=False)
    origin = "https://library.example.org/robots.txt"
    tx = SimpleNamespace(url=origin, clock=lambda: 10, observation_clock=lambda: 10,
                         agent="test", grant={"expires_at": 200}, cost={"unknown": False})
    a.remember(tx, origin, "allow", {}, 200, b"existing", 9)
    a.commit({"attempt_id": "first", "cost": tx.cost, "outcome": "complete"}, {"late": False})
    assert a.rules
    tx.clock = tx.observation_clock = lambda: 14
    tx.cost = {}
    b.remember(tx, origin, "deny", headers, 200, b"not for caching", 13)
    assert not b.pending and not b.rules
    a.before_claim(replay=False)
    assert a.rule(tx, origin) is None
