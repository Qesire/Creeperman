"""Bounded real scheduler and journal exercises, with no external HTTP."""
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager
import gzip
import io
from threading import Event
from urllib.parse import urlsplit

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import cli, directory_feed as feed
from creeperman.d140.acquire import Acquisition, Stop
from creeperman.d140.common import database, decode, MIB, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.publisher_pipeline import PacedWindow
from creeperman.d140.worker import Worker
from d140_support import responses

EDUCATION = b"""<title>May, 1999 | Education World</title>
<a href="/awards/past/r0599-03.shtml">One</a>
<a href="/awards/past/r0599-07.shtml">Two</a>"""
LSM = b'<a href="LSM.1999-08-30.gz">LSM.1999-08-30.gz</a>'
RULES = (404, {}, b"")
LOCATION = "https://www.educationworld.com/awards/past/r0599-06.shtml"


def setup(root):
    keys = ["education", "lsm"]
    providers = {k: dict(hosts=[urlsplit(feed.INDEXES[k]).hostname], window_seconds=3600,
                         interval_s=0, bytes=64*MIB, requests=24) for k in keys}
    opts = dict(workers={"d": ["discovery"], "a": ["text", "html"]}, consumer_id="pc",
                providers=providers, publisher=dict(reserve_bytes=0, claimants=["a"]),
                discovery=dict(node="d", low=2, high=4,
                               providers={k: dict(requests_max=2, bytes_max=2*MIB) for k in keys}))
    hub = Frontier(root/"hub", data_kind="recorded", **opts)
    box = Outbox(root/"worker", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
    worker = Worker(box, hub, opener=responses())
    assert worker.tick()["state"] == "waiting"
    return hub, worker, opts


def test_observed_links_only():
    assert len(feed.candidates("education", EDUCATION + EDUCATION)) == 2
    with pytest.raises(ValueError):
        feed.candidates("education", EDUCATION.replace(b"1999", b"2000"))
    assert not feed.candidates("lsm", LSM.replace(b"08-30", b"02-30"))
    title = "プロバイダー一覧"
    html = ('<a name="1998"></a>【6月25日】<a href="http://internet.watch.impress.co.jp'
            '/www/article/980625/service.htm">'+title+'</a>')
    for encoding in ("utf-8", "cp932"):
        item, = feed.candidates("impress", html.encode(encoding))
        assert item["url"].startswith("https://") and item["href"].startswith("http://")
        assert item["year"] == 1998 and item["title"] == title
    for old, new in [("980625", "980626"), ("1998", "1999"), ("impress.co.jp", "example.org"),
                     ("service.htm", "service.htm?link=1")]:
        assert not feed.candidates("impress", html.replace(old, new).encode())


def test_one_index_hangs_and_other_lands_then_restart_is_idempotent(tmp_path):
    hub, worker, opts = setup(tmp_path)
    started, release = Event(), Event()

    @contextmanager
    def open_url(url, agent, timeout):
        if url.endswith("/robots.txt"):
            row = RULES
        elif url == feed.ARCHIVE:
            started.set()
            assert release.wait(5)
            row = (200, {}, LSM)
        else:
            assert url == feed.INDEXES["education"]
            row = (200, {}, EDUCATION)
        with responses(row)(url, agent, timeout) as stream:
            yield stream

    cfg = dict(providers={"education": "education", "lsm": "lsm"}, max_pending=1)
    service = feed.Feed(hub, tmp_path/"indexes", acquire=True, opener=open_url, **cfg)
    with ThreadPoolExecutor(2) as pool:
        service.tick(pool)
        try:
            assert started.wait(5)
            service.futures["education"].result(timeout=5)
            assert service.tick(pool)["created"] == {"education": 1}
            worker.opener = responses(RULES, (200, {}, b'<html><a href="http://site.org">Site</a></html>'))
            assert worker.tick()["state"] == "complete"
            # A pending Inbox receipt still takes one place.
            assert service.tick(pool)["created"] == {"education": 0}
        finally:
            release.set()
        wait(service.futures.values())
        assert service.tick(pool)["created"]["lsm"] == 1
    save(tmp_path/"node.json", dict(role="frontier", state="hub", isolation="separate_quota",
         data_kind="recorded", frontier=opts, directory_feed=dict(root="indexes", **cfg)))
    assert cli.main(["--config", str(tmp_path/"node.json"), "directory-feed"]) == 0
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2


def test_index_receipt_cannot_be_retargeted_or_tampered(tmp_path):
    hub, _, _ = setup(tmp_path)
    ref = feed.Index(hub, tmp_path, "lsm", "lsm", opener=responses(RULES, (200, {}, LSM)))
    bad = ref._request(feed.ARCHIVE+"unknown")
    bad["discovery"]["directory_index"] = "lsm"
    with pytest.raises(ValueError, match="unregistered directory index"):
        hub.claim_batch("d", bad)
    assert ref.read(acquire=True) == LSM
    receipt = decode(ref.snapshot.read_bytes())
    save(ref.snapshot, dict(receipt, content="YQ=="), replace=True)
    with pytest.raises(ValueError, match="unverified"):
        ref.read(acquire=True)


def test_blocked_grant_resumption_keeps_prior_cost_and_respects_issue(tmp_path):
    hub, worker, _ = setup(tmp_path)
    item = feed.candidates("education", EDUCATION)[1]
    plan = list(feed.prepare(hub, "education", "education", item))
    plan[5] = 2
    with database(hub.path, write=True) as db:
        task = hub.register(db, plan)["task_id"]
    redirect = (301, {"Location": LOCATION}, b"")
    worker.opener = responses(RULES, redirect)
    assert worker.tick()["reason"] == "request_grant_exhausted"
    for amount in [2, 25]:
        with pytest.raises(ValueError):
            hub.resume(task, "repair", requests_max=amount)
    hub.resume(task, "repair", requests_max=3)
    worker.opener = responses(RULES, redirect, (200, {}, b'<html><a href="http://site.org">Site</a></html>'))
    assert worker.tick()["state"] == "complete"
    with database(hub.path) as db:
        assert db.execute("SELECT requests FROM providers WHERE provider='education'").fetchone()[0] == 5
        assert db.execute("SELECT count(*) FROM attempts WHERE task_id=?", (task,)).fetchone()[0] == 2


@pytest.mark.parametrize("location", ["https://example.org/path", LOCATION.replace("0599", "0600")])
def test_foreign_redirect_not_charged(tmp_path, location):
    hub, worker, _ = setup(tmp_path)
    item = feed.candidates("education", EDUCATION)[1]
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "education", "education", item))
    worker.opener = responses(RULES, (301, {"Location": location}, b""))
    out = worker.tick()
    assert out["reason"] == "redirect_outside_issue" and out["cost"]["requests"] == 2


def test_lsm_x_gzip_only_for_bound_volume(tmp_path):
    hub, worker, _ = setup(tmp_path)
    item, = feed.candidates("lsm", LSM)
    with database(hub.path, write=True) as db:
        hub.register(db, feed.prepare(hub, "lsm", "lsm", item))
    raw = gzip.compress(b"Primary-site: http://software.example.org/\n")
    def serve(body):
        return responses(RULES, (200, {"Content-Encoding": "x-gzip"}, body))
    worker.opener = serve(raw)
    out = worker.tick()
    assert out["state"] == "complete" and out["cost"]["bytes"] == len(raw)
    for contract, body in [("other", raw), ("directory-lsm-v1", b"bad")]:
        grant = dict(requests_max=2, bytes_max=MIB, interval_s=0, source_url=item["url"], expires_at=100)
        tx = Acquisition(dict(grant=grant, format="text", contract=contract),
                         dict(requests=0, bytes=0, unknown=False), lambda cost: None,
                         opener=serve(body), timeout=10, agent="test", clock=lambda: 0)
        with pytest.raises(Stop, match="unexpected_encoding"):
            tx.read(item["url"], io.BytesIO(), MIB//2)


def test_paced_window_reacts_to_download_only_and_censored_slow_page():
    w = PacedWindow(2)
    def observe(ns):
        w.observe(dict(state="received", page_get_ns=ns, seconds=400))
    observe(10**9)
    assert w.target(6) == 1 and w.target(6, [2.4]) == 2
    for _ in range(3):
        observe(7*10**9)
    assert w.target(6) == 4 and w.target(2) == 2
    w.observe(dict(state="incomplete", page_get_ns=1))
    for _ in range(3):
        observe(10**9)
    assert w.target(6) == 1
    assert PacedWindow(0).target(6) == 6


def test_permanent_index_failure_is_durable_and_not_polled(tmp_path):
    hub, _, _ = setup(tmp_path)
    for _ in range(2):
        ref = feed.Index(hub, tmp_path, "education", "education",
                         opener=responses(RULES, (404, {}, b"")))
        with pytest.raises(ValueError, match="blocked directory index source_http_404"):
            ref.read(acquire=True)
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


@pytest.mark.parametrize("legacy,declared,reason,prior", [
    (True, False, "oversized_response", MIB + 1),
    (False, True, "oversized_response", 0),
    (False, False, "no_budget_for_eof_check", MIB),
])
def test_larger_index_ceiling_resumes_once_and_keeps_both_debits(tmp_path, legacy, declared, reason,
                                                                prior, monkeypatch):
    hub, _, _ = setup(tmp_path)
    policy = hub.discovery["providers"]["education"]
    body = EDUCATION.ljust(MIB + 32)
    headers = {"Content-Length": str(len(body))} if declared else {}
    # The former reader capped the body even when the grant was large.
    # With no length header, its receipt proves it read beyond 1 MiB.
    if not legacy:
        policy["bytes_max"] = MIB
    index = feed.Index(hub, tmp_path, "education", "education", opener=responses(RULES, (200, headers, body)))
    if legacy:
        monkeypatch.setattr(index, "_index_limit", lambda reservation: MIB)
    with pytest.raises(ValueError, match=reason):
        index.read(acquire=True)
    review = decode(index.review.read_bytes())
    assert review["phase"] == "index" and review["index_limit"] == MIB
    if legacy:
        # Reproduce the exact pre-upgrade review format.
        save(index.review, {k: review[k] for k in ("blocked", "url", "attempt_id")}, replace=True)
    else:
        with pytest.raises(ValueError, match=reason):
            index.read(acquire=True)
        policy["bytes_max"] = 2*MIB
    resumed = feed.Index(hub, tmp_path, "education", "education",
                         opener=responses(RULES, (200, headers, body)))
    with pytest.raises(ValueError, match=reason):
        resumed.read()  # read-only inspection cannot enlarge an old grant
    assert resumed.read(acquire=True) == body
    assert resumed.read(acquire=True) == body
    with database(hub.path) as db:
        costs = {reason: decode(cost)["bytes"] for reason, cost in
                 db.execute("SELECT reason,cost FROM discovery_attempts")}
        assert costs == {reason: prior, "directory_index_received": len(body)}
        assert tuple(db.execute("SELECT requests,bytes FROM providers WHERE provider='education'").fetchone()) == (
            4, prior + len(body))
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 1


@pytest.mark.parametrize("legacy", [False, True])
def test_larger_index_grant_does_not_reopen_oversized_redirected_robots(tmp_path, legacy):
    hub, _, _ = setup(tmp_path)
    redirect = (301, {"Location": "/rules.txt"}, b"")
    oversized = (200, {"Content-Length": str(MIB)}, b"")
    index = feed.Index(hub, tmp_path, "education", "education", opener=responses(redirect, oversized))
    with pytest.raises(ValueError, match="oversized_response"):
        index.read(acquire=True)
    review = decode(index.review.read_bytes())
    assert review["phase"] == "robots"
    if legacy:
        # Two requests ending in 200 can both be rules requests.
        save(index.review, {k: review[k] for k in ("blocked", "url", "attempt_id")}, replace=True)
    hub.discovery["providers"]["education"]["bytes_max"] = 3*MIB
    resumed = feed.Index(hub, tmp_path, "education", "education", opener=responses())
    with pytest.raises(ValueError, match="oversized_response"):
        resumed.read(acquire=True)
    with database(hub.path) as db:
        cost, = db.execute("SELECT cost FROM discovery_attempts").fetchall()
        assert decode(cost[0])["requests"] == 2


def test_grant_is_shared_by_robots_and_index(tmp_path):
    hub, _, _ = setup(tmp_path)
    policy = hub.discovery["providers"]["education"]
    rules = b"User-agent: *\nAllow: /\n"
    rows = ((200, {"Content-Type": "text/plain"}, rules),
            (200, {"Content-Length": str(MIB)}, EDUCATION.ljust(MIB)))
    policy["bytes_max"] = MIB
    first = feed.Index(hub, tmp_path, "education", "education", opener=responses(*rows))
    with pytest.raises(ValueError, match="oversized_response"):
        first.read(acquire=True)
    policy["bytes_max"] += len(rules)
    second = feed.Index(hub, tmp_path, "education", "education", opener=responses(*rows))
    assert second.read(acquire=True) == rows[1][2]
    with database(hub.path) as db:
        assert [(grant, decode(cost)["bytes"]) for grant, cost in db.execute(
            "SELECT bytes_max,cost FROM discovery_attempts ORDER BY bytes_max")] == [
                (MIB, len(rules)), (MIB + len(rules), MIB + len(rules))]


def test_specialist_honors_a_generic_review_and_replays_after_expansion(tmp_path):
    from test_d140_feed_fairness import _specialist

    name = "freepint"
    hub = _specialist(tmp_path, name)
    root = tmp_path/"indexes"
    url = feed.INDEXES[name]
    old = "learned-" + feed.fingerprint(url)
    hub._learned_indexes = {old: url}
    policy = hub.discovery["providers"][name]
    policy["bytes_max"] = MIB
    body = b"<title>Archive</title>".ljust(MIB + 16)
    rows = (RULES, (200, {"Content-Length": str(len(body))}, body))
    previous = feed.Index(hub, root, old, name, opener=responses(*rows))
    with pytest.raises(ValueError, match="oversized_response"):
        previous.read(acquire=True)
    with pytest.raises(ValueError, match="unresolved prior|oversized_response"):
        feed.Index(hub, root, name, name, opener=responses()).read(acquire=True)
    policy["bytes_max"] = 2*MIB
    assert feed.Index(hub, root, name, name, opener=responses(*rows)).read(acquire=True) == body
    assert feed.Index(hub, root, name, name, opener=responses()).read(acquire=True) == body
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2


@pytest.mark.parametrize("error", [ValueError("invalid prior"), OSError("busy")])
def test_local_failure_cannot_delay_another_provider(tmp_path, monkeypatch, error):
    hub, _, _ = setup(tmp_path)
    service = feed.Feed(hub, tmp_path, providers={"lsm": "lsm", "education": "education"})
    service.pending.update(lsm=feed.candidates("lsm", LSM), education=feed.candidates("education", EDUCATION))
    original = feed.prepare
    def broken(hub, key, *args):
        if key == "lsm":
            raise error
        return original(hub, key, *args)
    monkeypatch.setattr(feed, "prepare", broken)
    result = service.tick(None)
    assert result["created"]["education"] == 2
    assert result["pending"]["lsm"].startswith(("unavailable", "review_needed"))


def test_worker_coming_online_wakes_feed_without_a_failed_claim(tmp_path):
    hub, worker, _ = setup(tmp_path)
    with database(hub.path, write=True) as db:
        db.execute("DELETE FROM worker_room")
    service = feed.Feed(hub, tmp_path, providers={"lsm": "lsm"}, acquire=True,
                        opener=responses(RULES, (200, {}, LSM)))
    with ThreadPoolExecutor(1) as pool:
        assert service.tick(pool)["pending"]["lsm"] == "no_online_capacity"
        assert not service.futures
        assert worker.tick()["state"] == "waiting"
        result = service.tick(pool)
        if service.futures:
            wait(service.futures.values())
            result = service.tick(pool)
        assert result["created"]["lsm"] == 1


@pytest.mark.parametrize("key,url,role", [
    ("impress", "https://internet.watch.impress.co.jp/www/article/980625/service.htm", "directory"),
    ("impress", "https://internet.watch.impress.co.jp/www/article/2000/1030/work.htm", "directory"),
    ("education", LOCATION, "directory"),
    ("lsm", feed.ARCHIVE+"LSM.2001-06-01.gz", "software-index")])
def test_ranking_is_bound_to_the_origin_contract(key, url, role):
    from creeperman.d140.source_tree import classify
    task = dict(provider="renamed", source_url=url, contract="directory-"+key+"-v1",
                format="text" if key == "lsm" else "html", transport="https")
    leaf = classify(task)
    assert leaf.role == role and leaf.year is None
    assert classify(dict(task, source_url="https://other.example.org/x.html")).role == "reference"


@pytest.mark.parametrize("phase", ["robots", "index"])
def test_failed_request_phase_stays_visible_during_wait(tmp_path, phase):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    calls = ([] if phase == "robots" else [RULES]) + [(503, {}, b"")]
    owner = feed.Feed(hub, tmp_path/"indexes", acquire=True, opener=responses(*calls),
                      providers={"education": "education"})
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
        assert result["index_failures"]["education"] == dict(phase=phase, reason="service_backoff_503")
        second = owner.tick(pool)
        assert second["state"] == "feeding" and second["index_failures"] == result["index_failures"]
    with database(hub.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1


def test_repeated_rules_refusals_only_expand_the_fallback(tmp_path):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    index = feed.Index(hub, tmp_path/"idx", "education", "education")
    error = "service_backoff_503"
    for expected in (30, 60, 120):
        cost = dict(retry_after_s=30)
        assert index._retry("robots", error, cost, False) == expected == cost["retry_after_s"]
    assert index._retry("robots", error, dict(retry_after_s=8), True) == 8
    assert index._retry("robots", error, dict(retry_after_s=30), False) == 30
    assert index._retry("index", error, dict(retry_after_s=30), False) == 30
    assert index._retry("robots", error, dict(retry_after_s=7200), True) == 7200


def test_calendar_snapshots_replay_locally_with_bounded_parallelism(tmp_path):
    from concurrent.futures import Future
    hub, worker, _ = setup(tmp_path)
    worker.close()
    owner = feed.Feed(hub, tmp_path/"indexes", acquire=True,
                      providers={"education": "education", "eduearly": "education"})
    for index in owner.indexes.values():
        save(index.snapshot, {})
    submitted = []

    class Local:
        def submit(self, read, *, acquire):
            assert not acquire
            submitted.append(read.__self__.key)
            return Future()

    assert owner.tick(Local())["replaying"]
    assert len(submitted) == 2
    for future in owner.futures.values():
        future.cancel()
