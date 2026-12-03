from contextlib import closing
import http.client
import socket
import threading
import time

import pytest

from creeperman import optical_catalog as catalog, optical_fetch as network
from creeperman.source_frontier import Frontier

ROOT = "http://cd.textfiles.com/Disc/"
OTHER = "https://mirror.example.org/Edition/"
ROBOTS = "http://cd.textfiles.com/robots.txt"
T = 1827504000.0


def ready(dbpath, urls=(ROOT,)):
    f = Frontier(dbpath)
    catalog.initialize(f, list(urls))
    for url in urls:
        catalog.register_lead(f, url)
    return f


def tick(f, now, handler, budget=10):
    return network.tick(f, now=now, fetch=handler, daily_budget=budget, interval=3,
                        user_agent="Creeperman/0.2 archive research")


def never(url):
    raise AssertionError("unexpected GET to " + url)


def test_persist_attempt_budget_pace_and_offline_expansion(tmp_path):
    pytest.importorskip("protego")
    path = tmp_path / "光盘 queue.sqlite"
    f = ready(path)
    def fetch(url):
        if url == ROBOTS:
            return 200, {"Content-Type": "text/plain"}, b"User-agent: *\nCrawl-delay: 8\n"
        assert url == ROOT
        return 200, {"content-type":"text/html"}, (b"<html><title>Index of /Disc/</title><h1>Index of /Disc/</h1>"
                                                  b"<pre><a href='AmigaReport/'>AmigaReport/</a></pre></html>")
    try:
        assert tick(f, T, fetch, 2)["last_state"] == "robots_ready"
        r = tick(f, T+3, never, 2)
        assert r["idle_reason"] == "host_wait" and r["next_ready_at"] == T+8
        assert tick(f, T+8, fetch, 2)["last_state"] == "saved"
    finally:
        f.close()

    f = ready(path)
    try:
        result = tick(f, T+20, never, 2)
        assert result["idle_reason"] == "budget_exhausted"
        assert result["processed"]["directories"] == 1 and result["requests_today"] == 2
        child = f.db.execute("SELECT state FROM optical_tasks WHERE url=?", (ROOT+"AmigaReport/",)).fetchone()
        assert child[0] == "queued"
    finally:
        f.close()


def test_continuous_budget_keeps_accounting_and_honors_provider_crawl_delay(tmp_path):
    with closing(ready(tmp_path / "continuous.sqlite")) as f:
        response = lambda _: (200, {}, b"User-agent: *\nCrawl-delay: 7\n")
        first = network.tick(f, fetch=response, user_agent="research", daily_budget=None, interval=0, now=T)
        assert first["attempted"] == 1 and first["daily_budget"] is None
        paused = network.tick(f, fetch=never, user_agent="research", daily_budget=None, interval=0, now=T+1)
        assert paused["idle_reason"] == "host_wait" and paused["next_ready_at"] == T+7
        resumed = network.tick(f, fetch=lambda _: (404, {}, b""), user_agent="research",
                               daily_budget=None, interval=0, now=T+7)
        assert resumed["attempted"] == 1 and resumed["requests_today"] == 2


def test_slow_host_does_not_block_independent_host_or_duplicate_its_request(tmp_path):
    from contextlib import closing
    blocked, entered = threading.Event(), threading.Event()
    calls = []
    def fetch(url):
        calls.append(url)
        if url == ROBOTS:
            entered.set()
            assert blocked.wait(5)
        return 404, {}, b""
    with closing(ready(tmp_path / "parallel.sqlite", (ROOT, OTHER))) as f:
        lane = network.FetchLane(fetch, max_workers=2)
        options = dict(user_agent="research", daily_budget=None, interval=0, lane=lane, parse_mode="remote")
        try:
            assert network.tick(f, fetch=fetch, **options)["attempted"] == 1
            assert entered.wait(2)
            other = network.tick(f, fetch=fetch, **options)
            assert other["attempted"] == 1 and other["last_url"] == "https://mirror.example.org/robots.txt"
            until = time.monotonic() + 2
            while len(calls) < 2 and time.monotonic() < until:
                time.sleep(.01)
            assert len(calls) == 2 and calls.count(ROBOTS) == 1
            assert not blocked.is_set()
        finally:
            blocked.set()
            lane.close(f)
        assert f.db.execute("SELECT count(*) FROM optical_requests WHERE ended IS NOT NULL").fetchone()[0] == 2


def test_remote_owner_acquires_but_leaves_saved_directory_for_a_worker(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path / "remote.sqlite")
    def owner(now, fetch):
        return network.tick(f, fetch=fetch, now=now, user_agent="archive research", daily_budget=2,
                            parse_mode="remote", interval=3)
    try:
        assert owner(T, lambda url: (404, {}, b""))["last_state"] == "robots_ready"
        assert owner(T+4, lambda url: (200, {"content-type":"text/html"}, b"<h1>Index of Disc</h1>"
                                      b"<a href='report.guide'>report.guide</a>"))["last_state"] == "saved"
        waiting = owner(T+8, never)
        assert not waiting["progress"] and waiting["parse_wait"] == "worker"
        assert waiting["requests_today"] == 2 and waiting["local_processed"] == 0
        assert catalog.summary(f)["task_states"] == {"saved": 1}
    finally:
        f.close()


def test_parser_backpressure_resumes_network_after_drain(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path / "flow.sqlite", (ROOT, OTHER))
    try:
        with f.db:
            catalog.register_lead(f, OTHER, snapshot=b"<h1>Index of retained Disc</h1>")
        options = dict(user_agent="bounded", daily_budget=1, now=T, parse_mode="remote",
                       saved_high_water=1, active_roots=[ROOT, OTHER])
        blocked = network.tick(f, fetch=never, **options)
        assert blocked["idle_reason"] == "saved_backlog" and blocked["requests_today"] == 0
        assert catalog.process_saved(f, 1)["directories"] == 1
        resumed = network.tick(f, fetch=lambda url: (404, {}, b""), **options)
        assert resumed["attempted"] == 1 and resumed["requests_today"] == 1
    finally:
        f.close()


@pytest.mark.parametrize("reopen", ["registry", "manual"])
def test_source_revocation_checked_before_robots_and_get_without_blocking_peer(tmp_path, reopen):
    pytest.importorskip("protego")
    from contextlib import closing
    from creeperman.source_candidates import set_disposition
    from creeperman.source_routing import drain_optical

    one, two = OTHER + "a/", OTHER + "b/"
    with closing(Frontier(tmp_path / "db")) as f:
        catalog.initialize(f, [OTHER])
        page = "".join(f"<a href='{u}'>Internet directory</a>" for u in (one, two))
        f.import_document_bytes(page.encode(), "html", "https://metadata.example.org/editions", "catalog")
        assert drain_optical(f, [OTHER])["delivered"] == 2
        cid = f.db.execute("SELECT id FROM source_candidates WHERE url=?", (one,)).fetchone()[0]
        set_disposition(f, cid, "deferred", "edition already handled")
        result = tick(f, T, never)
        assert result["idle_reason"] == "source_deferred" and result["requests_today"] == 0
        assert tick(f, T+.1, lambda _: (404, {}, b""))["last_state"] == "robots_ready"
        assert tick(f, T+4, lambda _: (404, {}, b""))["last_url"] == two
        blocked = tick(f, T+61, never)
        assert blocked["idle_reason"] == "source_deferred" and blocked["requests_today"] == 2
        assert not f.db.execute("SELECT 1 FROM optical_requests WHERE url=?", (one,)).fetchone()
        if reopen == "registry":
            set_disposition(f, cid, "pending", "unread edition")
            drain_optical(f, [OTHER])
        else:
            with f.db:
                catalog.register_lead(f, one)
        assert tick(f, T+65, lambda _: (404, {}, b""))["last_url"] == one


def test_hybrid_grace_persists_restart_and_hub_only_takes_unleased_work(tmp_path):
    from creeperman import optical_leases

    path = tmp_path / "hybrid.sqlite"
    start = time.time()
    f = ready(path)
    def owner(now):
        return network.tick(f, fetch=never, now=now, user_agent="archive research", daily_budget=0,
                            parse_mode="hybrid", parse_grace_seconds=10)
    try:
        with f.db:
            for url in [ROOT, ROOT + "sub/"]:
                catalog.register_lead(f, url, snapshot=b"<h1>Index of Disc</h1>")
        optical_leases.initialize(f)
        lease, = optical_leases.claim(f, "laptop", limit=1, lease_seconds=120, now=start)
        early = owner(start)
        assert not early["progress"] and early["next_ready_at"] == start + 10
        assert early["parse_wait"] == "worker_grace"
        f.close()
        f = Frontier(path)
        assert owner(start + 9)["local_processed"] == 0
        assert owner(start + 11)["processed"]["directories"] == 1
        assert catalog.summary(f)["task_states"] == {"expanded": 1, "saved": 1}
        assert f.db.execute("SELECT state FROM optical_tasks WHERE url=?", (lease["url"],)).fetchone()[0] == "saved"
        pending = owner(start + 12)
        assert not pending["progress"] and pending["parse_wait"] == "lease_expiry"
        assert pending["next_ready_at"] == lease["expires"]
    finally:
        f.close()


def test_hybrid_routes_small_to_hub_and_takes_unclaimed_large_after_grace(tmp_path):
    from creeperman import optical_leases

    f = ready(tmp_path / "mixed.sqlite")
    start = time.time()
    limit = 256
    def owner(now):
        return network.tick(f, fetch=never, now=now, user_agent="mixed archive research", daily_budget=0,
                            parse_mode="hybrid", parse_grace_seconds=15, remote_min_bytes=limit)
    try:
        small = b"<h1>Index of Disc</h1>"
        with f.db:
            for url, body in [(ROOT, small), (ROOT + "large-a/", small.ljust(limit)),
                              (ROOT + "large-b/", small.ljust(limit + 1))]:
                catalog.register_lead(f, url, snapshot=body)
        optical_leases.initialize(f)
        # The remote worker polls before the hub's first tick, when all three
        # bodies are still saved. At the boundary the exact-size item is remote.
        job, = optical_leases.claim(f, "desk", limit=1, min_bytes=limit, lease_seconds=120, now=start)
        assert job["url"] == ROOT + "large-a/"
        early = owner(start)
        assert early["processed"]["directories"] == 1 and early["next_ready_at"] == start + 15
        assert dict(f.db.execute("SELECT url,state FROM optical_tasks")) == {
            ROOT: "expanded", ROOT + "large-a/": "saved", ROOT + "large-b/": "saved"}
        assert owner(start + 14)["local_processed"] == 0
        assert owner(start + 16)["processed"]["directories"] == 1
        assert dict(f.db.execute("SELECT url,state FROM optical_tasks")) == {
            ROOT: "expanded", ROOT + "large-a/": "saved", ROOT + "large-b/": "expanded"}
    finally:
        f.close()


def test_robots_failure_and_retry_after_allow_independent_origin(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path/"state", [ROOT, OTHER])
    try:
        expected = iter([(ROBOTS, (503, {"Retry-After":"123"}, b"")),
                         ("https://mirror.example.org/robots.txt", (404, {}, b"")),
                         (OTHER, (200, {"Content-Length":"57"}, b"incomplete"))])
        def fetch(url):
            actual, result = next(expected)
            assert url == actual
            return result
        assert tick(f, T, fetch)["last_state"] == "robots_retry"
        assert tick(f, T+1, fetch)["last_state"] == "robots_ready"
        assert tick(f, T+4, fetch)["last_state"] == "retry"
        assert dict(f.db.execute("SELECT url,state FROM optical_tasks")) == {ROOT:"queued", OTHER:"queued"}
        assert f.db.execute("SELECT until FROM optical_waits WHERE key='cd.textfiles.com'").fetchone()[0] == T+123
        assert tick(f,T+6,never)["attempted"] == 0
        r = f.db.execute("SELECT http_status,error FROM optical_requests WHERE url=?", (OTHER,)).fetchone()
        assert tuple(r) == (200,"incomplete_body")
    finally:
        f.close()


def test_interrupted_claim_and_explicit_scope_failures(tmp_path):
    pytest.importorskip("protego")
    path = tmp_path/"state"
    f = ready(path)
    try:
        tick(f, T, lambda _: (404, {}, b""))
        def interrupt(url):
            raise KeyboardInterrupt
        with pytest.raises(KeyboardInterrupt):
            tick(f, T+4, interrupt)
    finally:
        f.close()
    f = ready(path)
    try:
        waiting = tick(f,T+6,never)
        assert waiting["requests_today"] == 2 and waiting["next_ready_at"] == T+66
        assert f.db.execute("SELECT state FROM optical_requests WHERE url=?", (ROOT,)).fetchone()[0] == "interrupted"
        r = tick(f,T+66,lambda _: (301, {"Location": "https://foreign.example.org/new/"}, b""))
        assert r["last_state"] == "redirect_review"
        assert tick(f,T+100,never)["idle_reason"] == "queue_empty"
        assert f.db.execute("SELECT count(*) FROM optical_tasks").fetchone()[0] == 1
    finally:
        f.close()


def test_denied_robots_and_status_are_durable(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path/"db")
    try:
        tick(f,T,lambda _: (200, {}, b"User-agent: *\nDisallow: /Disc/\n"))
        denied = tick(f,T+4,never)
        assert denied["idle_reason"] == "robots_disallowed"
        assert tick(f,T+5,never)["next_ready_at"] == T+network.DAY
        assert dict(f.db.execute("SELECT url,error FROM optical_tasks"))[ROOT] == "robots_disallowed"
    finally:
        f.close()


def test_http_transport_uses_real_port_preserves_status_and_refuses_private_dns(monkeypatch):
    class Interrupted:
        code = 429
        headers = {"Retry-After":"180"}
        def __enter__(self):
            return self
        def __exit__(self,*args):
            pass
        def read(self,limit):
            raise http.client.IncompleteRead(b"short", 5)
    class Opener:
        def open(self, req, timeout):
            assert req.full_url == ROOT and timeout <= 30
            return Interrupted()
    def addr(host,port,*,type):
        assert host == "cd.textfiles.com" and port == 80
        return [(socket.AF_INET, type, 6, "", ("8.8.8.8", port))]
    monkeypatch.setattr(network, "getproxies", lambda: {})
    monkeypatch.setattr(network, "build_opener", lambda *handlers: Opener())
    monkeypatch.setattr(socket,"getaddrinfo",addr)
    fetch = network.make_fetcher("Creeperman test")
    assert fetch(ROOT) == (429, {"retry-after":"180"}, b"")
    monkeypatch.setattr(socket,"getaddrinfo",lambda *a,**kw: [(socket.AF_INET,1,6,"",("127.0.0.1",80))])
    with pytest.raises(OSError):
        fetch(ROOT)
    with pytest.raises(ValueError):
        fetch("http://foreign.example.org/Disc/")


def test_follow_scope_change_leaves_other_edition_pending(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path/"db", [ROOT, OTHER])
    try:
        seen = []
        def fetch(url):
            seen.append(url)
            return 404, {}, b""
        for t in (T,T+5):
            network.tick(f, fetch=fetch, daily_budget=10, interval=3, user_agent="archiver",
                         active_roots=[OTHER], now=t)
        assert seen == ["https://mirror.example.org/robots.txt", OTHER]
        assert dict(f.db.execute("SELECT url,state FROM optical_tasks")) == {ROOT:"queued", OTHER:"not_found"}
    finally:
        f.close()


def test_saved_root_to_extensionless_directory_redirect_to_member(tmp_path):
    pytest.importorskip("protego")
    f = ready(tmp_path/"state")
    try:
        with f.db:
            catalog.register_lead(f, ROOT, snapshot=b"<h1>Index of /Disc</h1><a href='Reports'>Reports</a>")
        sub = ROOT+"Reports"
        responses = {ROBOTS:(404,{},b""), sub:(301,{"location":"Reports/"},b""),
                     sub+"/":(200,{"content-type":"text/html"}, b"<h1>Index of /Disc/Reports</h1><a href='old.txt'>Old</a>"),
                     sub+"/old.txt":(200,{"content-type":"text/plain"}, b"See http://old.example.org/ in this report.")}
        seen = []
        def fetch(url):
            seen.append(url)
            return responses[url]
        for i in range(5):
            r = tick(f,T+i*4,fetch)
        assert r["idle_reason"] == "queue_empty" and seen == list(responses)
        states = dict(f.db.execute("SELECT url,state FROM optical_tasks"))
        assert states == {ROOT:"expanded",sub:"redirected",sub+"/":"expanded",sub+"/old.txt":"parsed"}
        assert catalog.summary(f)["reference_observations"] == 1
        receipt = f.db.execute("SELECT state,location FROM optical_requests WHERE url=?",(sub,)).fetchone()
        assert tuple(receipt) == ("directory_redirect","Reports/")
    finally:
        f.close()


@pytest.mark.parametrize("url,proxy_scheme,bypassed,use_proxy_dns", [
    (ROOT, "http", False, True), (ROOT, "http", True, False), (ROOT, "https", False, False),
    (ROOT.replace("http://","https://"), "https", False, True),
    (OTHER, "https", False, False),
])
def test_mirror_dns_follows_configured_transport(url,proxy_scheme,bypassed,use_proxy_dns,monkeypatch):
    class Response:
        code = 200
        headers = {}
        def __enter__(self):
            return self
        def __exit__(self,*args):
            pass
        def read(self, limit):
            return b"ok"
    class Opener:
        def open(self, request, timeout):
            return Response()
    monkeypatch.setattr(network, "getproxies", lambda: {proxy_scheme:"https://corp-proxy.example:8080"})
    monkeypatch.setattr(network, "proxy_bypass", lambda hostname: bypassed)
    monkeypatch.setattr(network, "build_opener", lambda *handlers: Opener())
    def unavailable(*args, **kwargs):
        raise socket.gaierror("Direct origin DNS unavailable")
    monkeypatch.setattr(socket, "getaddrinfo", unavailable)
    fetch = network.make_fetcher("archive worker")
    if use_proxy_dns:
        assert fetch(url) == (200,{},b"ok")
    else:
        with pytest.raises(socket.gaierror):
            fetch(url)
