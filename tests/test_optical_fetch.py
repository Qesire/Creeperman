import http.client
import socket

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
