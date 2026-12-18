"""Production queue behavior; fixture pages remain local test inputs."""
from contextlib import closing
import json
from threading import Event, Thread
from time import monotonic
from types import SimpleNamespace

import pytest

from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, follow, page_url, validate_scope, watch_tick
from creeperman.source_watch import ServiceHeartbeat


def heartbeat_until(path, ready, *, timeout=4, pause=None):
    """Wait for a complete state, including Windows replacement/open races."""
    deadline=monotonic()+timeout
    pause=pause if pause is not None else Event().wait
    record={}
    last_error=None
    while True:
        try:
            record=json.loads(path.read_text(encoding="utf-8"))
        except (PermissionError,FileNotFoundError) as exc:
            # The writer publishes a closed temporary file with os.replace.
            # A transient open denial is not a malformed or partial JSON state.
            last_error=exc
        else:
            last_error=None
            if ready(record):
                return record
        remaining=deadline-monotonic()
        if remaining<=0:
            raise AssertionError(f"heartbeat did not reach the expected state: {record!r}") from last_error
        pause(min(.02,remaining))


def scoped(*seeds,host="catalog.example.org",paths=None):
    return {"schema":"source-page-scopes-v1","scopes":[{
        "host":host,"paths":paths or ["/"],"seeds":list(seeds),"family":"historical-catalog"}]}


def test_explicit_http_root_scope_and_https_robots_remain_separate(tmp_path):
    root="http://catalog.example.org/"
    secure="https://catalog.example.org/"
    with closing(Frontier(tmp_path/"pages.db")) as f:
        p=PageFrontier(f)
        p.init(scoped(root,secure))
        requested=[]
        def fetch(url):
            requested.append(url)
            if url==root+"robots.txt":
                return 200,{"content-type":"text/plain"},b"User-agent: *\nDisallow:\n"
            if url==secure+"robots.txt":
                return 200,{"content-type":"text/plain"},b"User-agent: *\nDisallow: /\n"
            assert url==root
            return 200,{"content-type":"text/html"},b"<p>Public historic catalogue</p>"
        result=p.run(10,0,None,None,"Creeperman-test",fetch)
        assert result["page_states"]=={"parsed":1,"robots_disallowed":1}
        assert set(requested)=={root,root+"robots.txt",secure+"robots.txt"}
        assert {r[0] for r in p.db.execute("SELECT host FROM robots_cache")}=={root.rstrip("/"),secure.rstrip("/")}
        assert page_url("http://catalog.example.org:80/x")=="http://catalog.example.org/x"
        assert page_url("https://catalog.example.org:443/x")=="https://catalog.example.org/x"
        validate_scope(scoped("https://zenodo.org/communities/",host="zenodo.org")["scopes"][0])


def test_prior_fanout_cutoff_recovers_retained_children_without_refetch(tmp_path):
    root="http://catalog.example.org/"
    with closing(Frontier(tmp_path/"expansion.db")) as f:
        p=PageFrontier(f)
        p.init(scoped(root))
        with f.db:
            f.import_document_bytes("".join(f'<a href="item-{n}">Web archive catalog {n}</a>' for n in range(125)).encode(),"html",root,"catalog")
        assert p.reuse_local(max_depth=0,max_children=1)["reused_local_this_run"]==1
        assert p.db.execute("SELECT count(*) FROM page_tasks").fetchone()[0]==2
        p.recover(None)
        assert p.db.execute("SELECT count(*) FROM page_tasks").fetchone()[0]==126
        assert p.db.execute("SELECT count(*) FROM page_requests").fetchone()[0]==0


def test_page_watch_continuous_budget_and_unbounded_depth(tmp_path):
    root="http://catalog.example.org/"
    with closing(Frontier(tmp_path/"continuous.db")) as f:
        p=PageFrontier(f)
        p.init(scoped(root))
        with f.db:
            p.db.execute("UPDATE page_tasks SET depth=12")
        opts=dict(daily_budget=None,interval=0,max_depth=None,max_children=None,user_agent="Creeperman-test",
                  fetch=lambda url:(404,{},b"") if url.endswith("robots.txt") else
                  (200,{"content-type":"text/html"},b"<p>retained page</p>"))
        assert watch_tick(p,**opts)["attempted_this_run"]==1
        parsed = watch_tick(p,**opts)
        assert parsed["pages_parsed_this_run"]==1
        assert parsed["source_file_supply"] == {
            "discovered": 0, "last_discovered_utc": None, "new_in_shared_ledger": 0}
        assert watch_tick(p,**opts)["idle_reason"]=="queue_empty"
        assert watch_tick(p,**{**opts,"daily_budget":0})["idle_reason"]=="paused"


def test_page_watch_zero_interval_does_not_defer_on_a_frozen_clock(tmp_path,monkeypatch):
    from datetime import datetime,timezone
    from creeperman import source_pages
    now=1796257200.1234567
    recorded=datetime.fromtimestamp(now,timezone.utc).isoformat()
    # Windows can return the same clock value for adjacent calls; serializing
    # its fractional timestamp to microseconds rounds this value into the future.
    assert datetime.fromisoformat(recorded).timestamp()>now
    monkeypatch.setattr(source_pages.time,"time",lambda:now)
    monkeypatch.setattr(source_pages,"utc",lambda:recorded)
    root="http://catalog.example.org/"
    with closing(Frontier(tmp_path/"frozen-clock.db")) as f:
        p=PageFrontier(f)
        p.init(scoped(root))
        requested=[]
        def fetch(url):
            requested.append(url)
            return ((404,{},b"") if url.endswith("robots.txt") else
                    (200,{"content-type":"text/html"},b"<p>retained page</p>"))
        opts=dict(daily_budget=None,interval=0,max_depth=None,max_children=None,user_agent="test",fetch=fetch)
        assert watch_tick(p,**opts)["attempted_this_run"]==1
        result=watch_tick(p,**opts)
        assert result["pages_parsed_this_run"]==1
        assert result["next_ready_at"] is None
        assert requested==[root+"robots.txt",root]


def test_currently_allowed_visit_window_preserves_exact_ready_time():
    from protego import Protego
    from creeperman.source_pages import robots_window_ready
    now=1796257200.1234567
    policy=Protego.parse("User-agent: *\nVisit-time: 0000-2359\nRequest-rate: 1/2\n")
    for windows in ([],[policy.visit_time("test")],[policy.request_rate("test")]):
        assert robots_window_ready(windows,now)==now


def test_page_follow_initializes_scopes_publishes_idle_heartbeat_and_stops(tmp_path):
    path=tmp_path/"pages.db"
    scopes=tmp_path/"scopes.json"
    heartbeat=tmp_path/"heartbeat.json"
    stop_file=tmp_path/"stop"
    scopes.write_text(json.dumps(scoped("http://catalog.example.org/")))
    options=SimpleNamespace(db=path,scopes=scopes,heartbeat=heartbeat,stop_file=stop_file,daily_budget=0,
        interval=0,max_depth=None,max_children=None,max_local_pages=200,user_agent="test",idle_seconds=60)
    entered=Event()
    errors=[]
    def worker():
        try:
            with closing(Frontier(path)) as f:
                follow(PageFrontier(f),options,None,report=lambda _:entered.set())
        except BaseException as exc:
            errors.append(exc)
    thread=Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(5)
        record=heartbeat_until(heartbeat,lambda row:row["work_state"]=="paused")
        assert record["work_state"]=="paused" and not record["work_active"]
    finally:
        stop_file.touch()
        thread.join(5)
    assert not thread.is_alive() and not errors
    stopped=heartbeat_until(heartbeat,lambda row:row["work_state"]=="stopped")
    assert stopped["phase"]=="stopped" and not stopped["work_active"]


def test_heartbeat_reader_retries_one_denial_then_validates_the_complete_state(tmp_path,monkeypatch):
    path=tmp_path/"heartbeat.json"
    expected={"service":"source_pages","work_state":"paused","phase":"waiting",
              "work_active":False,"http_in_flight":False,"fixture":"complete published JSON"}
    path.write_text(json.dumps(expected),encoding="utf-8")
    read_text=type(path).read_text
    attempts=[]
    pauses=[]
    def transient_read(target,*args,**kwargs):
        if target==path:
            attempts.append(target)
            if len(attempts)==1:
                raise PermissionError("fixture heartbeat replacement/open race")
            if len(attempts)==2:
                return json.dumps({"work_state":"starting","work_active":False})
        return read_text(target,*args,**kwargs)
    monkeypatch.setattr(type(path),"read_text",transient_read)
    # Inject the wait instead of sleeping: the first readable state is still
    # insufficient, and the returned record must be the complete final file.
    record=heartbeat_until(path,lambda row:row["work_state"]=="paused",pause=pauses.append)
    assert len(attempts)==3 and len(pauses)==2
    assert record==expected


def test_heartbeat_reader_does_not_hide_malformed_json(tmp_path):
    path=tmp_path/"heartbeat.json"
    path.write_text('{"work_state":',encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        heartbeat_until(path,lambda row:row["work_state"]=="paused",
                        pause=lambda _:pytest.fail("malformed published JSON must fail immediately"))


def test_heartbeat_reader_has_a_deadline_for_persistent_denial(tmp_path,monkeypatch):
    path=tmp_path/"heartbeat.json"
    clock=iter([0.,.5,1.])
    monkeypatch.setitem(heartbeat_until.__globals__,"monotonic",lambda:next(clock))
    attempts=[]
    pauses=[]
    def denied(*args,**kwargs):
        attempts.append(1)
        raise PermissionError("fixture persistent denial")
    monkeypatch.setattr(type(path),"read_text",denied)
    with pytest.raises(AssertionError,match="expected state") as failure:
        heartbeat_until(path,lambda row:row["work_state"]=="paused",timeout=1,pause=pauses.append)
    assert isinstance(failure.value.__cause__,PermissionError)
    assert len(attempts)==2 and len(pauses)==1


def test_slow_get_keeps_liveness_separate_from_parsed_progress(tmp_path):
    path=tmp_path/"heartbeat.json"
    entered=Event();release=Event()
    with ServiceHeartbeat(path,"source_discovery") as heartbeat:
        def fetch(_):
            entered.set()
            assert release.wait(5)
            return 404,{},b"not found"
        thread=Thread(target=lambda:heartbeat.wrap_fetch(fetch)("https://catalog.example.org/item"))
        thread.start()
        try:
            assert entered.wait(3)
            state=heartbeat_until(path,lambda row:row["http_in_flight"])
            assert state["http_in_flight"] and state["work_active"]
            assert "last_progress_utc" not in state
        finally:
            release.set();thread.join(3)
        heartbeat.report({"work_state":"active","attempted":1,"parsed_responses":0})
    assert "last_progress_utc" not in json.loads(path.read_text())


def test_unusable_robots_response_cools_down_instead_of_spinning(tmp_path):
    with closing(Frontier(tmp_path/"robots.db")) as f:
        p=PageFrontier(f)
        p.init(scoped("http://catalog.example.org/"))
        calls=[]
        def fetch(url):
            calls.append(url)
            return 200,{"content-type":"text/html"},b"<html>Login wall</html>"
        opts=dict(daily_budget=None,interval=0,max_depth=None,max_children=None,user_agent="test",fetch=fetch)
        assert watch_tick(p,**opts)["attempted_this_run"]==1
        waiting=watch_tick(p,**opts)
        assert waiting["attempted_this_run"]==0 and waiting["idle_reason"]=="provider_wait"
        assert len(calls)==1 and waiting["next_ready_at"] is not None


def test_page_access_denial_is_queued_with_finite_next_probe(tmp_path):
    import time
    with closing(Frontier(tmp_path/"access.db")) as f:
        p=PageFrontier(f)
        p.init(scoped("http://catalog.example.org/"))
        scope=f.db.execute("SELECT id FROM page_scopes").fetchone()[0]
        start=time.time()
        with f.db:
            f.db.execute("INSERT INTO robots_cache VALUES('http://catalog.example.org',NULL,404,?)",(start,))
        opts=dict(daily_budget=None,interval=0,max_depth=None,max_children=None,user_agent="test",
                  fetch=lambda _:(403,{"retry-after":"120"},b"restricted"))
        assert watch_tick(p,**opts)["attempted_this_run"]==1
        waiting=watch_tick(p,**opts)
        assert waiting["idle_reason"]=="authorization_wait" and waiting["attempted_this_run"]==0
        probe=waiting["authorization_blocked_hosts"][0]["next_probe_epoch"]
        assert 119<=probe-start<=122


def test_explicit_long_crawl_delay_and_visit_window_have_a_due_time(tmp_path):
    from datetime import datetime,timezone
    from protego import Protego
    from creeperman.source_pages import robots_window_ready
    policy=Protego.parse("User-agent: *\nVisit-time: 2300-0600\n")
    noon=datetime(2026,12,3,12,tzinfo=timezone.utc).timestamp()
    assert robots_window_ready([policy.visit_time("test")],noon)==datetime(2026,12,3,23,tzinfo=timezone.utc).timestamp()
    with closing(Frontier(tmp_path/"delay.db")) as f:
        p=PageFrontier(f)
        p.init(scoped("http://catalog.example.org/"))
        opts=dict(daily_budget=None,interval=0,max_depth=None,max_children=None,user_agent="test",
            fetch=lambda _:(200,{"content-type":"text/plain"},b"User-agent: *\nCrawl-delay: 7200\n"))
        assert watch_tick(p,**opts)["attempted_this_run"]==1
        waiting=watch_tick(p,**opts)
        assert waiting["attempted_this_run"]==0 and waiting["next_ready_at"] is not None


def test_restart_preserves_known_progress_only_for_the_same_database(tmp_path):
    path=tmp_path/"heartbeat.json"
    with ServiceHeartbeat(path,"source_discovery",db=tmp_path/"first.db") as heartbeat:
        heartbeat.report({"work_state":"active","parsed_responses":1,"new_source_candidates_this_tick":1})
    before=json.loads(path.read_text())["last_progress_utc"]
    with ServiceHeartbeat(path,"source_discovery",db=tmp_path/"first.db") as heartbeat:
        heartbeat.report({"work_state":"queue_empty","parsed_responses":0})
    assert json.loads(path.read_text())["last_progress_utc"]==before
    with ServiceHeartbeat(path,"source_discovery",db=tmp_path/"different.db"):
        pass
    assert "last_progress_utc" not in json.loads(path.read_text())
