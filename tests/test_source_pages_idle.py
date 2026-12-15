from contextlib import closing
import sqlite3
from types import SimpleNamespace
import pytest
from creeperman import source_pages
from creeperman.source_frontier import Frontier
from test_source_pages_robots_recovery import crawler, AGENT, T, run
from test_source_pages_production import scoped


def test_already_denied_evaluation_allows_a_concurrent_writer(crawler, monkeypatch):
    from creeperman import source_page_relevance
    def deny(*args,**kwargs):
        return 200,{"cache-control":"max-age=60"},b"User-agent: *\nDisallow: /\n"
    assert run(crawler,deny)["attempted_this_run"]==1
    base=source_page_relevance.evaluate
    path=crawler.f.db.execute("pragma database_list").fetchone()[2]
    observed=[]
    with closing(sqlite3.connect(path,timeout=0)) as peer:
        def watched(*a,**kw):
            assert not crawler.f.db.in_transaction
            peer.execute("BEGIN IMMEDIATE")
            peer.rollback()
            observed.append(True)
            return base(*a,**kw)
        monkeypatch.setattr(source_page_relevance,"evaluate",watched)
        assert crawler.pages._recover_robots_denials(AGENT,None)
    assert observed


@pytest.mark.parametrize('reason,ready,stop_at,expected',[
    ('authorization_wait',60,0,5),('robots_wait',60,0,5),('robots_wait',1.25,0,1.25),
    ('provider_wait',60,0,0),('queue_empty',60,0,0),('authorization_wait',60,.5,.5)])
def test_shared_clock_wakeup_preserves_stop_and_earlier_retry(tmp_path,monkeypatch,reason,ready,stop_at,expected):
    path=tmp_path/'idle.db'
    elapsed=[0.];ticks=[]
    class Stop:
        def is_set(self):
            return len(ticks)>=2 or bool(stop_at and elapsed[0]>=stop_at)
        def wait(self,seconds):
            elapsed[0]+=seconds
    options=SimpleNamespace(db=path,scopes=None,heartbeat=None,stop_file=None,daily_budget=None,
        interval=0,max_depth=None,max_children=None,max_local_pages=24,user_agent="fixture",idle_seconds=15)
    with closing(Frontier(path))as f,closing(sqlite3.connect(path,timeout=1))as peer:
        pages=source_pages.PageFrontier(f)
        def tick(*a,**kw):
            ticks.append(elapsed[0])
            with peer:peer.execute("INSERT OR REPLACE INTO settings VALUES('unrelated-change',?)",(str(len(ticks)),))
            return dict(source_handoff={'more':False},attempted_this_run=0,reused_local_this_run=0,
                        idle_reason=reason,next_ready_at=1000+ready)
        monkeypatch.setattr(source_pages,"watch_tick",tick)
        monkeypatch.setattr(source_pages,"time",SimpleNamespace(monotonic=lambda:elapsed[0],time=lambda:1000))
        source_pages.follow(pages,options,None,stop=Stop(),report=lambda x:None)
    assert elapsed[0]==expected
    assert len(ticks)==(1 if stop_at else 2)

