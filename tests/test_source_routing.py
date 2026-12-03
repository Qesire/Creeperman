from contextlib import closing
import hashlib
import json
from urllib.parse import urlsplit

from creeperman import optical_catalog, source_routing
from creeperman.source_candidates import set_disposition
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA, watch_tick


ROOT = "http://cd.textfiles.com/amigaacs/"
PAGES = "https://catalog.example.org/collections/"
PAPER = "https://papers.example.org/1999/catalog"
LISTING = b"<h1>Index of edition</h1><a href='AmigaReport/'>AmigaReport</a>"


def article(f, urls, origin=PAPER):
    with f.db:
        return f.import_document_bytes("".join(f"<a href='{url}'>Internet directory</a>" for url in urls).encode(),
                                       "html", origin, "research-catalog")


def test_external_handoff_recovers_origins_reopens_and_accepts_a_late_original(tmp_path):
    src, dst = tmp_path / "research.sqlite", tmp_path / "optical.sqlite"
    with closing(Frontier(dst)) as optical, closing(Frontier(src)) as meta:
        optical_catalog.initialize(optical, [ROOT, ROOT+"retired/"])
        urls = [ROOT+"edition/", ROOT+"open-later/", ROOT+"retired/edition/", ROOT+"image.iso",
                "http://cd.textfiles.com/some-other-edition/"]
        article(meta, urls)
        with meta.db:
            meta.import_document_bytes(LISTING, "html", urls[0], "saved-optical")
        closed = meta.db.execute("SELECT id FROM source_candidates WHERE url=?", (urls[1],)).fetchone()[0]
        set_disposition(meta, closed, "dismissed", "edition review")
        handoff = lambda: source_routing.drain_optical(optical, [ROOT], source_db=src, limit=1)
        while handoff()["more"]:
            pass
        assert {r[0] for r in optical.db.execute("SELECT url FROM optical_tasks")} == {urls[0],urls[2]}
        assert optical.db.execute("SELECT root FROM optical_tasks WHERE url=?", (urls[2],)).fetchone()[0]==ROOT
        assert optical_catalog.process_saved(optical, 10)["directories"] == 1
        assert optical.db.execute("SELECT 1 FROM optical_tasks WHERE url=?", (urls[0]+"AmigaReport/",)).fetchone()
        set_disposition(meta, closed, "pending", "verified edition scope")
        assert handoff()["delivered"] == 1
        with optical.db:
            optical.db.execute("UPDATE optical_tasks SET state='fetching' WHERE url=?", (urls[1],))
        with meta.db:
            meta.import_document_bytes(LISTING, "html", urls[1], "saved-optical")
        assert handoff()["snapshot_bytes"] == len(LISTING)
        task = optical.db.execute("SELECT state,sha FROM optical_tasks WHERE url=?", (urls[1],)).fetchone()
        assert tuple(task) == ("saved",hashlib.sha256(LISTING).hexdigest())
        assert handoff()["scanned"] == 0
    with closing(Frontier(dst)) as optical:
        assert source_routing.drain_optical(optical,[ROOT],source_db=src)["scanned"] == 0
        assert optical.db.execute("SELECT count(*) FROM source_probe_receipts").fetchone()[0] == 3


def test_same_db_late_witness_and_atomic_cursor_and_scope_growth(tmp_path, monkeypatch):
    with closing(Frontier(tmp_path/"all.sqlite")) as frontier:
        optical_catalog.initialize(frontier, [ROOT, ROOT+"sibling/"])
        article(frontier, [ROOT+"sibling/collection/"])
        assert source_routing.drain_optical(frontier,[ROOT+"other/"])["delivered"] == 0
        register = optical_catalog.register_lead
        def interrupt(*args, **kwargs):
            register(*args, **kwargs)
            raise RuntimeError("interrupt publishing")
        monkeypatch.setattr(optical_catalog, "register_lead", interrupt)
        import pytest
        with pytest.raises(RuntimeError, match="interrupt publishing"):
            source_routing.drain_optical(frontier,[ROOT])
        assert frontier.db.execute("SELECT count(*) FROM optical_tasks").fetchone()[0] == 0
        monkeypatch.setattr(optical_catalog, "register_lead", register)
        assert source_routing.drain_optical(frontier,[ROOT])["delivered"] == 1
        assert frontier.db.execute("SELECT state FROM source_candidates").fetchone()[0] == "pending"


def test_page_consumer_reuses_new_independent_probe_and_preserves_recursive_bounds(tmp_path):
    with closing(Frontier(tmp_path/"source.sqlite")) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema":SCHEMA,"discover_sources":False,"scopes":[{
            "host":urlsplit(PAGES).hostname,"paths":["/collections"],"seeds":[PAGES],"family":"guide"}]})
        first, child, far = (PAGES+x for x in ("first","child","far"))
        with frontier.db:
            frontier.import_document_bytes(b"known", "html", PAGES, "catalog")
        article(frontier, [first, "https://other.example.org/scope/"])
        article(frontier, [child, far], first)
        with frontier.db:
            frontier.import_document_bytes(b"<p>stored</p>", "html", child, "catalog")
        # No network or annual attribution; the bounded crawler only expands its first ranked child.
        report = pages.reuse_local(max_children=1,max_depth=0)
        assert report["source_handoff"]["delivered"] == 1
        assert report["reused_local_this_run"]==2
        assert set(map(tuple,frontier.db.execute("SELECT url,depth FROM page_tasks"))) == {(PAGES,0),(first,0),(child,1)}
        assert pages.reuse_local(max_depth=0)["reused_local_this_run"] == 0


def test_legacy_external_schema_migrates_and_reopens_without_losing_candidates(tmp_path):
    path = tmp_path / "old"
    with closing(Frontier(path)) as meta:
        article(meta, [ROOT+"old/"])
        with meta.db:
            for (name,) in meta.db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'source_probe_%'").fetchall():
                meta.db.execute(f"DROP TRIGGER {name}")
            meta.db.execute("DELETE FROM settings WHERE key='source-probe-feed-v1'")
            meta.db.execute("DROP TABLE source_probe_changes")
    with closing(Frontier(tmp_path/"target")) as optical:
        optical_catalog.initialize(optical, [ROOT])
        assert source_routing.drain_optical(optical,[ROOT],source_db=path)["delivered"] == 1
        assert source_routing.drain_optical(optical,[ROOT],source_db=path)["scanned"] == 0
        with closing(Frontier(path)) as meta:
            article(meta, [ROOT+"new/"])
        source_routing.drain_optical(optical,[ROOT],source_db=path)
        assert optical.db.execute("SELECT count(*) FROM optical_tasks").fetchone()[0] == 2


def test_page_watch_retries_transients_and_honors_shared_daily_budget(tmp_path, monkeypatch):
    from creeperman import source_pages
    clock = source_pages.time.time
    monkeypatch.setattr(source_pages.time, "time", lambda: clock()+8)
    with closing(Frontier(tmp_path/"db")) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema":SCHEMA,"scopes":[{
            "host":urlsplit(PAGES).hostname,"paths":["/collections"],"seeds":[PAGES],"family":"guide"}]})
        replies = iter([(404, {}, b""), (503, {"retry-after":"600"}, b""), (200, {"content-type":"text/html"}, b"ok")])
        opts = dict(daily_budget=2, interval=3,max_depth=2,max_children=3,user_agent="archive",
                    fetch=lambda _:next(replies))
        # Separate physical budgets for robots and page, including the 503.
        assert watch_tick(pages, **opts)["requests_today"] == 1
        assert watch_tick(pages, **opts)["requests_today"] == 2
        assert pages.summary()["page_states"] == {"queued":1}
        with frontier.db:
            frontier.db.execute("UPDATE page_cooldown SET until_epoch=0")
        assert watch_tick(pages, **opts)["attempted_this_run"] == 0
        assert watch_tick(pages, **{**opts, "daily_budget":3})["requests_today"] == 3
        assert pages.summary()["page_states"] == {"parsed":1}


def test_both_producers_share_the_window_and_recheck_dispositions_before_fetch(tmp_path):
    path = tmp_path / "meta.sqlite"
    with closing(Frontier(path)) as meta, closing(Frontier(tmp_path/"optical.sqlite")) as optical:
        local = [ROOT+f"local{i}/" for i in range(4)]
        remote = [ROOT+f"remote{i}/" for i in range(4)]
        optical_catalog.initialize(optical, [ROOT])
        article(meta, remote)
        article(optical, local)
        for n in range(8):
            report = source_routing.drain_optical(optical,[ROOT],source_db=path,limit=1)
            assert report["scanned"] == report["delivered"] == 1
            tasks = {r[0] for r in optical.db.execute("SELECT url FROM optical_tasks")}
            assert len(tasks)==n+1
            assert len(tasks.intersection(remote)) == (n+1)//2
        assert source_routing.network_allowed(optical,remote[0])
        cid = meta.db.execute("SELECT id FROM source_candidates WHERE url=?", (remote[0],)).fetchone()[0]
        set_disposition(meta,cid,"dismissed","processed edition")
        assert not source_routing.network_allowed(optical,remote[0])
        set_disposition(meta,cid,"pending","unread separate members")
        assert source_routing.network_allowed(optical,remote[0])
        set_disposition(meta,cid,"deferred","access restriction")
        assert not source_routing.network_allowed(optical,remote[0])
        # An explicit manual directory intake maintains its independent authority.
        with optical.db:
            optical_catalog.register_lead(optical,remote[0])
        assert source_routing.network_allowed(optical,remote[0])


def test_page_follow_restart_reuses_the_committed_response_and_counts_interruption(tmp_path):
    with closing(Frontier(tmp_path/"db")) as f:
        p=PageFrontier(f)
        p.init({"schema":SCHEMA,"scopes":[{"host":urlsplit(PAGES).hostname,"paths":["/collections"],
                                          "seeds":[PAGES],"family":"test"}]})
        scope=p.db.execute("SELECT id FROM page_scopes").fetchone()[0]
        p.fetch_one(PAGES,scope,"page",lambda _:(200,{"content-type":"text/html"},b"retained"),3,lambda _:None)
        assert p.summary()["page_states"]=={"started":1}
        p.recover(4)
        assert p.summary()["page_states"]=={"parsed":1}
        assert p.summary()["request_kinds"]=={"page":1}
