"""Target-object page admission against genuine HTML and retained queue state."""
from contextlib import closing
import json
import time

import pytest

from creeperman import source_page_relevance, source_routing
from creeperman.source_candidates import set_disposition
from creeperman.source_frontier import Frontier, resource
from creeperman.source_pages import PageFrontier, SCHEMA


SEED = "https://library.example.org/sources"
GAME = "https://huggingface.co/datasets/example/counter-strike-map-tags"
ASSET = GAME + "/blob/main/logo.svg"
ARCHIVE = "https://huggingface.co/datasets/example/web-archive-1996"


def config(*urls):
    from urllib.parse import urlsplit
    return {"schema": SCHEMA, "scopes": [{"host": urlsplit(url).hostname,
        "paths": [urlsplit(url).path], "seeds": [url], "family": "historical-source-guide"} for url in urls]}


def observe(frontier, url, identity="edition"):
    with frontier.db:
        frontier.observe("retained-catalog:" + identity,"catalog",resource(
            "dataset_record",identity,url=url,title="Web archive collection",
            temporalCoverage="1996/1996"),0)


@pytest.mark.parametrize("retained", [False, True])
def test_generic_dataset_and_svg_never_authorize_pages_but_same_host_archive_does(tmp_path, retained):
    raw = (f"<h2>Datasets</h2><ul><li><a href='{GAME}'>Counter-Strike map labels</a></li>"
           f"<li><a href='{ASSET}'>Web archive collection logo</a></li>"
           f"<li><a href='{ARCHIVE}'>1996 Web archive collection</a></li></ul>").encode()
    with closing(Frontier(tmp_path / "sources.db")) as f:
        pages = PageFrontier(f)
        pages.init(config(SEED))
        with f.db:
            doc = f.import_document_bytes(raw,"html",SEED,"iipc-finding-aids")
            # Reproduce the already queued tasks produced by the earlier gate.
            for url in (GAME, ASSET):
                sid = pages.source_scope(url,"iipc-finding-aids",doc)
                pages.enqueue(url,sid,1,100,doc,source_probe=True)
                if retained:
                    f.import_document_bytes(b"<a href='/datasets/another-game'>Dataset</a>",
                                            "html",url,"iipc-finding-aids")
        fetched = []
        def fetch(url):
            fetched.append(url)
            if url == "https://huggingface.co/robots.txt":
                return 404, {}, b""
            assert url == ARCHIVE
            return 200, {"content-type":"text/html"}, b"<p>Historical collection metadata</p>"
        report = pages.run(10,0,None,None,"test",fetch)
        assert fetched == ["https://huggingface.co/robots.txt",ARCHIVE]
        states = dict(f.db.execute("SELECT url,state FROM page_tasks"))
        assert states == {SEED:"reused_local",GAME:"relevance_blocked",ASSET:"relevance_blocked",ARCHIVE:"parsed"}
        assert report["attempted_this_run"] == 2
        assert source_page_relevance.prior(f.db,ASSET)["reason"] == "page_non_document_asset"
        assert source_page_relevance.prior(f.db,GAME)["reason"] == "page_target_object_missing"
        assert pages.reuse_local()["page_relevance"]["examined"] == 0


def test_replaced_scope_is_inactive_after_restart_and_new_object_can_rebind(tmp_path):
    old, current = "https://old.example.org/datasets", SEED
    path = tmp_path / "sources.db"
    with closing(Frontier(path)) as f:
        pages = PageFrontier(f)
        pages.init(config(old))
        old_scope = f.db.execute("SELECT scope FROM page_tasks WHERE url=?",(old,)).fetchone()[0]
        pages.init(config(current))
        with f.db:
            f.import_document_bytes(b"<p>Current finding aid</p>","html",current,"guide")
        def forbidden(url):
            raise AssertionError("stale configured seed reached HTTP: " + url)
        pages.run(10,0,None,None,"test",forbidden)
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?",(old,)).fetchone()[0] == "scope_excluded"
        assert source_page_relevance.prior(f.db,old)["reason"] == "page_scope_inactive"
        assert f.db.execute("SELECT 1 FROM page_scopes WHERE id=?",(old_scope,)).fetchone()
    with closing(Frontier(path)) as f:
        pages = PageFrontier(f)
        assert [scope["seeds"] for _,scope in pages.configured_scopes()] == [[current]]
        observe(f,old)
        assert source_routing.drain_pages(pages,100)["delivered"] == 1
        row = f.db.execute("SELECT * FROM page_tasks WHERE url=?",(old,)).fetchone()
        assert row["state"] == "queued" and row["scope"] != old_scope
        assert source_page_relevance.evaluate(f.db,row)["allowed"]


def test_legacy_discovery_opt_out_survives_until_current_config_is_supplied(tmp_path):
    with closing(Frontier(tmp_path / "sources.db")) as f:
        pages = PageFrontier(f)
        pages.init({**config(SEED),"discover_sources":False})
        with f.db:
            # A pre-upgrade database has the old boolean and historical scope
            # rows, but has never recorded a current configuration snapshot.
            f.db.execute("DELETE FROM settings WHERE key=?",(source_page_relevance.CONFIG_KEY,))
        observe(f,ARCHIVE)
        def forbidden(url):
            raise AssertionError("legacy discovery opt-out was widened: " + url)
        assert pages.run(10,0,None,None,"test",forbidden)["attempted_this_run"] == 0
        assert not pages.discover_sources() and pages.configured_scopes() == []
        assert dict(f.db.execute("SELECT url,state FROM page_tasks")) == {SEED:"scope_excluded"}
        pages.init(config())
        assert source_routing.drain_pages(pages,100)["delivered"] == 1
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?",(ARCHIVE,)).fetchone()[0] == "queued"


def test_weak_pending_parent_does_not_authorize_enclosure_descendants(tmp_path):
    child = GAME + "/tree/main/maps"
    with closing(Frontier(tmp_path / "sources.db")) as f:
        pages = PageFrontier(f)
        pages.init(config(SEED))
        with f.db:
            f.import_document_bytes(f"<h2>Datasets</h2><ul><li><a href='{GAME}'>Counter-Strike maps</a></li></ul>".encode(),
                                    "html",SEED,"historical-family-label")
            doc = f.import_document_bytes(f"<a href='{child}' rel='enclosure'>Data files</a>".encode(),
                                         "html",GAME,"historical-family-label")
            witness = f.db.execute("SELECT resource_id,locator FROM observations WHERE parent=?",(doc,)).fetchone()
            sid = pages.source_scope(child,"historical-family-label",doc)
            pages.enqueue(child,sid,1,100,doc,source_probe=True)
            f.db.execute("INSERT INTO page_link_witnesses VALUES(?,?,?,?)",(child,doc,*witness))
        assert not source_page_relevance.object_context(f.db,GAME)
        decision = source_page_relevance.evaluate(f.db,dict(url=child,scope=sid))
        assert not decision["allowed"]


def test_source_withdrawn_after_robots_cannot_reach_page_get(tmp_path):
    with closing(Frontier(tmp_path / "sources.db")) as f:
        pages = PageFrontier(f)
        pages.init(config())
        observe(f,ARCHIVE)
        cid = f.db.execute("SELECT id FROM source_candidates WHERE url=?",(ARCHIVE,)).fetchone()[0]
        fetched = []
        def fetch(url):
            fetched.append(url)
            assert url == "https://huggingface.co/robots.txt"
            set_disposition(f,cid,"dismissed","operator withdrew this concrete source")
            return 404, {}, b""
        result = pages.run(10,0,None,None,"test",fetch)
        assert result["attempted_this_run"] == 1
        assert fetched == ["https://huggingface.co/robots.txt"]
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?",(ARCHIVE,)).fetchone()[0] == "relevance_blocked"
        assert f.db.execute("SELECT count(*) FROM page_requests WHERE kind='page'").fetchone()[0] == 0


def test_default_exploration_reaches_global_oldest_beyond_128_fresh_scopes(tmp_path):
    with closing(Frontier(tmp_path / "sources.db")) as f:
        pages = PageFrontier(f)
        pages.init(config(SEED))
        old_scope = f.db.execute("SELECT scope FROM page_tasks WHERE url=?",(SEED,)).fetchone()[0]
        for index in range(140):
            observe(f,ARCHIVE + f"-part-{index:03d}",str(index))
        source_routing.drain_pages(pages,200)
        with f.db:
            f.db.execute("INSERT OR REPLACE INTO page_schedule_scopes VALUES(?,100)",(old_scope,))
            f.db.execute("INSERT OR REPLACE INTO settings VALUES('page-default-selection:network','4')")
            pages._save_robots("https://library.example.org","test",404,b"",{},time.time(),time.time())
        fetched = []
        def fetch(url):
            fetched.append(url)
            assert url == SEED
            return 200, {"content-type":"text/html"}, b"<p>Selected oldest source</p>"
        assert pages.run(1,0,None,None,"test",fetch)["pages_parsed_this_run"] == 1
        assert fetched == [SEED]
        assert f.db.execute("SELECT count(*) FROM page_tasks WHERE state='queued'").fetchone()[0] == 140



def test_historical_iso_link_needs_a_separate_live_source_witness(tmp_path):
    old = "http://legacy.example.org/internet-directory.html"
    archived = "https://archive.org/details/fixture-historical-directory"
    iso = "https://archive.org/download/fixture/Fixture.ISO"
    parent = "fixture:retained-iso-parser"
    with closing(Frontier(tmp_path / "historical.db")) as f:
        pages = PageFrontier(f)
        pages.init(config(SEED))
        with f.db:
            item = resource("locator_hint", old, title="1996 Internet Directory", url=old,
                            anchor_text="1996 Internet Directory")
            f.observe(parent, "source_parser", item, 1)
            sid = pages.source_scope(old, "historical-media-inventory", parent)
            pages.enqueue(old, sid, 0, 25, parent, "retained parser link", source_probe=True)
            f.db.execute("INSERT INTO source_parsed_link_sources VALUES(?,?,?,?,?,?,?,?)",
                (parent, iso, "1" * 64, 1,
                 "2" * 64, 1, "{}", "{}"))
        rows = {row["url"]:row for row in f.db.execute("SELECT * FROM page_tasks")}
        assert source_page_relevance.evaluate(f.db, rows[old])["reason"] == "historical_media_reference_only"
        assert not source_page_relevance._historical_media_reference(
            {"parser_source_url": iso}, {"provider": "source_parser", "url": archived})
        source_page_relevance.reconcile(pages, 100)
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?", (old,)).fetchone()[0] == "relevance_blocked"
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
        with f.db:
            f.import_document_bytes(
                f'<a href="{old}">Historical Internet Directory collection</a>'.encode(),
                "html", SEED, "historical-source-guide")
        assert source_page_relevance.evaluate(f.db, rows[old])["allowed"]
