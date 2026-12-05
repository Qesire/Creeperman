"""Source discovery regression fixtures; no network or competition data."""
from contextlib import closing
import json
from pathlib import Path
from urllib.parse import urlsplit
import pytest

from creeperman.source_frontier import Frontier, SCHEMA, endpoint, spec, parsed, route_url, document_links, continuation, digest, resource
from creeperman.source_pages import PageFrontier, in_scope, page_url

def body(d):return json.dumps(d).encode()
def seed(f,*items):
    f.init({"schema":SCHEMA,"seeds":[{"family":family,"provider":p,"action":a,"key":k} for family,p,a,k in items]})
def rows(f,table):
    return [dict(r) for r in f.db.execute("SELECT * FROM "+table)]

def test_catalog_to_files(tmp_path):
    f=Frontier(tmp_path/"source.sqlite")
    seed(f,("directory","ia","search","2001 historical web directory"))
    calls=[]
    def fetch(url):
        calls.append(url)
        if "advancedsearch.php" in url:
            return 200,{},body({"response":{"docs":[{"identifier":"fixture-directory","title":"2001 web directory"}]}})
        assert url=="https://archive.org/metadata/fixture-directory"
        return 200,{},body({"metadata":{"identifier":"fixture-directory","title":"directory mirror","date":"2020"},
          "files":[{"name":"content-2001.rdf.gz","size":"123","source":"original","md5":"abc"}]})
    r=f.run(providers=["ia"],limit=2,interval=3,fetch=fetch,sleeper=lambda _:None)
    assert r["attempted_this_run"]==2
    assert r["task_states"]=={"parsed":2}
    f.export(tmp_path/"export")
    x=[json.loads(l) for l in (tmp_path/"export"/"file_review.jsonl").read_text().splitlines()]
    assert x[0]["url"]=="https://archive.org/download/fixture-directory/content-2001.rdf.gz"
    assert x[0]["year_mentions"]==[2001] and x[0]["historical_year_verified"] is False
    assert r["verified_new_eed"] is None
    seed(f,("directory","ia","search","2001 historical web directory"))
    assert f.run(providers=["ia"],limit=2,interval=3,fetch=fetch,sleeper=lambda _:None)["attempted_this_run"]==0
    assert len(calls)==2
    assert len(rows(f,"bodies"))==2
    f.close()

def test_zenodo_doi_and_record_link_share_seed_task(tmp_path):
    f = Frontier(tmp_path / "source.sqlite")
    seed(f, ("public-projection", "zenodo", "detail", "8408539"))
    links = (b'<a href="https://doi.org/10.5281/zenodo.8408539">DOI</a>'
             b'<a href="https://zenodo.org/records/8408539">dataset</a>')
    with f.db:
        f.import_document_bytes(links, "html", "https://library.example.org/paper", "paper")
    tasks = rows(f, "tasks")
    assert [json.loads(task["spec"]) for task in tasks] == [spec("zenodo", "detail", "8408539")]
    assert len([edge for edge in rows(f, "edges") if edge["child"] == tasks[0]["id"]]) == 3
    f.close()

    for doi in ("10.1234/zenodo.8408539", "10.5281/zenodo.8408539a"):
        assert route_url("https://doi.org/" + doi) == [spec("doi", "detail", doi)]


def test_four_provider_contracts():
    t=spec("datacite","detail","10.5281/zenodo.123")
    rs,cs,_=parsed(t,{"data":{"id":"10.5281/zenodo.123","attributes":{"doi":"10.5281/zenodo.123",
       "titles":[{"title":"Early web collection 2000"}],"url":"https://zenodo.org/records/123",
       "types":{"resourceTypeGeneral":"Dataset"},"publicationYear":2024,
       "relatedIdentifiers":[{"relatedIdentifierType":"DOI","relationType":"IsSupplementTo","relatedIdentifier":"10.1000/paper"}]}}})
    assert any(r["metadata_date"]==2024 for r in rs if "metadata_date" in r)
    assert any(t["provider"]=="zenodo" and t["key"]=="123" for t,_,_ in cs)
    assert any(t["key"]=="10.1000/paper" for t,_,_ in cs)
    rs,_,_=parsed(spec("zenodo","detail","123"),{"id":123,"metadata":{"title":"web archive 1998","access_right":"open"},
       "files":[{"key":"urls.csv","links":{"self":"https://zenodo.org/api/files/fixture/urls.csv"},"checksum":"md5:abc","size":100}]})
    assert any(r["kind"]=="file_descriptor" and r["declared_checksum"]=="md5:abc" for r in rs)
    rs,cs,_=parsed(spec("crossref","detail","10.1000/paper"),{"message":{"DOI":"10.1000/paper","title":["web crawl 1999"],
       "reference":[{"DOI":"10.1000/other","article-title":"original crawl list 1999"}]}})
    assert any(r["kind"]=="doi_relation" for r in rs)
    assert len(cs)==1 and cs[0][0]["provider"]=="doi"
    assert route_url("https://unrelated.example.net/archive/download")==[]
    assert "query.bibliographic" in endpoint(spec("crossref","search","web crawl"))
    with pytest.raises(ValueError):spec("crossref","detail","10.1234/../../admin")

def test_fanout_provenance_and_admission(tmp_path):
    f=Frontier(tmp_path/"f.db")
    seed(f,("research","crossref","search","web collection 2001"))
    f.run(providers=["crossref"],limit=1,interval=3,max_children=1,fetch=lambda u:
          (200,{},body({"message":{"items":[{"DOI":f"10.1000/{n}","title":[f"web archive 2001 {n}"]} for n in range(3)]}})),
          sleeper=lambda _:None)
    assert len(rows(f,"proposals"))==3 and len(rows(f,"tasks"))==2
    assert f.summary()["unadmitted_proposals"]==2
    ids={r["id"] for r in rows(f,"tasks")}
    p=next(r for r in rows(f,"proposals") if r["child"] not in ids)
    f.admit(p["child"]);assert len(rows(f,"tasks"))==3
    f.close()

def test_failure_state_and_no_retry(tmp_path):
    f=Frontier(tmp_path/"f.db")
    seed(f,("a","ia","search","a"),("b","ia","search","b"),("c","datacite","search","c"))
    seen=[]
    def fetch(u):
        seen.append(u)
        if urlsplit(u).hostname=="archive.org":return 503,{"retry-after":"3600"},b"temporarily unavailable"
        return 200,{},body({"data":[]})
    r=f.run(providers=["ia","datacite"],limit=3,interval=3,fetch=fetch,sleeper=lambda _:None)
    assert len(seen)==2
    assert r["blocked_this_run"]==["ia"]
    assert r["task_states"]=={"http_error":1,"parsed":1,"queued":1}
    assert f.run(providers=["ia"],limit=3,interval=3,fetch=fetch,sleeper=lambda _:None)["attempted_this_run"]==0
    f.close()

def test_document_link_import(tmp_path):
    raw=b'<base href="https://library.example.org/catalog/"><a href="old.rdf.gz">2001 web directory</a><a href="https://archive.org/details/fixture">scan</a><a href="https://else.example.org/">external</a><meta name="citation_doi" content="10.1000/paper">'
    p=tmp_path/"doc.html";p.write_bytes(raw)
    f=Frontier(tmp_path/"f.db")
    with f.db:f.import_document(p,"html","https://library.example.org/current","publisher")
    assert len(rows(f,"documents"))==1
    a=[json.loads(r["body"]) for r in rows(f,"resources")]
    assert any(r["url"]=="https://library.example.org/catalog/old.rdf.gz" and r["kind"]=="file_locator_hint" for r in a)
    assert len(rows(f,"tasks"))==2
    assert all(r["historical_year_verified"] is False for r in a)
    f.close()

def scope():
    return {"schema":"source-page-scopes-v1","scopes":[{"host":"library.example.org","paths":["/catalog"],
          "family":"directory","seeds":["https://library.example.org/catalog"]}]}

def test_scoped_pages_and_robots(tmp_path):
    f=Frontier(tmp_path/"f.db");p=PageFrontier(f);p.init(scope())
    seen=[]
    def fetch(u):
        seen.append(u)
        if u.endswith("/robots.txt"):return 200,{"content-type":"text/plain"},b"User-agent: *\nDisallow: /catalog/private\nCrawl-delay: 4\n"
        if u.endswith("/catalog"):
            return 200,{"content-type":"text/html"},b'<a href="/catalog/issue1999">web directory 1999</a><a href="/catalog/private">Web archive collection</a><a href="/catalog/file.rdf.gz">2001 dump</a><a href="/outside">outside</a><a href="https://another.example.org/catalog">other</a><a href="https://archive.org/details/item123">item</a>'
        assert u.endswith("/catalog/issue1999")
        return 200,{"content-type":"text/html"},b'<a href="https://library.example.org/catalog">back</a>'
    r=p.run(10,3,2,10,"FixtureBot/1.0",fetch,sleeper=lambda _:None)
    assert len(seen)==3 and r["attempted_this_run"]==3
    assert r["page_states"]=={"parsed":2,"robots_disallowed":1}
    assert r["request_kinds"]=={"page":2,"robots":1}
    assert any(r["spec"].find("item123")>=0 for r in rows(f,"tasks"))
    a=[json.loads(r["body"]) for r in rows(f,"resources")]
    assert any(r["url"].endswith("file.rdf.gz") and r["kind"]=="file_locator_hint" for r in a)
    assert p.run(5,3,2,10,"FixtureBot/1.0",fetch,sleeper=lambda _:None)["attempted_this_run"]==0
    assert not in_scope("https://library.example.org/catalogue",scope()["scopes"][0])
    assert not in_scope("https://library.example.org/catalog/%2e%2e/outside",scope()["scopes"][0])
    f.close()

def test_robots_budget_and_unknown_policy(tmp_path):
    f=Frontier(tmp_path/"f.db");p=PageFrontier(f);p.init(scope())
    seen=[]
    def fail(u):
        seen.append(u);return 503,{"retry-after":"3600"},b"temporarily unavailable"
    r=p.run(10,3,1,4,"FixtureBot",fail,sleeper=lambda _:None)
    assert r["attempted_this_run"]==1 and seen[0].endswith("robots.txt")
    assert r["page_states"]=={"queued":1}
    assert p.run(10,3,1,4,"FixtureBot",fail,sleeper=lambda _:None)["attempted_this_run"]==0
    f.close()

def test_seed_configs(tmp_path):
    root=Path(__file__).resolve().parents[1]
    f=Frontier(tmp_path/"f.db")
    f.init(json.loads((root/"config/source_frontier_seeds.json").read_text(encoding="utf-8")))
    p=PageFrontier(f);p.init(json.loads((root/"config/source_page_scopes.json").read_text(encoding="utf-8")))
    assert f.summary()["task_states"]["queued"]>=10
    assert p.summary()["page_states"]["queued"]>=4
    f.close()


def test_document_role_binds_explicit_original_scope_and_preserves_it_on_discovery_reuse(tmp_path):
    from creeperman.source_semantics import describe
    url = "https://custodian.example.org/edition.html"
    declared = describe({"kind":"file_descriptor","identity":url,"url":url,
                         "temporalCoverage":"1998/1999","metadata_locator":"edition-catalog#coverage"})
    with closing(Frontier(tmp_path / "roles.db")) as f, f.db:
        document = f.import_document_bytes(b"historical directory","html",url,"fixture")
        row = f.db.execute("SELECT * FROM source_document_roles WHERE document_id=?",(document,)).fetchone()
        assert row["role"] == "finding_aid" and json.loads(row["scope"]) == {}
        before = f.db.execute("SELECT seq FROM source_document_role_changes WHERE document_id=?",(document,)).fetchone()[0]
        assert f.import_document_bytes(b"historical directory","html",url,"fixture",role="original",
                                      source_scope={"source_semantics":declared}) == document
        after = f.db.execute("SELECT seq FROM source_document_role_changes WHERE document_id=?",(document,)).fetchone()[0]
        assert after > before
        f.import_document_bytes(b"historical directory","html",url,"fixture")
        row = f.db.execute("SELECT * FROM source_document_roles WHERE document_id=?",(document,)).fetchone()
        assert row["role"] == "original" and json.loads(row["scope"]) == {"source_semantics":declared}
        assert f.db.execute("SELECT seq FROM source_document_role_changes WHERE document_id=?",(document,)).fetchone()[0] == after
        f.record_document_role(document,"finding_aid","explicit correction of the original designation")
        assert f.db.execute("SELECT role FROM source_document_roles WHERE document_id=?",(document,)).fetchone()[0] == "finding_aid"
        assert f.db.execute("SELECT seq FROM source_document_role_changes WHERE document_id=?",(document,)).fetchone()[0] > after


def test_manifest_file_projection_keeps_explicit_role_and_object_time_claims():
    from creeperman.source_frontier import manifest_files
    from creeperman.source_semantics import describe
    url = "https://custodian.example.org/edition.html"
    row = {"url":url,"file_name":"edition.html","format":"html","title":"Web directory",
           "source_role":"original","temporalCoverage":"1998/2000",
           "date_fields":[{"dateType":"Collected","date":"1998/2000"}],
           "metadata_date":"2026-12-04"}
    row["source_semantics"] = describe({"kind":"file_descriptor","identity":url,**row})
    _, projected = next(manifest_files(json.dumps(row).encode()))
    for key in ("source_role","source_semantics","temporalCoverage","date_fields","metadata_date"):
        assert projected[key] == row[key]


def test_import_document_cli_accepts_bound_original_scope(tmp_path, capsys):
    from creeperman.source_frontier import main
    from creeperman.source_semantics import describe
    url = "https://custodian.example.org/original.html"
    original, scope_file, database = tmp_path/"original.html",tmp_path/"scope.json",tmp_path/"frontier.sqlite"
    original.write_bytes(b"historical HTML fixture")
    scope = {"source_semantics":describe({"kind":"file_descriptor","identity":url,"url":url,
                                         "temporalCoverage":"1999","metadata_locator":"catalog#edition"})}
    scope_file.write_text(json.dumps(scope))
    assert main(["--db",str(database),"import-document","--input",str(original),"--format","html",
                 "--source-url",url,"--family","fixture","--role","original","--source-scope",str(scope_file)]) in (None,0)
    report = json.loads(capsys.readouterr().out)
    with closing(Frontier(database)) as f:
        row = f.db.execute("SELECT role,scope FROM source_document_roles WHERE document_id=?",(report["document_id"],)).fetchone()
        assert row["role"] == "original" and json.loads(row["scope"]) == scope


def test_known_crossref_records_never_probe_datacite_or_repeat_full_metadata(tmp_path):
    f = Frontier(tmp_path / "known.db")
    seed(f,("research","crossref","search","historical web catalogs"))
    requested = []
    def fetch(url):
        requested.append(url)
        assert url.startswith("https://api.crossref.org/works?")
        # These are full registry records. Both the search hits and references
        # identify the same observed Crossref DOIs, so no RA request is needed.
        return 200,{},body({"message":{"items":[
            {"DOI":"10.1093/fixture-a","title":["Web archive 2001"],"reference":[{"DOI":"10.1093/fixture-b"}]},
            {"DOI":"10.1093/fixture-b","title":["Directory 2000"],"reference":[]}]}})
    try:
        f.run(providers=["crossref","datacite","doi"],limit=1,interval=0,fetch=fetch)
        pending = [json.loads(r["spec"]) for r in f.db.execute("SELECT spec FROM tasks WHERE state='queued'")]
        assert all(t["provider"]=="crossref" for t in pending)
        assert all(t["provider"]!="datacite" for t in pending)
        # Search record A does not need its own detail request, and source B is
        # routed by its observed ownership, not the citing record's provider.
        assert not any(t["key"]=="10.1093/fixture-a" for t in pending)
        assert len(requested)==1
    finally:
        f.close()


def test_unknown_doi_uses_one_authoritative_agency_route(tmp_path):
    f=Frontier(tmp_path/"agency.db")
    with f.db:
        f.import_document_bytes(b'<a href="https://doi.org/10.18356/fixture">Historical web archive collection</a>',
                                "html", "https://library.example.org/catalog", "catalog")
    requested=[]
    def fetch(url):
        requested.append(url)
        if url.startswith("https://doi.org/doiRA/"):
            return 200,{},body([{"DOI":"10.18356/fixture","RA":"Crossref"}])
        assert url=="https://api.crossref.org/works/10.18356/fixture"
        return 200,{},body({"message":{"DOI":"10.18356/fixture","reference":[]}})
    try:
        r=f.run(providers=["doi","crossref","datacite"],limit=3,interval=0,fetch=fetch)
        assert r["attempted_this_run"]==2
        assert [urlsplit(u).hostname for u in requested]==["doi.org","api.crossref.org"]
        with f.db:
            f.enqueue(route_url("https://doi.org/10.18356/fixture")[0],"catalog",0,20,"document2","same DOI")
        assert f.run(providers=["doi","crossref","datacite"],limit=1,interval=0,fetch=fetch)["attempted_this_run"]==0
        assert f.db.execute("SELECT provider FROM doi_registry WHERE doi='10.18356/fixture'").fetchone()[0]=="crossref"
    finally:
        f.close()


def test_cursor_pagination_is_retained_after_explicit_limit_and_restart(tmp_path):
    from urllib.parse import parse_qs
    path=tmp_path/"pages.db"
    f=Frontier(path)
    seed(f,("catalog","crossref","search","historical directories"))
    calls=[]
    def fetch(url):
        params=parse_qs(urlsplit(url).query)
        cursor=params["cursor"][0]
        calls.append(cursor)
        index=0 if cursor=="*" else int(cursor.removeprefix("page-"))
        count=20 if index<3 else 1
        return 200,{},body({"message":{"items":[{"DOI":f"10.1093/fixture-{index}-{n}","reference":[],
            "type":"dataset","title":["Historical web directory collection"]}
            for n in range(count)],"next-cursor":f"page-{index+1}"}})
    try:
        first=f.run(providers=["crossref"],limit=10,interval=0,max_pages=2,fetch=fetch)
        assert first["attempted_this_run"]==2
        assert f.db.execute("SELECT count(*) FROM tasks WHERE state='queued' AND action='search'").fetchone()[0]==1
    finally:
        f.close()
    f=Frontier(path)
    try:
        assert f.run(providers=["crossref"],limit=10,interval=0,fetch=fetch)["attempted_this_run"]==2
        assert calls==["*","page-1","page-2","page-3"]
        assert not f.db.execute("SELECT 1 FROM tasks WHERE state='queued'").fetchone()
        dc=spec("datacite","search","archives",page=600,cursor="previous")
        next_task=continuation(dc,{"data":[{}],"links":{"next":"https://api.datacite.org/dois?page%5Bcursor%5D=next-token&page%5Bsize%5D=20&query=archives"}},False)
        assert next_task["page"]==601 and next_task["cursor"]=="next-token"
        assert "page%5Bcursor%5D=next-token" in endpoint(next_task)
    finally:
        f.close()


def test_legacy_wrong_registry_queue_is_repaired_without_erasing_http_receipts(tmp_path):
    path=tmp_path/"legacy.db"
    f=Frontier(path)
    with f.db:
        f.db.execute("DELETE FROM settings WHERE key='catalog-routes-and-continuations-v2'")
        # Reproduce an old observation that had no explicit registration_agency.
        f.observe("successful-crossref-search","crossref",resource("scholarly_record","10.1093/legacy",doi="10.1093/legacy"),0)
        old_id=f.enqueue(spec("datacite","detail","10.1093/legacy"),"catalog",1,20,"old","Crossref reference")
        f.db.execute("UPDATE tasks SET state='http_error' WHERE id=?",(old_id,))
        f.db.execute("INSERT INTO attempts(task_id,started,ended,status,http_status,url,family,provider) VALUES(?,?,?,?,?,?,?,?)",
            (old_id,"2026-12-02T15:54:48+00:00","2026-12-02T15:54:49+00:00","http_error",404,
             endpoint(spec("datacite","detail","10.1093/legacy")),"catalog","datacite"))
    f.close()
    f=Frontier(path)
    try:
        old=f.db.execute("SELECT http_status,status FROM attempts WHERE task_id=?",(old_id,)).fetchone()
        assert tuple(old)==(404,"http_error")
        pending=[json.loads(r[0]) for r in f.db.execute("SELECT spec FROM tasks WHERE state='queued'")]
        assert pending==[spec("crossref","detail","10.1093/legacy")]
    finally:
        f.close()


def test_transient_retry_keeps_each_receipt_and_retry_after(tmp_path):
    f=Frontier(tmp_path/"retry.db")
    seed(f,("catalog","datacite","search","web collections"))
    try:
        f.run(providers=["datacite"],limit=1,interval=0,fetch=lambda _: (429,{"retry-after":"7200"},b"limited"))
        until=f.db.execute("SELECT until_epoch FROM cooldown WHERE provider='datacite'").fetchone()[0]
        assert f.recover_retries(until-1)==0
        assert f.recover_retries(until+60)==1
        with f.db:
            f.db.execute("UPDATE cooldown SET until_epoch=0")
        assert f.run(providers=["datacite"],limit=1,interval=0,fetch=lambda _: (200,{},b'{"data":[]}'))["attempted_this_run"]==1
        assert [r[0] for r in f.db.execute("SELECT http_status FROM attempts ORDER BY started")]==[429,200]
    finally:
        f.close()


def test_interrupted_get_is_resumed_without_overwriting_its_attempt(tmp_path):
    f=Frontier(tmp_path/"interrupted.db")
    task=spec("ia","detail","interrupted-catalog")
    seed(f, ("catalog", "ia", "detail", task["key"]))
    with f.db:
        ident=f.enqueue(task,"catalog",0,20,"seed","configured")
        f.db.execute("UPDATE tasks SET state='started' WHERE id=?",(ident,))
        f.db.execute("INSERT INTO attempts(task_id,started,status,url,family,provider) VALUES(?,?,?,?,?,?)",
            (ident,"2026-12-02T15:00:00+00:00","started",endpoint(task),"catalog","ia"))
    try:
        outcome=f.run(providers=["ia"],limit=1,interval=0,fetch=lambda _:(200,{},body({"metadata":{"identifier":task["key"]},"files":[]})))
        assert outcome["attempted_this_run"]==outcome["parsed_this_run"]==1
        attempts=list(f.db.execute("SELECT task_id,status FROM attempts ORDER BY started"))
        assert len(attempts)==2 and tuple(attempts[0])==(ident,"interrupted") and attempts[1]["status"]=="parsed"
    finally:
        f.close()


def test_real_transport_limits_are_response_driven_and_shared_between_actions(tmp_path):
    from creeperman.source_frontier import http_fetcher
    f=Frontier(tmp_path/"rates.db")
    try:
        f.configure_http_limits(http_fetcher("Creeperman/0.3 (archive research)"))
        assert f.db.execute("SELECT seconds FROM catalog_rate WHERE provider='datacite' AND action='*'").fetchone()[0]==.6
        with f.db:
            f.record_rate_headers(spec("crossref","search","web"),{"x-rate-limit-limit":"3","x-rate-limit-interval":"1s"})
        assert f.db.execute("SELECT seconds,source FROM catalog_rate WHERE provider='crossref' AND action='search'").fetchone()[0]==1/3
    finally:
        f.close()


@pytest.mark.parametrize("status",[401,403])
def test_access_error_has_finite_observable_next_probe_and_preserves_retry_after(tmp_path,status):
    import time
    f=Frontier(tmp_path/"access.db")
    seed(f,("catalog","datacite","search","web"))
    start=time.time()
    try:
        f.run(providers=["datacite"],limit=1,interval=0,fetch=lambda _:(status,{"retry-after":"90"},b"access required"))
        wait=f.summary()["provider_access_waits"][0]
        assert wait["http_status"]==status
        assert 89<=wait["next_probe_epoch"]-start<=92
        assert f.recover_retries(wait["next_probe_epoch"]-1)==0
        assert f.recover_retries(wait["next_probe_epoch"]+1)==1
        with f.db:
            f.db.execute("UPDATE cooldown SET until_epoch=0")
        assert f.run(providers=["datacite"],limit=1,interval=0,fetch=lambda _:(200,{},b'{"data":[]}'))["parsed_this_run"]==1
    finally:
        f.close()
