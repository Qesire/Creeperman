"""Real metadata shapes and fully local page routes; no production fetches."""
from contextlib import closing
import json

import pytest

from creeperman import source_routing
from creeperman.source_candidates import set_disposition
from creeperman.source_frontier import Frontier
from creeperman.source_page_discovery import structured_records
from creeperman.source_pages import PageFrontier, SCHEMA, in_scope


LANDING = "https://library.example.edu/catalog/web-archive"
ARTICLE = "https://research.example.org/article/archives"


def jsonld(value):
    return ("<script type='application/ld+json'>" + json.dumps(value) + "</script>").encode()


def import_links(frontier, origin, links):
    raw = "".join(f"<a href='{url}'>{label}</a>" for url, label in links).encode()
    with frontier.db:
        return frontier.import_document_bytes(raw, "html", origin, "institutional-guide")


def config(*scopes, discover=True):
    return {"schema": SCHEMA, "scopes": list(scopes), "discover_sources": discover}


def scope(url, path="/"):
    from urllib.parse import urlsplit
    return {"host": urlsplit(url).hostname, "paths": [path], "seeds": [url], "family": "institutional-guide"}


def test_schema_dataset_distribution_preserves_claim_roles_and_actual_content_url():
    rows = list(structured_records(jsonld({
        "@context": "https://schema.org", "@type": "Dataset", "@id": "#dataset",
        "name": "Internet directory collection", "temporalCoverage": "1998/2000",
        "datePublished": "2026-12-03", "dateModified": "2026-12-04",
        "distribution": {"@type": "DataDownload", "contentUrl": "https://storage.example.edu/get?id=3",
                         "encodingFormat": "application/x-cdx", "contentSize": "321"},
    }), LANDING))
    dataset, file = rows
    assert dataset["metadata_date"] == "2026-12-03"
    assert dataset["temporalCoverage"] == "1998/2000"
    assert dataset["source_semantics"]["state"] == "overlap"
    assert dataset["source_semantics"]["core_years"] == [1998, 1999, 2000]
    assert {v["time_role"] for v in dataset["source_semantics"]["assertions"]} == {"content_coverage", "publication", "modified"}
    assert file["url"] == "https://storage.example.edu/get?id=3"
    assert file["format"] == "application/x-cdx" and file["size"] == "321"
    assert file["record_id"] == dataset["identity"]
    assert file["metadata_locator"].endswith("/distribution/0/contentUrl/0")
    assert all(row["qualification"] == "not_evaluated" and not row["historical_year_verified"] for row in rows)
    assert all("observed_year" not in row for row in rows)


def test_dcat_local_graph_aliases_period_and_distribution_references():
    rows = list(structured_records(jsonld({
        "@context": {"dcat": "http://www.w3.org/ns/dcat#", "dct": "http://purl.org/dc/terms/",
                     "label": "dct:title", "period": "dct:temporal", "start": "dcat:startDate",
                     "end": "dcat:endDate", "files": {"@id": "dcat:distribution"}},
        "@graph": [
            {"@id": "#dataset", "@type": "dcat:Dataset", "label": "Web archive captures",
             "dcat:landingPage": {"@id": LANDING}, "period": {"@id": "_:period"},
             "dct:issued": "2026-12-03", "files": [{"@id": "#distribution"}]},
            {"@id": "#distribution", "@type": "dcat:Distribution", "dcat:downloadURL": {"@id": "../files/captures.cdx.gz"},
             "dcat:mediaType": "application/gzip", "dcat:byteSize": 1099,
             "dcat:accessURL": {"@id": "https://delivery.example.edu/item/42"}},
            {"@id": "_:period", "@type": "dct:PeriodOfTime", "start": "1996-01-01", "end": "2001-12-31"},
        ],
    }), LANDING))
    dataset, file, access = rows
    assert dataset["temporalCoverage"]["startDate"] == "1996-01-01"
    assert dataset["temporalCoverage"]["endDate"] == "2001-12-31"
    assert dataset["source_semantics"]["core_years"] == list(range(1996, 2002))
    assert file["url"] == "https://library.example.edu/files/captures.cdx.gz"
    assert file["size"] == 1099
    assert access["url"] == "https://delivery.example.edu/item/42"
    assert access["metadata_relation"] == "distribution_access"


def test_conflicts_remain_explicit_unknown_contexts_do_not_get_schema_semantics():
    raw = jsonld({"@context": "https://schema.org", "@graph": [
        {"@id": "#dataset", "@type": "Dataset", "name": "Web archive", "temporalCoverage": "1998/1999"},
        {"@id": "#dataset", "@type": "Dataset", "temporalCoverage": "2020/2023"},
    ]})
    record, = structured_records(raw, LANDING)
    assert record["temporalCoverage"] == ["1998/1999", "2020/2023"]
    assert record["source_semantics"]["state"] == "conflict"
    opaque = jsonld({"@context": "https://custom.example.org/unknown.jsonld", "@type": "Dataset",
                     "temporalCoverage": "1999", "distribution": {"contentUrl": "/unknown"}})
    assert list(structured_records(opaque, LANDING)) == []
    unrelated = jsonld({"@context": "https://schema.org", "@type": "ScholarlyArticle",
                        "datePublished": "1999", "url": "/paper"})
    assert list(structured_records(unrelated, LANDING)) == []


def test_invalid_script_does_not_drop_other_scripts_or_ordinary_anchors(tmp_path):
    raw = b"<script type='application/ld+json'>{not json</script>" + jsonld({
        "@context": "https://schema.org", "@type": "Dataset", "@id": "_:dataset",
        "name": "Internet directory", "distribution": {"contentUrl": "/captures.cdx.gz"},
    }) + b"<a href='/independent.warc.gz'>capture archive</a>"
    with closing(Frontier(tmp_path / "frontier.db")) as f, f.db:
        doc = f.import_document_bytes(raw, "html", LANDING, "institutional-guide")
        records = [json.loads(row[0]) for row in f.db.execute("SELECT body FROM observations WHERE parent=?", (doc,))]
        assert {row["url"] for row in records} == {
            LANDING, "https://library.example.edu/captures.cdx.gz", "https://library.example.edu/independent.warc.gz"}
        dataset = next(row for row in records if row["kind"] == "dataset_record")
        assert dataset["metadata_raw_id"] == "_:dataset"
        assert dataset["metadata_locator"].startswith("jsonld:script:1:")
        assert f.import_document_bytes(raw, "html", LANDING, "institutional-guide") == doc
        assert f.db.execute("SELECT count(*) FROM observations WHERE parent=?", (doc,)).fetchone()[0] == len(records)


def test_new_institution_landing_follows_source_actions_and_files_not_site_navigation(tmp_path):
    download = "https://library.example.edu/download/edition"
    partner = "https://collections.example.net/edition"
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config())
        original = import_links(f, ARTICLE, [(LANDING, "Internet directory collection")])
        replies = {
            "https://library.example.edu/robots.txt": (404, {}, b""),
            "https://collections.example.net/robots.txt": (404, {}, b""),
            LANDING: (200, {"content-type": "text/html"}, (
                f"<a href='{download}' rel='enclosure'>Download dataset</a><a href='{partner}'>Web archive collection</a>"
                "<a href='/contact'>Contact</a><a href='/'>Home</a>"
                "<nav><a href='/all-versions'>Dataset versions</a></nav>").encode()),
            download: (200, {"content-type": "text/html"}, b"<a href='https://storage.example.edu/captures.cdx.gz'>CDX capture index</a>"),
            partner: (200, {"content-type": "text/html"}, f"<a href='{LANDING}'>Dataset version</a>".encode()),
        }
        requested = []
        def fetch(url):
            requested.append(url)
            return replies.pop(url)
        report = p.run(20, 0, None, None, "Creeperman-test", fetch)
        assert not replies
        assert report["page_states"] == {"parsed": 3}
        assert report["request_kinds"] == {"page": 3, "robots": 2}
        assert {r[0] for r in f.db.execute("SELECT url FROM page_tasks")} == {LANDING, download, partner}
        assert f.db.execute("SELECT 1 FROM page_edges WHERE parent=? AND child=?", (original, LANDING)).fetchone()
        assert f.db.execute("SELECT kind FROM source_candidates WHERE url=?", ("https://storage.example.edu/captures.cdx.gz",)).fetchone()[0] == "archive_index"
        dynamic = json.loads(f.db.execute("SELECT body FROM page_scopes WHERE json_extract(body,'$.observed_url')=?", (LANDING,)).fetchone()[0])
        assert in_scope(LANDING, dynamic) and not in_scope(LANDING + "/unobserved", dynamic)
        cost = dict(f.db.execute("SELECT stage,count(*) FROM discovery_cost_events GROUP BY stage"))
        assert cost == {"download": 3, "robots": 2}
        assert p.run(20, 0, None, None, "Creeperman-test", fetch)["attempted_this_run"] == 0
        assert len(requested) == 5
        assert source_routing.drain_pages(p, 100)["scanned"] == 0


def test_explicit_scope_exclusions_and_local_network_policy_remain_binding(tmp_path):
    seed = "https://library.example.edu/allowed/"
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(seed, "/allowed")))
        forbidden = [LANDING, seed + "?unconfigured=yes", "http://127.0.0.1/catalog", "https://user:secret@elsewhere.example.org/",
                     "https://elsewhere.example.org:8443/catalog", "https://elsewhere.example.org/%2e%2e/catalog",
                     "https://data.commoncrawl.org/catalog"]
        with f.db:
            for url in forbidden:
                assert p.source_scope(url, "institutional-guide", "retained-parent") is None
        import_links(f, ARTICLE, [(LANDING, "Internet directory"), (seed + "edition", "Web archive collection")])
        result = source_routing.drain_pages(p, 100)
        assert result["delivered"] == 1
        assert {r[0] for r in f.db.execute("SELECT url FROM page_tasks")} == {seed, seed + "edition"}


def test_previously_skipped_candidate_and_parsed_page_recover_without_refetch(tmp_path):
    path = tmp_path / "frontier.db"
    old = "https://guide.example.org/collections/"
    with closing(Frontier(path)) as f:
        p = PageFrontier(f)
        p.init(config(scope(old), discover=False))
        doc = import_links(f, old, [(LANDING, "Internet directory")])
        assert p.reuse_local()["reused_local_this_run"] == 1
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {old}
        p.init(config(scope(old)))
        replay = p.reuse_local()
        assert replay["source_expansion"]["replayed"] == 1
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {old, LANDING}
        assert f.db.execute("SELECT depth FROM page_tasks WHERE url=?", (LANDING,)).fetchone()[0] == 1
        assert f.db.execute("SELECT 1 FROM page_edges WHERE parent=? AND child=?", (doc, LANDING)).fetchone()
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
    with closing(Frontier(path)) as f:
        p = PageFrontier(f)
        assert p.reuse_local()["source_expansion"]["replayed"] == 0
        assert source_routing.drain_pages(p, 100)["scanned"] == 0
        assert f.db.execute("SELECT count(*) FROM page_tasks").fetchone()[0] == 2


def test_independent_old_handoff_replays_once_and_versioned_cursor_is_stable(tmp_path):
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(discover=False))
        import_links(f, ARTICLE, [(LANDING, "Internet directory")])
        assert source_routing.drain_pages(p, 100)["delivered"] == 0
        p.init(config())
        assert source_routing.drain_pages(p, 100)["delivered"] == 1
        assert source_routing.drain_pages(p, 100)["scanned"] == 0
        assert f.db.execute("SELECT count(*) FROM source_probe_receipts WHERE target=?", (LANDING,)).fetchone()[0] == 1


def test_source_action_descendant_rechecks_its_actual_source_witness(tmp_path):
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config())
        import_links(f, ARTICLE, [(LANDING, "Internet directory")])
        source_routing.drain_pages(p, 100)
        metadata = "https://library.example.edu/metadata"
        with f.db:
            f.import_document_bytes(f"<a href='{metadata}' rel='describedby'>Metadata</a>".encode(),
                                    "html", LANDING, "institutional-guide")
        assert p.reuse_local()["reused_local_this_run"] == 1
        assert source_routing.network_allowed(f, metadata, "page")
        cid = f.db.execute("SELECT id FROM source_candidates WHERE url=?", (LANDING,)).fetchone()[0]
        set_disposition(f, cid, "dismissed", "operator withdrew this source")
        assert not source_routing.network_allowed(f, metadata, "page")


def test_typed_extensionless_archive_distribution_enters_file_intake(tmp_path):
    raw = jsonld({"@context": "https://schema.org", "@type": "Dataset", "@id": "#dataset",
                  "name": "Internet directory collection", "temporalCoverage": "1998/2000",
                  "distribution": {"@type": "DataDownload", "contentUrl": "https://storage.example.edu/get?id=3",
                                   "encodingFormat": "application/x-cdx"}})
    with closing(Frontier(tmp_path / "frontier.db")) as f, f.db:
        doc = f.import_document_bytes(raw, "html", LANDING, "institutional-guide")
        row = f.db.execute("SELECT id,kind FROM source_candidates WHERE url=?", ("https://storage.example.edu/get?id=3",)).fetchone()
        assert row is not None and row["kind"] == "archive_index"
        semantics = f.db.execute("SELECT state,core_years FROM source_candidate_semantics WHERE candidate_id=?", (row["id"],)).fetchone()
        assert semantics["state"] == "overlap" and json.loads(semantics["core_years"]) == [1998, 1999, 2000]
        assert f.db.execute("SELECT parent FROM source_candidate_witnesses WHERE candidate_id=?", (row["id"],)).fetchone()[0] == doc


def test_distribution_keeps_its_own_year_claims_separate_from_parent_series(tmp_path):
    raw = jsonld({"@context": "https://schema.org", "@type": "DatasetSeries", "@id": "#series",
                  "name": "Northlake web archive 1996-2020", "temporalCoverage": "1996/2020",
                  "description": "Web archive captures from 1996 to 2020",
                  "distribution": {"@type": "DataDownload", "contentUrl": "/edition.cdx.gz",
                                   "encodingFormat": "application/x-cdx", "temporalCoverage": "2018/2019"}})
    with closing(Frontier(tmp_path / "frontier.db")) as f, f.db:
        doc = f.import_document_bytes(raw, "html", LANDING, "institutional-guide")
        record = json.loads(f.db.execute("SELECT body FROM observations WHERE parent=? AND json_extract(body,'$.kind')='file_descriptor'", (doc,)).fetchone()[0])
        assert record["title"] == record["description"] == ""
        assert record["temporalCoverage"] == "2018/2019"
        row = f.db.execute("SELECT state,reason FROM source_candidates WHERE url=?", ("https://library.example.edu/edition.cdx.gz",)).fetchone()
        assert row["state"] == "deferred"
        assert "Declared source coverage" in row["reason"]
        states = f.db.execute("SELECT s.state FROM source_candidate_semantics s JOIN source_candidates c ON c.id=s.candidate_id WHERE c.url=?", ("https://library.example.edu/edition.cdx.gz",)).fetchall()
        assert {item[0] for item in states} == {"outside"}


def test_policy_change_blocks_old_dynamic_queue_and_can_restore_or_adopt_it(tmp_path):
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config())
        import_links(f, ARTICLE, [(LANDING, "Internet directory")])
        source_routing.drain_pages(p, 100)
        p.init(config(discover=False))
        assert p.summary()["page_states"] == {"scope_excluded": 1}
        def no_fetch(_):
            raise AssertionError("explicitly disabled discovery performed network I/O")
        assert p.run(2, 0, None, None, "test", no_fetch)["attempted_this_run"] == 0
        p.init(config())
        assert p.summary()["page_states"] == {"queued": 1}
        p.init(config(discover=False))
        p.init(config(scope(LANDING), discover=False))
        assert p.summary()["page_states"] == {"queued": 1}
        active = json.loads(f.db.execute("SELECT s.body FROM page_tasks t JOIN page_scopes s ON s.id=t.scope").fetchone()[0])
        assert active.get("mode") != "observed-source"


def test_page_temporal_prior_keeps_unknown_witnesses_and_conflicts(tmp_path):
    from creeperman.source_frontier import resource
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config())
        with f.db:
            f.observe_many("catalog-one", "catalog", [(0, resource("dataset_record", "first", title="Web archive",
                url=LANDING, temporalCoverage="2020/2023"))])
            f.observe_many("catalog-two", "catalog", [(0, resource("dataset_record", "second", title="Web archive", url=LANDING))])
        source_routing.drain_pages(p, 100)
        # The outside-only candidate was reopened by its unknown witness.
        assert p.temporal_hint(LANDING) == "unknown"
        with f.db:
            f.observe_many("catalog-three", "catalog", [(0, resource("dataset_record", "third", title="Web archive",
                url=LANDING, temporalCoverage="1998/1999"))])
        source_routing.drain_pages(p, 100)
        assert p.temporal_hint(LANDING) == "conflict"
        node = f.db.execute("SELECT year,features FROM discovery_nodes WHERE id=?", ("page:" + LANDING,)).fetchone()
        assert node["year"] is None
        assert json.loads(node["features"])["temporal_state"] == "conflict"


def test_late_structured_projection_reexpands_retained_page_without_http(tmp_path, monkeypatch):
    from creeperman import source_page_discovery
    seed = "https://guide.example.org/collections/"
    raw = jsonld({"@context": "https://schema.org", "@type": "Dataset", "url": LANDING,
                  "name": "Internet directory collection"})
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(seed)))
        with monkeypatch.context() as patch, f.db:
            patch.setattr(source_page_discovery, "structured_records", lambda *args: iter(()))
            doc = f.import_document_bytes(raw, "html", seed, "institutional-guide")
        assert p.reuse_local()["reused_local_this_run"] == 1
        assert f.db.execute("SELECT count(*) FROM page_tasks").fetchone()[0] == 1
        with f.db:
            f.db.execute("DELETE FROM source_document_metadata WHERE document_id=?", (doc,))
            f.project_document_metadata(raw, doc, seed)
        assert f.db.execute("SELECT document_id FROM page_expansion_changes").fetchone()[0] == doc
        assert p.reuse_local()["source_expansion"]["replayed"] == 1
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {seed, LANDING}
        assert p.reuse_local()["source_expansion"]["replayed"] == 0
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0


def test_missing_structured_extractor_is_an_actionable_error(monkeypatch):
    import builtins
    original = builtins.__import__
    def without_extruct(name, *args, **kwargs):
        if name.startswith("extruct"):
            raise ImportError("test-only missing dependency")
        return original(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", without_extruct)
    with pytest.raises(ValueError, match="source dependencies; run pip install"):
        list(structured_records(jsonld({"@type": "Dataset"}), LANDING))


def test_explicit_dynamic_config_switch_requires_a_boolean(tmp_path):
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        with pytest.raises(ValueError, match="boolean"):
            PageFrontier(f).init(config(discover="false"))


def test_scope_and_generic_actions_do_not_override_excluded_links(tmp_path):
    seed = "https://guide.example.org/collections/"
    contact = seed + "contact"
    metadata = "https://docs.example.org/metadata"
    download = "https://docs.example.org/files"
    nav = seed + "nav"
    raw = (f"<nav><a href='{nav}'>Web archive collection</a></nav>"
           f"<h2>Tools and tutorials</h2><p><a href='{metadata}'>Metadata</a></p>"
           f"<a href='{contact}'>Contact</a><a href='{download}'>Download files</a>").encode()
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(seed)))
        with f.db:
            doc = f.import_document_bytes(raw,"html",seed,"iipc-finding-aids")
        assert p.reuse_local()["reused_local_this_run"] == 1
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {seed}
        assert f.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
        observed = {json.loads(row[0])["url"] for row in f.db.execute("SELECT body FROM observations WHERE parent=?",(doc,))}
        assert observed == {contact,metadata,download,nav}
        role = f.db.execute("SELECT role,scope FROM source_document_roles WHERE document_id=?",(doc,)).fetchone()
        assert role["role"] == "finding_aid" and json.loads(role["scope"]) == {}


@pytest.mark.parametrize("local", [False, True])
def test_legacy_unrelated_page_queue_is_rechecked_before_get_or_reuse(tmp_path, local):
    seed = "https://guide.example.org/collections/"
    contact, metadata = seed + "contact", "https://docs.example.org/metadata"
    raw = (f"<h2>Tools</h2><a href='{metadata}'>Metadata</a>"
           f"<a href='{contact}'>Contact</a>").encode()
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(seed)))
        with f.db:
            doc = f.import_document_bytes(raw,"html",seed,"fixture-finding-aids")
            sid = f.db.execute("SELECT scope FROM page_tasks WHERE url=?",(seed,)).fetchone()[0]
            p.enqueue(contact,sid,1,100,doc)
            dynamic = p.source_scope(metadata,"fixture-finding-aids",doc)
            p.enqueue(metadata,dynamic,1,100,doc,source_probe=True)
            if local:
                for url in (contact,metadata):
                    f.import_document_bytes(b"unrelated retained page","html",url,"fixture-finding-aids")
        def no_fetch(url):
            raise AssertionError("unrelated page reached network: " + url)
        result = p.run(10,0,None,None,"test",no_fetch)
        assert result["attempted_this_run"] == 0
        states = dict(f.db.execute("SELECT url,state FROM page_tasks"))
        assert states == {seed:"reused_local",contact:"relevance_blocked",metadata:"relevance_blocked"}
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
        assert f.db.execute("SELECT count(*) FROM observations WHERE parent=?",(doc,)).fetchone()[0] == 2


def test_new_bound_collection_witness_reopens_previously_blocked_page(tmp_path):
    from creeperman.source_frontier import resource
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config())
        with f.db:
            sid = p.source_scope(LANDING,"fixture","old-unrelated-link")
            p.enqueue(LANDING,sid,0,20,"old-unrelated-link",source_probe=True)
        def no_fetch(url):
            raise AssertionError("unbound page reached network: " + url)
        assert p.run(1,0,None,None,"test",no_fetch)["attempted_this_run"] == 0
        assert p.summary()["page_states"] == {"relevance_blocked":1}
        with f.db:
            f.observe("new-catalog","catalog",resource("dataset_record","edition",url=LANDING,
                      title="Web archive collection",temporalCoverage="1998/1999"),0)
        assert source_routing.drain_pages(p,100)["delivered"] == 1
        assert p.summary()["page_states"] == {"queued":1}


def test_access_and_version_pages_keep_their_own_periods_and_date_fields(tmp_path):
    from creeperman.source_semantics import describe
    access, version = "https://data.example.org/access", "https://data.example.org/version"
    raw = jsonld({"@context":"https://schema.org","@type":"DatasetSeries","@id":"#series",
        "name":"Web archive","description":"Web archive captures from 1996 to 2001",
        "temporalCoverage":"1996/2001",
        "hasVersion":{"@id":version,"temporalCoverage":"2020/2021",
                      "dateFields":[{"dateType":"Collected","date":"2020/2021"}]},
        "distribution":{"@type":"DataDownload","accessURL":access,"temporalCoverage":"2018/2019",
                        "dateFields":[{"dateType":"Collected","date":"2018/2019"}]}})
    records = list(structured_records(raw,LANDING))
    children = [record for record in records if record["url"] in (access,version)]
    assert len(children) == 2
    for record in children:
        assert record["description"] == "" and "1996" not in record["anchor_text"]
        assert record["date_fields"][0]["dateType"] == "Collected"
        assert describe(record)["state"] == "outside"
        assert record["metadata_parent"]["description"] == "Web archive captures from 1996 to 2001"
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(LANDING)))
        with f.db:
            f.import_document_bytes(raw,"html",LANDING,"fixture")
        p.reuse_local()
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {LANDING}


def test_unknown_access_relation_is_discovery_without_borrowing_parent_years(tmp_path):
    from creeperman.source_semantics import describe
    access = "https://delivery.example.org/item/42"
    raw = jsonld({"@context":"https://schema.org","@type":"Dataset","@id":"#dataset",
        "name":"Web archive","description":"Web archive captures from 1996 to 2001",
        "temporalCoverage":"1996/2001","distribution":{"@type":"DataDownload","accessURL":access}})
    record = next(row for row in structured_records(raw,LANDING) if row["url"] == access)
    assert describe(record)["state"] == "unknown"
    assert record["temporalCoverage"] is None and record["description"] == ""
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(LANDING)))
        with f.db:
            f.import_document_bytes(raw,"html",LANDING,"fixture")
        p.reuse_local(max_local_pages=1)
        assert dict(f.db.execute("SELECT url,state FROM page_tasks")) == {LANDING:"reused_local",access:"queued"}


@pytest.mark.parametrize("title", ["Medical measurements", "Common Crawl web archive"])
def test_structured_access_relation_does_not_override_parent_source_exclusion(tmp_path,title):
    access = "https://delivery.example.org/unrelated"
    raw = jsonld({"@context":"https://schema.org","@type":"Dataset","@id":"#dataset",
                  "name":title,"distribution":{"@type":"DataDownload","accessURL":access}})
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(LANDING)))
        with f.db:
            f.import_document_bytes(raw,"html",LANDING,"fixture")
        p.reuse_local()
        assert {row[0] for row in f.db.execute("SELECT url FROM page_tasks")} == {LANDING}


def test_old_projection_is_rechecked_and_reprojected_without_rewriting_witnesses(tmp_path,monkeypatch):
    from creeperman import source_page_discovery
    access = "https://delivery.example.org/modern-edition"
    raw = jsonld({"@context":"https://schema.org","@type":"Dataset","@id":"#dataset",
        "name":"Web archive","description":"Web archive captures from 1996 to 2001",
        "temporalCoverage":"1996/2001","distribution":{"@type":"DataDownload",
        "accessURL":access,"temporalCoverage":"2018/2019"}})
    projected = list(structured_records(raw,LANDING))
    old_records = []
    for row in projected:
        old = {**row,"metadata_extractor":"source-jsonld-dataset-v1"}
        if row["url"] == access:
            old.pop("temporalCoverage",None)
            old.pop("metadata_parent",None)
            old.update(title="Web archive",description="Web archive captures from 1996 to 2001",
                       anchor_text="Web archive dataset access")
        old_records.append(old)
    with closing(Frontier(tmp_path / "frontier.db")) as f:
        p = PageFrontier(f)
        p.init(config(scope(LANDING)))
        with monkeypatch.context() as patch,f.db:
            patch.setattr(source_page_discovery,"structured_records",lambda *args: ())
            doc = f.import_document_bytes(raw,"html",LANDING,"fixture")
            f.observe_many(doc,"local_document",(("metadata:"+str(n),row) for n,row in enumerate(old_records)))
            f.db.execute("UPDATE source_document_metadata SET revision='source-jsonld-dataset-v1' WHERE document_id=?",(doc,))
            sid = p.source_scope(access,"fixture",doc)
            p.enqueue(access,sid,1,20,doc,source_probe=True)
        before = [tuple(row) for row in f.db.execute("SELECT locator,body FROM observations WHERE parent=? ORDER BY locator",(doc,))]
        def no_fetch(url):
            raise AssertionError("old inherited parent dates reached network: " + url)
        p.run(1,0,None,None,"test",no_fetch)
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?",(access,)).fetchone()[0] == "relevance_blocked"
        assert f.refresh_document_metadata()["projected"] == 1
        p.reuse_local()
        after = {row[0]:row[1] for row in f.db.execute("SELECT locator,body FROM observations WHERE parent=?",(doc,))}
        assert all(after[locator] == body for locator,body in before)
        assert len(after) == len(before) + len(projected)
        assert f.db.execute("SELECT state FROM page_tasks WHERE url=?",(access,)).fetchone()[0] == "relevance_blocked"
        assert f.db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
