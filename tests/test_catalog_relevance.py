"""Real SQLite/catalog transitions; synthetic metadata and no network requests."""
from contextlib import closing
from datetime import timedelta
import json
import sqlite3

from creeperman import catalog_relevance, source_retirement
from creeperman.source_candidates import set_disposition
from creeperman.source_frontier import Frontier, ROWS, SCHEMA, digest, resource, spec
from creeperman.source_watch import initialize, tick


def config(provider="crossref", key="web archive collection", action="search"):
    return {"schema": SCHEMA, "seeds": [{"provider": provider, "key": key, "action": action, "family": "original-crawl"}]}


def run_tick(frontier, searches, fetch, *, providers=("crossref",), limit=64):
    return tick(frontier, searches, list(providers), daily_budget=None, interval=0,
                refresh=timedelta(days=7), scan_limit=limit, fetch=fetch, sleeper=lambda _: None)


def state(frontier, task):
    return frontier.db.execute("SELECT state FROM tasks WHERE id=?", (digest(task),)).fetchone()[0]


def test_irrelevant_full_crossref_page_retains_observations_without_reference_or_page_requests(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        searches = initialize(frontier, config(), ["crossref"])
        items = [{"DOI": f"10.1234/article-{index}", "title": ["Management of Dementia"],
                  "type": "journal-article", "reference": [{"DOI": f"10.9999/reference-{index}-{n}"} for n in range(2)]}
                 for index in range(ROWS)]
        calls = []
        def fetch(url):
            calls.append(url)
            return 200, {}, json.dumps({"message": {"items": items, "next-cursor": "retained-cursor"}}).encode()
        first = run_tick(frontier, searches, fetch)
        second = run_tick(frontier, searches, fetch)
        assert first["attempted"] == 1 and second["attempted"] == 0
        assert len(calls) == 1
        assert frontier.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == ROWS * 3
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='queued'").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        page = spec("crossref", "search", "web archive collection", 2, cursor="retained-cursor")
        assert state(frontier, page) == "relevance_blocked"
        assert frontier.review_catalog_task(digest(page))["reason"] == "continuation_requires_relevant_source_page"


def test_footer_doi_cannot_become_source_locator_request(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        with frontier.db:
            frontier.import_document_bytes(b'<footer><a href="https://doi.org/10.1234/paper">Web archive collection</a></footer>',
                                           "html", "https://library.example.org/sources", "original-crawl")
        task = spec("doi", "detail", "10.1234/paper")
        assert state(frontier, task) == "relevance_blocked"
        assert frontier.review_catalog_task(digest(task))["reason"] == "missing_source_object_witness"
        outcome = frontier.run(providers=["doi", "crossref"], limit=1, interval=0,
                               fetch=lambda _: (_ for _ in ()).throw(AssertionError("unexpected HTTP")))
        assert outcome["attempted_this_run"] == 0
        assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 1


def test_removed_same_family_seed_blocks_old_page_and_retry_before_http(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        old = config(key="obsolete unrelated query")
        initialize(frontier, old, ["crossref"])
        with frontier.db:
            frontier.enqueue(spec("crossref", "search", old["seeds"][0]["key"], 17), "original-crawl", 0, 100, "old-parent", "next search page")
            frontier.enqueue(spec("crossref", "search", old["seeds"][0]["key"], retry=1), "original-crawl", 0, 100, "old-parent", "retry")
        searches = initialize(frontier, config(key="current collection question"), ["crossref"])
        calls = []
        result = run_tick(frontier, searches, lambda url: (calls.append(url) or 200, {}, b'{"message":{"items":[]}}'))
        assert result["attempted"] == 1 and "current+collection+question" in calls[0]
        assert all(row[0] == "relevance_blocked" for row in frontier.db.execute(
            "SELECT state FROM tasks WHERE json_extract(spec,'$.key')=?", (old["seeds"][0]["key"],)))


def test_typed_dataset_search_hit_keeps_detail_and_relevant_pagination(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        frontier.init(config())
        items = [{"DOI": f"10.1234/dataset-{index}", "URL": f"https://doi.org/10.1234/dataset-{index}",
                  "title": ["Historical web crawl collection"], "type": "dataset"} for index in range(ROWS)]
        frontier.run(providers=["crossref"], limit=1, interval=0,
                     fetch=lambda _: (200, {}, json.dumps({"message": {"items": items, "next-cursor": "next"}}).encode()))
        assert state(frontier, spec("crossref", "detail", "10.1234/dataset-0")) == "queued"
        assert state(frontier, spec("crossref", "search", "web archive collection", 2, cursor="next")) == "queued"
        detail = frontier.db.execute("SELECT * FROM tasks WHERE id=?", (digest(spec("crossref", "detail", "10.1234/dataset-0")),)).fetchone()
        assert catalog_relevance.evaluate(frontier.db, detail)["allowed"] is True


def test_relations_bind_their_own_record_in_a_mixed_search_response(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        frontier.init(config("datacite"))
        def record(doi, title, kind, target):
            return {"id": doi, "attributes": {"doi": doi, "url": "https://doi.org/" + doi,
                "titles": [{"title": title}], "types": {"resourceTypeGeneral": kind},
                "descriptions": [], "subjects": [], "dates": [], "publicationYear": 2024,
                "rightsList": [], "contentUrl": [], "relatedIdentifiers": [
                    {"relatedIdentifierType": "DOI", "relatedIdentifier": target, "relationType": "HasPart"}]}}
        payload = {"data": [record("10.1234/source", "Historical web archive collection", "Dataset", "10.9999/source-part"),
                            record("10.1234/paper", "Management of Dementia", "JournalArticle", "10.9999/paper-part")]}
        frontier.run(providers=["datacite"], limit=1, interval=0, fetch=lambda _: (200, {}, json.dumps(payload).encode()))
        assert state(frontier, spec("doi", "detail", "10.9999/source-part")) == "queued"
        assert state(frontier, spec("doi", "detail", "10.9999/paper-part")) == "relevance_blocked"
        rows = frontier.db.execute("SELECT body FROM observations WHERE json_extract(body,'$.kind')='doi_relation'").fetchall()
        assert {json.loads(row[0])["record_id"] for row in rows} == {"10.1234/source", "10.1234/paper"}


def test_source_paper_supplement_can_resolve_metadata_but_not_ordinary_references(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        frontier.init(config(key="10.1234/paper", action="detail"))
        response = {"message": {"DOI": "10.1234/paper", "URL": "https://doi.org/10.1234/paper",
            "title": ["A repository of historical web crawls"], "type": "journal-article",
            "relation": {"is-supplemented-by": [{"id-type": "doi", "id": "10.9999/dataset"}]},
            "reference": [{"DOI": "10.9999/citation", "article-title": "Management of Dementia"}]}}
        frontier.run(providers=["crossref"], limit=1, interval=0, fetch=lambda _: (200, {}, json.dumps(response).encode()))
        assert state(frontier, spec("doi", "detail", "10.9999/dataset")) == "queued"
        assert state(frontier, spec("doi", "detail", "10.9999/citation")) == "relevance_blocked"


def test_dismissed_source_blocks_legacy_task_and_explicit_reopen_restores_it(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        with frontier.db:
            frontier.import_document_bytes(b'<a href="https://zenodo.org/records/42">Regional web archive collection</a>',
                                           "html", "https://library.example.org/sources", "original-crawl")
        task = spec("zenodo", "detail", "42")
        candidate = frontier.db.execute("SELECT id FROM source_candidates").fetchone()[0]
        set_disposition(frontier, candidate, "dismissed", "exact collection already consumed")
        report = source_retirement.reconcile(frontier, catalog_relevance.evaluate, limit=16)
        assert report["retired"] == 1 and state(frontier, task) == "relevance_blocked"
        set_disposition(frontier, candidate, "pending", "new independent source evidence")
        report = source_retirement.reconcile(frontier, catalog_relevance.evaluate, limit=16)
        assert report["restored"] == 1 and state(frontier, task) == "queued"
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_route_rechecks_persist_and_resolve_before_acquiring_the_writer(tmp_path):
    path = tmp_path / "catalog.sqlite"
    with closing(Frontier(path)) as frontier:
        db = frontier.db
        with db:
            frontier.import_document_bytes(b'<a href="https://zenodo.org/records/42">Regional web archive collection</a>',
                                           "html", "https://library.example.org/sources", "original-crawl")
            first = digest(spec("zenodo", "detail", "42"))
            retry = frontier.enqueue(spec("zenodo", "detail", "42", retry=1), "original-crawl",
                                     0, 10, first, "retry after provider cooldown")
            successor = frontier.enqueue(spec("zenodo", "detail", "43"), "original-crawl",
                                         0, 10, retry, "observed Zenodo Location redirect")
            unrelated = frontier.enqueue(spec("zenodo", "detail", "44"), "original-crawl",
                                         0, 10, retry, "unrelated citation")
            db.execute("UPDATE tasks SET state='superseded_route' WHERE id=?", (first,))
            db.execute("DELETE FROM source_catalog_retirement_checks")
    with closing(Frontier(path)) as frontier:
        db = frontier.db
        route_reads = []
        with closing(sqlite3.connect(path)) as peer:
            def recorded_route(sql):
                if sql.lstrip().startswith("WITH RECURSIVE routes"):
                    route_reads.append(db.in_transaction)
                    if len(route_reads) == 1:
                        with peer:
                            peer.execute("UPDATE source_catalog_route_rechecks SET revision=?",
                                         (b"concurrent witness",))

            db.set_trace_callback(recorded_route)
            try:
                catalog_relevance.drain_route_rechecks(db, limit=16)
                assert db.execute("SELECT revision FROM source_catalog_route_rechecks").fetchone()[0] == b"concurrent witness"
                assert db.execute("SELECT count(*) FROM source_catalog_retirement_checks").fetchone()[0] == 0
                catalog_relevance.drain_route_rechecks(db, limit=16)
            finally:
                db.set_trace_callback(None)
        assert route_reads == [False, False]
        found = {row[0] for row in db.execute("SELECT task_id FROM source_catalog_retirement_checks")}
        assert found == {retry, successor} and unrelated not in found
        assert db.execute("SELECT count(*) FROM source_catalog_route_rechecks").fetchone()[0] == 0


def test_named_search_witness_changes_queue_only_exact_searches(tmp_path):
    path = tmp_path / "catalog.sqlite"
    with closing(Frontier(path)) as frontier:
        db = frontier.db
        with db:
            frontier.import_document_bytes(b'<a href="https://zenodo.org/records/42">Regional web archive collection</a>',
                                           "html", "https://library.example.org/sources", "original-crawl")
            candidate, parent = db.execute("SELECT candidate_id,parent FROM source_candidate_witnesses").fetchone()
            named = frontier.enqueue(spec("ia", "search", "named source"), "original-crawl", 0, 10, None, "fixture")
            retry = frontier.enqueue(spec("ia", "search", "named source", retry=1), "original-crawl", 0, 10,
                                     named, "retry after provider cooldown")
            follow = frontier.enqueue(spec("ia", "search", "another source"), "original-crawl",
                                     0, 10, parent, "source page continuation")
            detail = frontier.enqueue(spec("ia", "detail", "not-a-search"), "original-crawl",
                                      0, 10, named, "retry after provider cooldown")
            db.execute("INSERT INTO source_query_plans VALUES(?,?,?,?,?,?,?)",
                       ("plan", "ia", "named source", "subject", "gap", named, 0))
            db.execute("INSERT INTO source_query_plan_witnesses VALUES(?,?,?,?,?)",
                       ("plan", candidate, parent, "resource", "locator"))
            db.execute("DELETE FROM source_catalog_retirement_checks")
            db.execute("DELETE FROM source_catalog_route_rechecks")
            catalog_relevance.source_changed(db, parent)
            stamp = db.execute("SELECT revision FROM source_catalog_route_rechecks WHERE key='named source'").fetchone()[0]
            db.execute("UPDATE source_candidates SET state='dismissed' WHERE id=?", (candidate,))
            assert db.execute("SELECT revision FROM source_catalog_route_rechecks WHERE key='named source'").fetchone()[0] != stamp
            assert db.execute("SELECT COUNT(*) FROM source_catalog_retirement_checks WHERE task_id IN (?,?,?,?)",
                              (named, retry, follow, detail)).fetchone()[0] == 0
    with closing(Frontier(path)) as frontier:
        catalog_relevance.drain_route_rechecks(frontier.db, limit=16)
        found = {row[0] for row in frontier.db.execute("SELECT task_id FROM source_catalog_retirement_checks")}
        assert found & {named, retry, follow, detail} == {named, retry, follow}


def test_legacy_unbound_bibliography_ignores_family_and_intent_and_keeps_receipts(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        with frontier.db:
            parent = "legacy-response"
            frontier.observe(parent, "crossref", resource("doi_relation", "10.1234/unrelated",
                             url="https://doi.org/10.1234/unrelated", title="Pancreatic cancer", description="Crossref reference"), 0)
            task_id = frontier.enqueue(spec("doi", "detail", "10.1234/unrelated"), "original-crawl", 0, 999,
                                       parent, "document link at 0 source locator")
            frontier.db.execute("DELETE FROM source_catalog_witnesses")
        report = source_retirement.reconcile(frontier, catalog_relevance.evaluate, limit=16)
        assert report["retired"] == 1
        assert frontier.db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()[0] == "relevance_blocked"
        assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 1
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_unretained_observation_is_not_metadata_authority(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        with frontier.db:
            frontier.observe("unretained-page", "local_document", resource("locator_hint", "https://doi.org/10.1234/source",
                url="https://doi.org/10.1234/source", anchor_text="Historical web archive collection"), 0)
            ident = frontier.enqueue(spec("doi", "detail", "10.1234/source"), "original-crawl", 0, 100,
                                     "unretained-page", "document link at 0")
            decision = frontier.review_catalog_task(ident)
        assert decision["allowed"] is False and decision["reason"] == "retained_metadata_required"
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_provider_selection_does_not_remove_another_owners_current_seed(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        cfg = config()
        cfg["seeds"].append({"provider": "zenodo", "key": "web directories", "family": "directory"})
        initialize(frontier, cfg, ["crossref"])
        initialize(frontier, cfg, ["zenodo"])
        tasks = frontier.db.execute("SELECT * FROM tasks ORDER BY provider").fetchall()
        assert len(tasks) == 2
        assert all(catalog_relevance.evaluate(frontier.db, row)["allowed"] for row in tasks)


def test_legacy_source_witness_projection_and_pagination_reopen_incrementally(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        frontier.init(config("ia"))
        docs = [{"identifier": f"collection-{n}", "title": "Historical internet directory"} for n in range(ROWS)]
        frontier.run(providers=["ia"], limit=1, interval=0,
                     fetch=lambda _: (200, {}, json.dumps({"response": {"docs": docs}}).encode()))
        page = spec("ia", "search", "web archive collection", 2)
        candidates = [row[0] for row in frontier.db.execute("SELECT id FROM source_candidates")]
        with frontier.db:
            frontier.db.execute("DELETE FROM source_catalog_witnesses")
            frontier.db.execute("DELETE FROM source_catalog_parent_projections")
        for candidate in candidates:
            set_disposition(frontier, candidate, "dismissed", "exact version already consumed")
        while source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=16)["more"]:
            pass
        assert state(frontier, page) == "relevance_blocked"
        assert frontier.db.execute("SELECT count(*) FROM source_catalog_witnesses").fetchone()[0] == ROWS
        set_disposition(frontier, candidates[0], "pending", "new source scope")
        while source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=16)["more"]:
            pass
        assert state(frontier, page) == "queued"
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='queued' AND action='detail'").fetchone()[0] == 1
        assert source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=16)["considered"] == 0


def test_legacy_bibliography_projects_each_shared_parent_once(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        frontier.init(config(key="10.1234/catalog", action="detail"))
        references = [{"DOI": f"10.9999/unrelated-{number}", "article-title": "Management of Dementia"}
                      for number in range(2048)]
        payload = {"message": {"DOI": "10.1234/catalog", "title": ["Pancreatic cancer chapter"],
                                "type": "book-chapter", "reference": references}}
        frontier.run(providers=["crossref"], limit=1, interval=0,
                     fetch=lambda _: (200, {}, json.dumps(payload).encode()))
        parent = digest(spec("crossref", "detail", "10.1234/catalog"))
        with frontier.db:
            frontier.db.execute("DELETE FROM source_catalog_parent_projections")
            frontier.db.execute("DELETE FROM source_catalog_witnesses")
            frontier.db.execute("DELETE FROM source_catalog_retirements")
            frontier.db.execute("UPDATE tasks SET state='queued' WHERE id!=?", (parent,))
            frontier.db.execute("UPDATE source_catalog_retirement_scan SET cursor=0,high=(SELECT max(rowid) FROM tasks)")
        scans = []
        frontier.db.set_trace_callback(lambda sql: scans.append(sql) if sql == "SELECT * FROM observations WHERE parent='" + parent + "'" else None)
        retired = 0
        while True:
            result = source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=128)
            retired += result["retired"]
            if not result["more"]:
                break
        frontier.db.set_trace_callback(None)
        assert retired == len(references)
        assert len(scans) == 1
        assert source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=128)["considered"] == 0
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1
        assert frontier.db.execute("SELECT count(*) FROM observations").fetchone()[0] == 1 + len(references)


def test_reopened_legacy_witness_wakes_redirect_after_parent_completed(tmp_path):
    with closing(Frontier(tmp_path / "catalog.sqlite")) as frontier:
        with frontier.db:
            frontier.import_document_bytes(b'<a href="https://zenodo.org/records/42">Regional web archive collection</a>',
                                           "html", "https://library.example.org/sources", "original-crawl")
        frontier.run(providers=["zenodo"], limit=1, interval=0,
                     fetch=lambda _: (302, {"location": "https://zenodo.org/api/records/43"}, b"version redirect"))
        candidate = frontier.db.execute("SELECT id FROM source_candidates").fetchone()[0]
        with frontier.db:
            frontier.db.execute("DELETE FROM source_catalog_witnesses")
            frontier.db.execute("DELETE FROM source_catalog_parent_projections")
        set_disposition(frontier, candidate, "dismissed", "exact source consumed")
        with frontier.db:
            frontier.review_catalog_task(digest(spec("zenodo", "detail", "43")))
        while source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=16)["more"]:
            pass
        assert state(frontier, spec("zenodo", "detail", "43")) == "relevance_blocked"
        set_disposition(frontier, candidate, "pending", "new relevant edition")
        report = source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending, limit=16)
        assert report["restored"] == 1
        assert state(frontier, spec("zenodo", "detail", "43")) == "queued"
        assert state(frontier, spec("zenodo", "detail", "42")) == "redirected"
