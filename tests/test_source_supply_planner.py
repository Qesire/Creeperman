"""Source replenishment uses synthetic catalog receipts, never live originals."""
from contextlib import closing
import json

import pytest

from creeperman import catalog_relevance, source_retirement
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, ROWS, SCHEMA, spec
from creeperman.source_queue import SourceQueue
from creeperman.source_supply_planner import authority, operation_receipt, query_for, refill


def config(years=(1996, 1997)):
    return {"schema": SCHEMA, "seeds": [{"provider": "ia", "family": "historical-directory",
        "key": 'title:"internet directory" AND (' + " OR ".join(map(str, years)) + ")"}]}


def empty_catalog(url):
    assert url.startswith("https://archive.org/advancedsearch.php?")
    return 200, {}, canonical({"response": {"numFound": 0, "docs": []}})


def finish(frontier, fetch=empty_catalog):
    result = frontier.run(providers=["ia"], limit=1, interval=0, fetch=fetch, summarize=False)
    assert result["parsed_this_run"] == 1
    return result


def initialized(frontier, years=(1996, 1997)):
    frontier.init(config(years))
    finish(frontier)


def test_value_ranked_supply_selects_mature_arm_and_seals_receipt(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        with frontier.db:
            frontier.db.execute("""INSERT INTO discovery_operation_values
                VALUES('historical-directory',1997,'discover_collection',1,'4','4')""")
        plan = refill(frontier, ["ia"], selection="value_ranked")
        assert plan["recipe"]["year"] == 1997
        assert plan["operator"] == "discover_collection"
        before = operation_receipt(frontier.db, plan["operation_id"])
        assert before["choice"]["mode"] == "value_ranked"
        assert before["result"] is None
        finish(frontier)
        after = operation_receipt(frontier.db, before["plan_id"])
        assert after["operation_id"] == plan["operation_id"]
        assert after["result"]["state"] == "enumerated"


def test_finished_inputs_refill_distinct_year_material_scopes_once_across_restart(tmp_path):
    path = tmp_path / "source.sqlite"
    expected = [(1996, "software"), (1997, "software"), (1996, "texts"), (1997, "texts")]
    with closing(Frontier(path)) as frontier:
        initialized(frontier)
        first = refill(frontier, ["ia", "crossref"])
        assert first["planned"] == 1 and first["provider"] == "ia"
        assert first["recipe"]["year"] == 1996 and first["recipe"]["carrier"] == "software"
        assert authority(frontier.db, spec("ia", "search", first["query"]))["allowed"]
        assert catalog_relevance.evaluate(frontier.db, {"spec": spec("ia", "search", first["query"])})["allowed"]
        # A queued operation, including provider cooldown, means supply exists.
        with frontier.db:
            frontier.db.execute("INSERT OR REPLACE INTO cooldown VALUES('ia',9999999999)")
        assert refill(frontier, ["ia"])["state"] == "catalog_active"
        with frontier.db:
            frontier.db.execute("DELETE FROM cooldown")
    with closing(Frontier(path)) as frontier:
        assert refill(frontier, ["ia"])["state"] == "catalog_active"
        finish(frontier)
        for year, carrier in expected[1:]:
            planned = refill(frontier, ["ia"])
            assert (planned["recipe"]["year"], planned["recipe"]["carrier"]) == (year, carrier)
            finish(frontier)
        exhausted = refill(frontier, ["ia"])
        assert exhausted["state"] == "search_recipes_exhausted"
        assert exhausted["exhausted_scope"] == "configured_search_recipes"
        assert exhausted["all_source_inventory_exhausted"] is False
        assert refill(frontier, ["ia"])["planned"] == 0
        assert frontier.db.execute("SELECT count(*) FROM source_supply_plans").fetchone()[0] == 4
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 5


def test_exhausted_recipes_refill_unissued_authorized_bulk_year(tmp_path):
    anchor = "ia-bulk-v1:medicalheritagelibrary:1996:texts"
    sibling = "ia-bulk-v1:medicalheritagelibrary:1997:texts"
    configuration = config()
    active = {**configuration, "seeds": [*configuration["seeds"], {
        "provider": "ia", "family": "bulk-historical-inventory", "key": anchor}]}

    def bulk_fetch(url):
        assert "/services/search/v1/scrape?" in url
        return 200, {}, canonical({"items": [], "count": 0, "total": 0})

    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier:
        initialized(frontier)
        frontier.init(active)
        finish(frontier, bulk_fetch)
        for _ in range(4):
            refill(frontier, ["ia"])
            finish(frontier)
        assert refill(frontier, ["ia"])["state"] == "search_recipes_exhausted"
        plan = refill(frontier, ["ia"], selection="value_ranked", bulk_scopes=(anchor,))
        assert plan["query"] == sibling
        assert plan["recipe"]["kind"] == "bulk-inventory-year"
    with closing(Frontier(path)) as frontier:
        assert authority(frontier.db, spec("ia", "search", sibling))["allowed"]
        finish(frontier, bulk_fetch)
        assert refill(frontier, ["ia"], bulk_scopes=(anchor,))["state"] == "search_recipes_exhausted"
        frontier.init(configuration)
        assert not authority(frontier.db, spec("ia", "search", sibling))["allowed"]
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='queued'").fetchone()[0] == 0


def test_real_pipeline_refill_search_detail_intake_and_claim(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        initialized(frontier)
        assert queue.claim("fixture-worker", 1, ["iso9660"], "before-supply")["items"] == []
        plan = refill(frontier, ["ia"])
        requests = []
        def catalog(url):
            requests.append(url)
            if "/advancedsearch.php?" in url:
                data = {"response": {"numFound": 1, "docs": [{"identifier": "fixture-new-directory-1996",
                    "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"}]}}
            else:
                assert url == "https://archive.org/metadata/fixture-new-directory-1996"
                data = {"metadata": {"identifier": "fixture-new-directory-1996",
                    "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"},
                    "files": [{"name": "directory.iso", "format": "ISO Image", "source": "original",
                               "size": "1048576", "sha1": "1" * 40}]}
            return 200, {}, canonical(data)
        finish(frontier, catalog)
        assert refill(frontier, ["ia"])["state"] == "catalog_active"  # discovered detail before another search
        finish(frontier, catalog)
        assert len(requests) == 2 and plan["query"] != config()["seeds"][0]["key"]
        from creeperman.source_candidates import file_supply_progress
        original_supply = file_supply_progress(frontier.db)
        assert original_supply["discovered"] == 1 and original_supply["last_discovered_utc"]
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture-worker", 1, ["iso9660"], "after-supply")["items"]
        assert item["task"]["source_url"].endswith("/fixture-new-directory-1996/directory.iso")
        assert item["admission"]["target_years"] == [1996]
        assert item["task"]["source_semantics"]["historical_year_verified"] is False
        assert queue.intake()["enqueued"] == 0


def test_reservation_tops_up_without_waiting_for_an_empty_queue(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        first = refill(frontier, ["ia"], ready_floor=2)
        second = refill(frontier, ["ia"], ready_floor=2)
        assert first["operation_id"] != second["operation_id"]
        assert refill(frontier, ["ia"], ready_floor=2)["state"] == "catalog_active"
        choices = [json.loads(row[0]) for row in frontier.db.execute("SELECT body FROM source_supply_choices")]
        assert sorted(row["inventory_before"]["ia"] for row in choices) == [0, 1]
        assert all(row["chosen"] in {item["operation_id"] for item in row["compared"]} for row in choices)
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1


def test_paginated_scope_seals_once_from_actual_attempts(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier:
        initialized(frontier)
        plan = refill(frontier, ["ia"])
        witness = {"identifier": "fixture-internet-directory-1996",
                   "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"}
        full = canonical({"response": {"numFound": ROWS + 1, "docs": [witness, *([{}] * (ROWS - 1))]}})
        finish(frontier, lambda _: (200, {}, full))
        assert frontier.db.execute("SELECT count(*) FROM source_supply_results").fetchone()[0] == 0
        # This run's bound leaves the continuation unresolved.
        stopped = frontier.run(providers=["ia"], limit=1, interval=0, max_depth=0, max_pages=1, fetch=empty_catalog,
                               summarize=False)
        assert stopped["attempted_this_run"] == 0
    with closing(Frontier(path)) as frontier:
        blocked = frontier.run(providers=["ia"], limit=1, interval=0, max_depth=0,
                               fetch=lambda _: (503, {"retry-after": "0"}, b"temporarily unavailable"),
                               summarize=False)
        assert blocked["attempted_this_run"] == 1 and blocked["parsed_this_run"] == 0
        assert frontier.db.execute("SELECT count(*) FROM source_supply_results").fetchone()[0] == 0
        assert frontier.recover_retries() == 1
        completed = frontier.run(providers=["ia"], limit=1, interval=0, max_depth=0,
                                 fetch=empty_catalog, summarize=False)
        assert completed["parsed_this_run"] == 1
        captured = frontier.db.execute("SELECT body FROM source_supply_results").fetchone()[0]
        receipt = json.loads(captured)
        assert receipt["operation_id"] == plan["operation_id"]
        assert receipt["last_page"] == 2
        assert receipt["cost"]["requests"] == 3
        assert len({row["task_id"] for row in receipt["attempts"]}) == 3
        assert receipt["cost"]["received_bytes"] == sum(row["received_bytes"] for row in receipt["attempts"])
        assert all(row["sha"] for row in receipt["attempts"])
        from creeperman.source_supply_planner import record_enumeration
        last = receipt["attempts"][-1]["task_id"]
        with frontier.db:
            record_enumeration(frontier.db, spec("ia", "search", plan["query"], page=2), last)
        assert frontier.db.execute("SELECT body FROM source_supply_results").fetchone()[0] == captured


@pytest.mark.parametrize("selection", ["deterministic", "value_ranked"])
def test_expensive_empty_scope_steers_the_next_choice_after_restart(tmp_path, selection):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier:
        initialized(frontier)
        first = refill(frontier, ["ia"])
        payload = canonical({"response": {"numFound": 0, "docs": []}, "padding": " " * (2 << 20)})
        finish(frontier, lambda _: (200, {}, payload))

    with closing(Frontier(path)) as frontier:
        next_plan = refill(frontier, ["ia"], selection=selection, request_allowance=1)
        assert next_plan["recipe"]["year"] == 1997
        assert next_plan["choice_mode"] == ("value_ranked" if selection == "value_ranked" else "measured_supply_efficiency")
        receipt = json.loads(frontier.db.execute("SELECT body FROM source_supply_choices ORDER BY "
            "json_extract(body,'$.reserved_at') DESC LIMIT 1").fetchone()[0])
        comparison = next(item for item in receipt["compared"]
                     if item["operation"]["scope"]["recipe"]["year"] == first["recipe"]["year"])
        spent = comparison["catalog_signal"]
        if selection == "value_ranked":
            assert comparison["estimated_capacity"] == {
                "measured_scopes": 1, "requests_per_scope": 1.0, "candidate_sources_per_request": 0.0,
                "candidate_sources_per_resource_unit": 0.0, "empty_scope_fraction": 1.0,
            }
            assert comparison["scope_fits_catalog_allowance"] is True
        assert spent["received_bytes"] == len(payload)
        assert spent["requests"] == 1
        assert spent["sources_discovered"] == 0
        assert spent["empty_scopes"] == 1


def test_empty_holding_cost_stays_with_exact_subject(tmp_path):
    from creeperman.source_supply_planner import _catalog_signal

    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        first = refill(frontier, ["ia"])
        finish(frontier)
        recipe = {**first["recipe"], "kind": "witnessed-holdings", "subject": "northlake web guide"}
        # Use the complete physical receipt from the normal pipeline as a
        # fixture for an exhausted holding with the same planned family/year.
        with frontier.db:
            frontier.db.execute("UPDATE source_supply_plans SET recipe=? WHERE task_id=?",
                                (canonical(recipe).decode(), first["task_id"]))
        spent = _catalog_signal(frontier.db, "historical-directory", 1996, recipe["subject"])
        assert spent["requests"] == 1 and spent["empty_scopes"] == 1
        assert _catalog_signal(frontier.db, "historical-directory", 1996, "other web guide") is None
        assert _catalog_signal(frontier.db, "historical-directory", 1996) is None


def test_optical_web_guide_search_receipt_reopens_exact_item_and_supplies_inspection(tmp_path, monkeypatch):
    from creeperman import source_inventory

    path = tmp_path / "source.sqlite"
    item_id = "fixture-best-web-sites-3-96"
    title = "Chip Special Best Web Sites 3/96"
    metadata = {"identifier": item_id, "title": title, "date": "1996-03-01",
                "description": "The title of this CD-ROM is Schnäppchen im Internet.",
                "collection": ["cdromsoftware", "vintagesoftware"]}
    unrelated = {"identifier": "web-guide-toolkit", "title": "Web Guide Toolkit",
                 "collection": ["cdromsoftware"], "date": "1996"}
    with monkeypatch.context() as previous:
        previous.setattr(source_inventory, "ia_web_guide", lambda _: False)
        with closing(Frontier(path)) as frontier:
            frontier.init(config())
            finish(frontier, lambda _: (200, {}, canonical({"response": {"numFound": 2,
                   "docs": [metadata, unrelated]}})))
            assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='relevance_blocked'").fetchone()[0] == 2
            with frontier.db:
                frontier.db.execute("DELETE FROM settings WHERE key=?", (catalog_relevance._IA_WEB_GUIDE_RECHECK,))

    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        assert source_retirement.reconcile(frontier, catalog_relevance.evaluate_pending)["restored"] == 1
        requests = []
        def detail(url):
            requests.append(url)
            assert url == "https://archive.org/metadata/" + item_id
            return 200, {}, canonical({"metadata": metadata, "files": [
                {"name": "chip_3_96.iso", "format": "ISO Image", "source": "original",
                 "size": "1048576", "sha1": "1" * 40},
                {"name": "chip_3_96_preview.iso", "format": "ISO Image", "source": "derivative",
                 "size": "1024", "sha1": "2" * 40}]})
        finish(frontier, detail)
        assert len(requests) == 1
        assert frontier.db.execute("SELECT count(*) FROM tasks WHERE state='relevance_blocked'").fetchone()[0] == 1
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("fixture-worker", 1, ["iso9660"], "replayed-guide",
                            inspection_capable=True)["items"]
        assert item["task"]["source_url"].endswith(f"/{item_id}/chip_3_96.iso")
        assert item["admission"]["action"] == "inspect"
        assert item["admission"]["target_years"] == []
        assert queue.intake()["enqueued"] == 0


def test_user_removed_or_closed_seed_cannot_authorize_descendant_questions(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        planned = refill(frontier, ["ia"])
        task = spec("ia", "search", planned["query"])
        seed = spec("ia", "search", config()["seeds"][0]["key"])
        with frontier.db:
            frontier.db.execute("INSERT INTO source_catalog_closed_operations VALUES(?,?,?,?)",
                (source_retirement.operation(seed), "explicit fixture closure", "fixture", 1))
        assert not authority(frontier.db, task)["allowed"]
        with frontier.db:
            frontier.review_catalog_task(planned["task_id"])
        assert refill(frontier, ["ia"])["planned"] == 0
        with frontier.db:
            frontier.db.execute("DELETE FROM source_catalog_closed_operations")
            catalog_relevance.register_seeds(frontier.db, {"seeds": []})
        assert authority(frontier.db, task)["reason"] == "source_supply_scope_removed"
        assert refill(frontier, ["ia"])["state"] == "search_recipes_exhausted"


def test_closed_partition_and_existing_revisit_are_not_made_new(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        first = refill(frontier, ["ia"])
        operation = spec("ia", "search", first["query"])
        with frontier.db:
            frontier.db.execute("INSERT INTO source_catalog_closed_operations VALUES(?,?,?,?)",
                (source_retirement.operation(operation), "operator closed this year/material", "fixture", 1))
            frontier.review_catalog_task(first["task_id"])
        second = refill(frontier, ["ia"])
        assert second["recipe"]["year"] == 1997 and second["query"] != first["query"]
        finish(frontier)
        # An already completed transport revisit also consumes that operation.
        recipe = {"kind": "goal-partition", "goal": "internet-directory", "year": 1996, "carrier": "texts"}
        with frontier.db:
            past = frontier.enqueue({**spec("ia", "search", query_for("ia", recipe)), "revisit": 123},
                                    "historical-directory", 0, 5, "fixture:past", "fixture historical receipt")
            frontier.db.execute("UPDATE tasks SET state='parsed' WHERE id=?", (past,))
        third = refill(frontier, ["ia"])
        assert (third["recipe"]["year"], third["recipe"]["carrier"]) == (1997, "texts")


def test_consumed_directory_still_supplies_other_edition_but_not_same_bytes(tmp_path):
    from test_source_delivery_contract import CDX, commit_cdx
    from creeperman.source_candidates import set_disposition
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as frontier, closing(SourceQueue(tmp_path / "hub", path)) as queue:
        initialized(frontier, years=(1996, 1997, 1998))
        landing = "https://library.example.org/edition-1996"
        body = b'<script type="application/ld+json">' + canonical({
            "@context": "https://schema.org", "@type": "Dataset", "@id": "#directory",
            "name": "Northlake Internet Directory (1996 Edition)", "temporalCoverage": "1996/1996",
            "distribution": {"contentUrl": "https://storage.example.org/old.cdxj",
                             "encodingFormat": "application/x-cdxj", "contentSize": len(CDX)}}) + b"</script>"
        with frontier.db:
            frontier.import_document_bytes(body, "html", landing, "historical-directory")
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "old-edition")["items"]
        commit_cdx(queue, item, tmp_path / "original.cdxj")
        next_edition = refill(frontier, ["ia"])
        assert next_edition["recipe"] == {"kind": "directory-series", "goal": "internet-directory",
                                          "year": 1997, "subject": "Northlake Internet Directory"}
        assert authority(frontier.db, spec("ia", "search", next_edition["query"]))["allowed"]
        assert queue.intake()["enqueued"] == 0
        assert queue.summary()["states"] == {"parsed": 1}
        finish(frontier)
        assert refill(frontier, ["ia"])["recipe"]["kind"] == "goal-partition"
        catalog = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (landing,)).fetchone()[0]
        set_disposition(frontier, catalog, "dismissed", "fixture source withdrawn")
        assert not authority(frontier.db, spec("ia", "search", next_edition["query"]))["allowed"]


def test_disabled_providers_unrelated_seed_and_family_filter_never_create_queries(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        assert refill(frontier, ["crossref", "doi"])["state"] == "providers_disabled"
        assert refill(frontier, ["ia"], families=["another-family"])["planned"] == 0
        with frontier.db:
            catalog_relevance.register_seeds(frontier.db, {"seeds": [
                {"provider": "ia", "key": "Counter-Strike SVG map tags 1996"}]})
        assert refill(frontier, ["ia"])["state"] == "search_recipes_exhausted"
        assert frontier.db.execute("SELECT count(*) FROM source_supply_plans").fetchone()[0] == 0


@pytest.mark.parametrize("provider,action,searches,details,expected", [
    ("crossref", "search", ["ia"], ["ia"], "planned"),
    ("crossref", "search", ["ia", "crossref"], ["ia"], "planned"),
    ("doi", "detail", ["ia"], ["ia"], "planned"),
    ("doi", "detail", ["ia"], ["ia", "doi"], "planned"),
    ("ia", "detail", ["ia"], ["ia"], "catalog_active"),
])
def test_only_work_for_the_same_provider_holds_its_supply(tmp_path, provider, action, searches, details, expected):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        with frontier.db:
            key = "10.9999/fixture" if provider == "doi" else "fixture-item"
            frontier.enqueue(spec(provider, action, key),
                             "historical-directory", 0, 5, "fixture:old", "retained configuration task")
            frontier.db.execute("INSERT OR REPLACE INTO cooldown VALUES(?,9999999999)", (provider,))
        result = refill(frontier, searches, detail_providers=details)
        assert result["state"] == expected


def test_actual_series_feed_more_tracks_batch_progress(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        with frontier.db:
            for n in range(3):
                frontier.import_document_bytes(
                    f'<a href="https://collections.example.org/part-{n}">Web archive collection {n}</a>'.encode(),
                    "html", "https://guide.example.org/" + str(n), "historical-directory")
        first = refill(frontier, ["ia"], limit=1)
        assert first["more"] is True
        finish(frontier)
        second = refill(frontier, ["ia"], limit=1)
        assert second["more"] is True
        finish(frontier)
        assert refill(frontier, ["ia"], limit=1)["more"] is False


def test_out_of_bounds_continuation_does_not_hold_its_provider(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as frontier:
        initialized(frontier)
        with frontier.db:
            frontier.enqueue(spec("ia", "search", "old query", page=3), "historical-directory", 0, 5,
                             "fixture:prior-page", "fixture continuation")
        assert refill(frontier, ["ia"])["state"] == "catalog_active"
        assert refill(frontier, ["ia"], max_pages=1)["state"] == "planned"



def test_retained_ia_collection_refills_after_old_recipes_and_shifts_ingest_window(tmp_path):
    from datetime import datetime, timezone
    from creeperman.source_candidates import set_disposition

    path = tmp_path / "source.sqlite"
    monday = datetime(2026, 12, 7, tzinfo=timezone.utc)
    with closing(Frontier(path)) as frontier:
        initialized(frontier, years=(1996,))
        seeds = config((1996,))
        seeds["seeds"].append({"provider": "ia", "action": "detail", "family": "historical-directory",
                               "key": "fixture-seen-edition"})
        frontier.init(seeds)

        def retained_detail(url):
            assert url == "https://archive.org/metadata/fixture-seen-edition"
            return 200, {}, canonical({"metadata": {"identifier": "fixture-seen-edition",
                "title": "Northlake Internet Directory (1996 Edition)", "date": "1996",
                "collection": ["fixture-directory-collection", "fav-not-a-source", "inlibrary"]},
                "files": []})

        finish(frontier, retained_detail)
        for _ in range(2):
            assert refill(frontier, ["ia"], now=monday)["recipe"]["kind"] == "goal-partition"
            finish(frontier)
        inventory = refill(frontier, ["ia"], now=monday)
        assert inventory["recipe"] == {"kind": "collection-inventory", "goal": "internet-directory",
                                       "year": 1996, "collection": "fixture-directory-collection"}
        assert "subject:" in inventory["query"] and "addeddate:" not in inventory["query"]
        assert authority(frontier.db, spec("ia", "search", inventory["query"]))["allowed"]
        assert not refill(frontier, ["ia"], now=monday, ready_floor=2)["planned"]
        end = "https://archive.org/metadata/fixture-new-edition"
        def new_edition(url):
            if url == end:
                return 200, {}, canonical({"metadata": {"identifier": "fixture-new-edition",
                    "title": "1996 Eastlake Web Directory", "date": "1996"},
                    "files": [{"name": "new.iso", "format": "ISO Image", "source": "original",
                               "size": "1048576", "sha1": "1" * 40}]})
            assert "collection%3A" in url
            return 200, {}, canonical({"response": {"numFound": 1, "docs": [
                {"identifier": "fixture-new-edition", "title": "1996 Eastlake Web Directory", "date": "1996"}]}})
        finish(frontier, new_edition)
        finish(frontier, new_edition)
        with closing(SourceQueue(tmp_path / "hub", path)) as queue:
            assert queue.intake()["enqueued"] == 1
            item, = queue.claim("fixture-worker", 1, ["iso9660"], "collection-discovered")["items"]
            assert item["task"]["source_url"].endswith("/fixture-new-edition/new.iso")
        delta = refill(frontier, ["ia"], now=monday)
        assert delta["recipe"]["added_week"] == "2026-11-30"
        assert "addeddate:[2026-11-30T00:00:00Z TO 2026-12-06T23:59:59Z]" in delta["query"]
        assert "publicdate:" in delta["query"]
        finish(frontier)
        assert refill(frontier, ["ia"], now=monday)["planned"] == 0
    with closing(Frontier(path)) as frontier:
        assert refill(frontier, ["ia"], now=monday)["planned"] == 0
        later = datetime(2026, 12, 28, tzinfo=timezone.utc)
        next_delta = refill(frontier, ["ia"], now=later)
        assert next_delta["recipe"]["added_week"] == "2026-12-07"
        failed = frontier.run(providers=["ia"], limit=1, interval=0,
                              fetch=lambda _: (200, {}, b'{"error":"fixture invalid response"}'),
                              summarize=False)
        assert failed["attempted_this_run"] == 1 and failed["parsed_this_run"] == 0
        assert refill(frontier, ["ia"], now=later)["planned"] == 0
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?",
                   ("https://archive.org/details/fixture-seen-edition",)).fetchone()[0]
        set_disposition(frontier, candidate, "dismissed", "fixture member withdrawn")
        decision = authority(frontier.db, spec("ia", "search", next_delta["query"]))
        assert decision["reason"] == "source_supply_scope_removed"

def test_ranked_replenishment_uses_retained_edition_after_configured_recipes(tmp_path):
    with closing(Frontier(tmp_path / "frontier.sqlite")) as frontier:
        initialized(frontier, years=(1996,))
        landing = "https://library.example.org/northlake"
        body = b'<script type="application/ld+json">' + canonical({
            "@context": "https://schema.org", "@type": "Dataset", "@id": "#edition",
            "name": "Northlake Internet Directory (1996 Edition)", "temporalCoverage": "1996/1996",
            "distribution": {"contentUrl": "https://storage.example.org/old.cdxj",
                             "encodingFormat": "application/x-cdxj", "contentSize": 1000},
        }) + b"</script>"
        with frontier.db:
            frontier.import_document_bytes(body, "html", landing, "historical-directory")
        for _ in range(2):
            assert refill(frontier, ["ia"])["recipe"]["kind"] == "goal-partition"
            finish(frontier)
        assert refill(frontier, ["ia"])["state"] == "search_recipes_exhausted"
        selected = refill(frontier, ["ia"], selection="value_ranked")
        assert selected["recipe"] == {"kind": "witnessed-edition", "goal": "internet-directory",
                                      "year": 1996, "subject": "Northlake Internet Directory"}
        assert authority(frontier.db, spec("ia", "search", selected["query"]))["allowed"]
        finish(frontier)
        assert refill(frontier, ["ia"], selection="value_ranked")["planned"] == 0

def test_witnessed_alternate_excludes_retained_exact_hit_and_discovers_original(tmp_path):
    from datetime import datetime, timezone

    state = tmp_path / "frontier.sqlite"
    now = datetime(2026, 12, 7, tzinfo=timezone.utc)
    with closing(Frontier(state)) as frontier:
        initialized(frontier, years=(1996,))
        seeds = config((1996,))
        seeds["seeds"].append({"provider": "ia", "action": "detail", "family": "historical-directory",
                               "key": "old-northlake"})
        frontier.init(seeds)
        finish(frontier, lambda _: (200, {}, canonical({"metadata": {
            "identifier": "old-northlake", "title": "Northlake Internet Directory (1996 Edition)",
            "date": "1996", "collection": ["northlake-archive"]}, "files": []})))
        # Drain the normal partitions and the proven collection's inventory and update.
        for kind in ("goal-partition", "goal-partition", "collection-inventory", "collection-inventory"):
            assert refill(frontier, ["ia"], now=now)["recipe"]["kind"] == kind
            finish(frontier)

        exact = refill(frontier, ["ia"], now=now, selection="value_ranked")
        assert exact["recipe"]["kind"] == "witnessed-edition"
        assert refill(frontier, ["ia"], now=now, selection="value_ranked")["planned"] == 0
        finish(frontier, lambda _: (200, {}, canonical({"response": {"numFound": 1, "docs": [
            {"identifier": "old-northlake", "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"},
        ]}})))

        alternate = refill(frontier, ["ia"], now=now, selection="value_ranked")
        assert alternate["recipe"]["kind"] == "witnessed-edition-alternate"
        assert alternate["recipe"]["excluded_items"] == ["old-northlake"]
        assert 'collection:"northlake-archive"' in alternate["query"]
        assert 'title:("Northlake" AND "Internet" AND "Directory")' in alternate["query"]
        assert 'description:("Northlake" AND "Internet" AND "Directory")' in alternate["query"]
        assert 'NOT identifier:("old-northlake")' in alternate["query"]
        assert authority(frontier.db, spec("ia", "search", alternate["query"]))["allowed"]
        finish(frontier, lambda _: (200, {}, canonical({"response": {"numFound": 1, "docs": [
            {"identifier": "new-northlake", "title": "Northlake Archive CD-ROM", "date": "1996",
             "description": "Contains original 1996 Northlake Internet Directory on CD-ROM."},
        ]}})))
        finish(frontier, lambda _: (200, {}, canonical({"metadata": {
            "identifier": "new-northlake", "title": "1996 Internet Directory Northlake", "date": "1996",
            "description": "Contains original 1996 Northlake Internet Directory on CD-ROM.",
            "collection": ["northlake-archive"]},
            "files": [{"name": "source.iso", "source": "original", "format": "ISO Image",
                       "size": "409600", "sha1": "b" * 40}]})))
        with closing(SourceQueue(tmp_path / "hub", state)) as queue:
            assert queue.intake()["enqueued"] == 1
            item, = queue.claim("fixture-worker", 1, ["iso9660"], "alternate-route", inspection_capable=True)["items"]
            assert item["task"]["source_url"].endswith("/new-northlake/source.iso")
        plan_id = alternate["recipe"]["prior_plan"]
        assert frontier.db.execute("""SELECT count(*) FROM source_supply_plans
            WHERE json_extract(recipe,'$.prior_plan')=?""", (plan_id,)).fetchone()[0] == 1
