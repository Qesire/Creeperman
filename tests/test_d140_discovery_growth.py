"""Synthetic discovery ledger tests. No real transport or provider is used."""
from contextlib import closing
from copy import deepcopy
import json
import time

import pytest

from creeperman import catalog_relevance, source_frontier, source_page_relevance, source_pages
from creeperman import source_retirement, source_watch
from creeperman.d140 import discovery_growth as growth, discovery_growth_runtime as runtime
from creeperman.d140.common import fingerprint

PARENT = "https://netpreserve.org/projects/synthetic-collection/"
GRAPH = "https://netpreserve.org/projects/LinkGate/"
ALIAS = "https://netpreserve.org/projects/linkgate/"
TOPIC = "https://webarchiv.cz/en/topic-collections/synthetic"
CSV = TOPIC + "/urls.csv"
KB = "https://lab.kb.nl/dataset/web-collection-test"
REG = "https://lab.kb.nl/sites/default/files/documenten/test_euronet.csv"
MEDIA = "https://archive95.net/sources/synthetic"
LIST = MEDIA + "/list"
RECORD = "https://zenodo.org/records/123456"
SEEDS = dict(schema=source_frontier.SCHEMA, research_assets=False, seeds=[
    dict(family="synthetic", provider="datacite", key='titles.title:"Unrelated title"')])
SCOPES = dict(schema=source_pages.SCHEMA, scopes=[
    dict(host="netpreserve.org", paths=["/projects/synthetic-collection"], seeds=[PARENT], family="test-project"),
    dict(host="archive95.net", paths=["/sources"], seeds=[MEDIA], family="test-media"),
    dict(host="lab.kb.nl", paths=["/dataset/web-collection-test"], seeds=[KB], family="test-registry"),
    dict(host="webarchiv.cz", paths=["/en/topic-collections/synthetic"], seeds=[TOPIC], family="test-topic")])
ROUTES = {h: {"provider": p} for h, p in zip([*growth.HOSTS, "api.datacite.org"],
                                              ["archive95", "kb", "netpreserve", "webarchiv",
                                               "zenodo", "datacite"], strict=True)}
OPTS = dict(seeds=SEEDS, scopes=SCOPES, routes=ROUTES, providers=["zenodo", "datacite"])
SIG = "c" * 64


def survey():
    return dict(schema=growth.SURVEY, pages=[[u, 0, "parsed"] for u in [PARENT, TOPIC, KB, MEDIA]],
                candidates=[[MEDIA, "catalog_record", "pending", "Synthetic album", [1997], SIG],
                            [CSV, "archive_index", "pending", "", [], SIG],
                            [GRAPH, "collection_listing", "pending", "", [], SIG],
                            [RECORD, "catalog_record", "pending", "Test Web Archive (1996-2024)", [1996], SIG]],
                links=[[u, p, "", [], SIG] for u, p in [(GRAPH, PARENT), (ALIAS, PARENT), (CSV, TOPIC),
                                                         (LIST, MEDIA), (REG, KB)]],
                seen=[growth.seen_key("zenodo", "detail", "123456")], robots=[], omitted={})


def test_one_shot_native_scope_and_file_separation():
    plan = growth.plan(survey(), **OPTS)
    assert {r["url"] for r in plan["pages"]} == {LIST, GRAPH}
    assert {r["url"]: r["action"] for r in plan["files"]} == {
        REG: "source_witness_required", CSV: "native_intake"}
    assert len(plan["catalog"]) == 6
    assert all(q["task"]["action"] == "search" and q["subject"] in q["task"]["key"]
               and q["task"]["page"] == 1 and q["provider"] in OPTS["providers"] for q in plan["catalog"])
    assert len({r["family"] for r in plan["catalog"]}) == 3
    assert not {"new_count", "net_eed", "awards"}.intersection(plan)
    old = deepcopy((SCOPES, SEEDS))
    scoped = growth.overlay(plan, seeds=SEEDS, scopes=SCOPES)
    assert [s["seeds"] for s in scoped["added_scopes"]] == [[LIST]]
    full = growth.overlay(plan, seeds=SEEDS, scopes=SCOPES, exact_paths={GRAPH})
    assert len(full["added_scopes"]) == 2 and all(s["one_shot"] for s in full["added_seeds"])
    for sc in full["added_scopes"]:
        url = sc["seeds"][0]
        source_pages.validate_scope(sc)
        assert source_pages.in_scope(url, sc)
        assert not source_pages.in_scope(url + "/arbitrary", sc)
        assert not source_pages.in_scope(url + "?other=1", sc)
    assert old == (SCOPES, SEEDS)
    assert not growth.plan(survey(), **{**OPTS, "seeds": full["seeds"], "scopes": full["scopes"]})["catalog"]


def test_existing_task_aliases_retained_inventory_and_dispositions(tmp_path):
    old = survey()
    first = growth.plan(old, **OPTS)
    old["seen"].extend(growth.seen_key(q["provider"], "search", q["task"]["key"].swapcase())
                       for q in first["catalog"])
    old["pages"].append([ALIAS, 1, "robots_disallowed"])
    old["robots"].append([CSV, False])
    (tmp_path/"sources.json").write_text(json.dumps({"synthetic": {}, "unseen": {}}))
    (tmp_path/"archives").mkdir()
    (tmp_path/"archives"/"synthetic.json").write_bytes(b"[{}]")
    covered = growth.archive95_coverage(tmp_path)
    assert set(covered) == {LIST}
    plan = growth.plan(old, **OPTS, retained=covered, consumed=[REG])
    assert not plan["pages"] and not plan["files"] and not plan["catalog"]
    assert plan["diagnostics"]["retained_locally"] == 1
    assert plan["diagnostics"]["robots_denied"] == 1


@pytest.mark.parametrize("url", [
    "https://netpreserve.org/members-only-archive/", "https://netpreserve.org/",
    "https://netpreserve.org/projects/LinkGate/?x=1", "https://netpreserve.org/projects/../LinkGate/",
    "https://netpreserve.org/projects/LinkGate/file.warc.gz", "https://netpreserve.org.evil.org/projects/LinkGate/",
    "https://user@netpreserve.org/projects/LinkGate/", "http://netpreserve.org/projects/LinkGate/",
    "https://archive95.net/sources/other/list", "https://lab.kb.nl/sites/default/files/documenten/wrong.csv",
])
def test_unknown_or_unwitnessed_paths_are_not_broad_crawl_seeds(url):
    raw = survey()
    raw["links"] = [[url, PARENT, "", [], SIG], [GRAPH, "https://netpreserve.org/unknown", "", [], SIG]]
    plan = growth.plan(raw, **OPTS)
    assert not plan["pages"] and not plan["files"]


def test_only_settled_outcome_opens_other_derivatives_on_exact_subject():
    raw = survey()
    first = growth.plan(raw, **OPTS)
    raw["seen"].extend(q["operation"] for q in first["catalog"])
    noop = dict(source_url=GRAPH, trial="T1", settlement="a"*64, net_eed="0", new_count=0)
    assert not growth.plan(raw, **OPTS, feedback=[noop, {"title": "metadata", "record_count": 500}])["catalog"]
    win = {**noop, "net_eed": "0.62", "new_count": 1}
    plan = growth.plan(raw, **OPTS, feedback=[win, win])
    assert len(plan["catalog"]) == 4
    assert {r["group"] for r in plan["catalog"]} == {"site-directory", "crawl-index"}
    assert all(r["subject"] == "LinkGate" and r["prior_settled"] for r in plan["catalog"])
    assert GRAPH not in [row["url"] for row in plan["pages"]]


def test_unsupported_or_unissued_records_and_unselected_providers():
    raw = survey()
    raw["seen"] = []
    raw["candidates"].append(["https://zenodo.org/records/77", "catalog_record", "pending",
                              "New Web Archive [WARC]", [1998], SIG])
    raw["seen"].append(growth.seen_key("zenodo", "detail", "77"))
    plan = growth.plan(raw, **{**OPTS, "providers": ["datacite"]})
    assert len(plan["catalog"]) == 1
    assert plan["catalog"][0]["subject"] == "LinkGate"
    assert plan["catalog"][0]["provider"] == "datacite"
    raw["omitted"]["seen"] = 1
    with pytest.raises(ValueError):
        growth.plan(raw, **OPTS)


def test_modified_plan_or_changed_policy_is_rejected():
    proposal = growth.plan(survey(), **OPTS)
    with pytest.raises(ValueError):
        growth.overlay(proposal, seeds={**SEEDS, "seeds": []}, scopes=SCOPES)
    proposal["pages"][0]["url"] = "https://netpreserve.org/"
    with pytest.raises(ValueError):
        growth.overlay(proposal, seeds=SEEDS, scopes=SCOPES, exact_paths=True)


@pytest.fixture
def owner(tmp_path):
    with closing(source_frontier.Frontier(tmp_path / "discovery.sqlite")) as f:
        pages = source_pages.PageFrontier(f)
        pages.init(SCOPES)
        source_watch.initialize(f, SEEDS, OPTS["providers"])
        with f.db:
            for root, links in [(PARENT, [GRAPH]), (TOPIC, [CSV]), (KB, [REG])]:
                scope = next(s for s in SCOPES["scopes"] if root in s["seeds"])
                row = f.db.execute("SELECT * FROM page_tasks WHERE url=?", (root,)).fetchone()
                raw = ("<html><h2>Public datasets</h2>" + "".join(
                    '<a href="' + url + '">Web collection archive</a>' for url in links) + "</html>").encode()
                assert pages._finish_page(row, scope, "received", 200, {"content-type": "text/html"}, raw,
                                          None) == "parsed"
        yield f, pages


def test_runtime_registered_without_provider_calls_and_restart(owner):
    f, pages = owner
    setup = {"families": ["other"], "searches": {}}
    first = runtime.apply(f, **OPTS, setup=setup, exact_paths=True)
    assert first["pages"] == 1 and first["catalog"] == 2
    assert set(setup["families"]) == {"other", *first["families"]}
    assert "growth-netpreserve-link-graph" in first["families"]
    assert not setup["searches"]
    assert all(not d["allowed"] for r in first["files"] for d in r["decisions"])
    tasks = f.db.execute("SELECT * FROM tasks WHERE family LIKE 'growth-%'").fetchall()
    assert len(tasks) == 2 and all(t["state"] == "queued" for t in tasks)
    assert all(catalog_relevance.evaluate(f.db, t)["allowed"] for t in tasks)
    row = f.db.execute("SELECT * FROM page_tasks WHERE url=?", (GRAPH,)).fetchone()
    assert source_page_relevance.evaluate(f.db, row)["allowed"] and row["state"] == "queued"
    assert not f.db.execute("SELECT 1 FROM attempts").fetchone()
    assert not f.db.execute("SELECT 1 FROM page_requests").fetchone()
    second = runtime.apply(f, **OPTS, setup=setup, exact_paths=True)
    assert second["pages"] == second["catalog"] == 0
    with f.db:
        f.db.execute("UPDATE page_tasks SET state='robots_disallowed' WHERE url=?", (GRAPH,))
        f.db.execute("UPDATE tasks SET state='parsed' WHERE family LIKE 'growth-%'")
    # Normal service initialization reloads the base configuration. It must
    # never turn a completed, denied or retired task into a fresh operation.
    pages.init(SCOPES)
    source_watch.initialize(f, SEEDS, OPTS["providers"])
    again = runtime.apply(f, **OPTS, exact_paths=True)
    assert again["catalog"] == again["pages"] == 0
    assert f.db.execute("SELECT state FROM page_tasks WHERE url=?", (GRAPH,)).fetchone()[0] == "robots_disallowed"
    assert f.db.execute("SELECT count(*) FROM tasks WHERE state='parsed'").fetchone()[0] == 2
    assert all(catalog_relevance.evaluate(f.db, t)["allowed"] for t in tasks)


def test_fresh_robots_and_permanent_closure_are_native_vetoes(owner):
    f, pages = owner
    raw = runtime.snapshot(f.db)
    candidates = growth.plan(raw, **OPTS)
    retired = candidates["catalog"][0]["task"]
    now = time.time()
    with f.db:
        f.db.execute("INSERT INTO source_catalog_closed_operations VALUES(?,?,?,?)",
                     (source_retirement.operation(retired), "test", "test", now))
        pages._save_robots("https://netpreserve.org", "Creeperman-D140", 200,
                           b"User-agent: *\nDisallow: /projects/LinkGate/\n", {}, now, now)
    before = tuple(f.db.execute("SELECT * FROM page_robots_http").fetchone())
    result = runtime.apply(f, **OPTS, exact_paths=True)
    assert result["diagnostics"] == {"retired": 1, "robots_denied": 1}
    assert result["pages"] == 0 and result["catalog"] == 1
    assert tuple(f.db.execute("SELECT * FROM page_robots_http").fetchone()) == before
    assert not f.db.execute("SELECT 1 FROM page_tasks WHERE url=?", (GRAPH,)).fetchone()
    assert not f.db.execute("SELECT 1 FROM tasks WHERE id=?", (source_frontier.digest(retired),)).fetchone()


def test_no_unapproved_path_and_native_rollback(owner, monkeypatch):
    f, pages = owner
    before = fingerprint([list(t) for t in f.db.execute("SELECT * FROM source_catalog_seeds")])
    monkeypatch.setattr(f, "review_catalog_task", lambda tid: {"allowed": False})
    with pytest.raises(ValueError):
        runtime.apply(f, **OPTS, exact_paths=True)
    assert before == fingerprint([list(t) for t in f.db.execute("SELECT * FROM source_catalog_seeds")])
    assert not f.db.execute("SELECT 1 FROM tasks WHERE family LIKE 'growth-%'").fetchone()
    monkeypatch.undo()
    result = runtime.apply(f, **OPTS)
    assert result["proposed_paths"] == [GRAPH] and not result["pages"]


def test_driver_idle_turn_ignores_unrelated_rows_and_receipts(owner, monkeypatch):
    f, pages = owner
    setup = {"families": ["other"]}
    driver = runtime.Driver(**OPTS, exact_paths=True)
    first = driver.refresh(f, setup=setup)
    assert first["changed"] and first["catalog"] == 2 and first["pages"] == 1
    with f.db:
        f.enqueue(source_frontier.spec("ia", "search", "Unrelated synthetic sample"), "other", 0, 5,
                  "seed:other", "test old queue")
    writes = f.db.total_changes
    with monkeypatch.context() as mp:
        mp.setattr(runtime, "snapshot", lambda db: pytest.fail("unexpected full survey on idle turn"))
        assert not driver.refresh(f, setup=setup)["changed"]
        assert not driver.refresh(f, setup=setup, feedback=[{"metadata": 9999}])["changed"]
    assert writes == f.db.total_changes
    settled = [dict(source_url=GRAPH, settlement="d"*64, trial="T6", new_count=1, net_eed="0.35")]
    more = driver.refresh(f, setup=setup, feedback=settled)
    assert more["changed"] and more["catalog"] == 4 and not more["pages"]
    assert not driver.refresh(f, setup=setup, feedback=settled)["changed"]
    assert not f.db.execute("SELECT 1 FROM attempts").fetchone()


def test_dynamic_child_follows_a_parsed_topic_index_only():
    raw = survey()
    index = "https://webarchiv.cz/en/topic-collections"
    child = index + "/synthetic-new-collection"
    raw["links"].extend([[index, TOPIC, "", [], SIG], [child, index, "", [], SIG],
                         [child + "/urls.csv", child, "", [], SIG]])
    initial = growth.plan(raw, **OPTS)
    assert index in {r["url"] for r in initial["pages"]}
    assert child not in {r["url"] for r in initial["pages"]}
    raw["pages"].append([index, 1, "reused_local"])
    second = growth.plan(raw, **OPTS)
    assert child in {r["url"] for r in second["pages"]}
    raw["pages"].append([child, 2, "parsed"])
    third = growth.plan(raw, **OPTS)
    assert child + "/urls.csv" in {r["url"] for r in third["files"]}
    assert not any(r["url"].endswith(".csv") for r in third["pages"])


def test_runtime_uses_native_provider_cooldown(owner):
    f, _ = owner
    setup = {"families": []}
    result = runtime.apply(f, **OPTS, setup=setup, exact_paths=True)
    assert result["families"]
    with f.db:
        f.db.execute("INSERT OR REPLACE INTO cooldown(provider,until_epoch) VALUES (?,?)",
                     ("zenodo", time.time() + 3600))
        picked = f.choose(OPTS["providers"], None, families=setup["families"])
        assert picked["provider"] == "datacite"
        f.db.execute("INSERT OR REPLACE INTO cooldown(provider,until_epoch) VALUES (?,?)",
                     ("datacite", time.time() + 3600))
        assert f.choose(OPTS["providers"], None, families=setup["families"]) is None
