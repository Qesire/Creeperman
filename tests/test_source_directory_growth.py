"""Offline directory replenishment using the native discovery ledger."""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import json
from urllib.parse import parse_qs, urlsplit

import pytest

from creeperman import catalog_relevance, source_bulk_inventory, source_candidates
from creeperman import source_directory_growth as growth, source_supply_planner as planner
from creeperman.core import canonical
from creeperman.source_frontier import Frontier, SCHEMA, endpoint, spec
from creeperman.source_queue import SourceQueue

NOW = datetime(2026, 12, 22, tzinfo=timezone.utc)


def _cfg(years=(1997,), peers=()):
    dates = "(" + " OR ".join(map(str, years)) + ")"
    return {"schema": SCHEMA, "seeds": [
        {"provider": "ia", "family": "fixture-directory", "key": 'title:"internet directory" AND ' + dates},
        *({"provider": p, "family": "fixture-" + p, "key": '"web graph" AND ' + dates} for p in peers)]}


def _enabled(f, value=True):
    with f.db:
        f.db.execute("INSERT OR REPLACE INTO settings VALUES('d140-discovery-growth-v1',?)",
                     (json.dumps({"enabled": value}),))


def _finish(f, metadata=None, files=()):
    def fetch(url):
        assert url.startswith("https://archive.org/")
        if "/advancedsearch.php?" in url:
            docs = [metadata] if metadata else []
            body = {"response": {"docs": docs, "numFound": len(docs)}}
        else:
            assert metadata and url == "https://archive.org/metadata/" + metadata["identifier"]
            body = {"metadata": metadata, "files": list(files)}
        return 200, {}, canonical(body)

    result = f.run(providers=["ia"], limit=1, interval=0, fetch=fetch, summarize=False)
    assert result["parsed_this_run"] == 1


def _drain_ordinary(f):
    f.init(_cfg())
    _finish(f)
    for _ in range(2):
        assert planner.refill(f, ["ia"])["recipe"]["kind"] == "goal-partition"
        _finish(f)
    assert planner.refill(f, ["ia"])["state"] == "search_recipes_exhausted"


def _proposals(f, providers=planner.PROVIDERS, families=None):
    seeds = [s for s in planner._seeds(f.db) if families is None or s["family"] in families]
    return [option["operation"]["scope"] for option in planner.propose(
        f.db, seeds, providers, families, NOW, directory_growth=True)]


def test_strict_lanes_reach_126_searches_and_do_not_overlap_issue_terms(tmp_path):
    from creeperman.d140.issue_growth import _TERMS

    issue = {term.casefold() for group in _TERMS.values() for term in group}
    terms = [term.casefold() for group in growth.TITLES.values() for term in group]
    assert not issue.intersection(terms)
    assert all(growth.title_signal(term) for term in terms)
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        f.init(_cfg(planner.YEARS, ["datacite", "zenodo"]))
        assert not _proposals(f)
        _enabled(f)
        candidates = _proposals(f)
        assert len(candidates) == len({endpoint(c["task"]) for c in candidates}) == 126
        assert len(_proposals(f, ("ia",))) == 78
        assert len(_proposals(f, ("zenodo",))) == 24
        assert not _proposals(f, ("crossref",))
        assert not _proposals(f, ("zenodo",), ["fixture-directory"])
        assert not _proposals(f, ("datacite",), ["fixture-datacite"])
        for c in candidates:
            task, recipe = c["task"], c["recipe"]
            assert recipe["provider"] == task["provider"]
            assert task["key"] == planner.query_for(task["provider"], recipe)
            assert len(task["key"]) <= 512 and str(recipe["year"]) in task["key"]
            assert "warc" not in task["key"].casefold()
            assert not planner.query_for(task["provider"], dict(recipe, profile='foo") OR *:*'))
            assert not planner.query_for(task["provider"], dict(recipe, year=2014))
            assert not planner.query_for("ia" if task["provider"] != "ia" else "datacite", recipe)
            assert parse_qs(urlsplit(endpoint(task)).query).get(
                "query" if task["provider"] == "datacite" else "q") == [task["key"]]


def test_alias_requires_exact_active_witness_and_missing_year(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        f.init(_cfg((1996, 1997)))
        _enabled(f)
        _finish(f, {"title": "Northlake Internet Directory 1996", "identifier": "fixture-directory",
                    "date": "1996"})
        planner._index_series(f, 20)
        aliases = [scope for scope in _proposals(f) if scope["recipe"]["kind"] == "directory-alias"]
        alias, = aliases
        assert alias["recipe"]["year"] == 1997
        assert '"Northlake web address book"' in alias["task"]["key"]
        assert not growth.neighbours("The Internet Directory")
        assert not growth.neighbours('Northlake" OR title:* Internet Directory')
        assert not growth.neighbours("Northlake\nInternet Directory")
        assert not growth.neighbours("Northlake Internet Directory or Web Directory")
        with f.db:
            f.db.execute("UPDATE source_candidates SET state='dismissed'")
        assert not any(scope["recipe"]["kind"] == "directory-alias" for scope in _proposals(f))


def test_equivalent_history_ignored_after_reopen_and_across_live_increment(tmp_path):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as f:
        f.init(_cfg())
        _enabled(f)
        first, second, *rest = _proposals(f)
        key = first["task"]["key"]
        seeds = list(planner._seeds(f.db))
        proposal = next(planner.propose(f.db, seeds, ["ia"], None, NOW, directory_growth=True))
        phrases = key.split("(", 1)[1].split(")", 1)[0]
        reverse = key.replace(phrases, " OR ".join(reversed(phrases.split(" OR ")))).upper()
        assert growth.equivalent_key(key) == growth.equivalent_key(reverse)
        assert growth.equivalent_key(key) != growth.equivalent_key(key.replace("1997", "1998"))
        with f.db:
            f.enqueue(spec("ia", "search", reverse, page=2), "old", 0, 1, "fixture", "already attempted")
            assert not planner._current_proposal(
                f.db, proposal, ["ia"], {s["operation"]: s for s in seeds})
        assert _proposals(f) == [second, *rest]
    with closing(Frontier(path)) as f:
        with f.db:
            f.enqueue(second["task"], "old", 0, 1, "fixture", "already attempted")
        assert _proposals(f) == rest


def test_growth_runs_after_initial_inventory_and_switch_revokes_queued_work(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        _drain_ordinary(f)
        _enabled(f)
        job = planner.refill(f, ["ia"], selection="value_ranked")
        assert job["recipe"]["kind"] == "directory-region"
        task = spec("ia", "search", job["query"])
        assert catalog_relevance.evaluate(f.db, {"spec": task})["allowed"]
        assert not planner.authority(f.db, task, seeds=_cfg((1998,)))["allowed"]
        _enabled(f, False)
        assert not planner.authority(f.db, task)["allowed"]
        _enabled(f)
        assert planner.authority(f.db, task)["allowed"]
        assert planner.refill(f, ["ia"])["state"] == "catalog_active"
        _finish(f)
        assert planner.operation_receipt(f.db, job["operation_id"])["result"]["state"] == "enumerated"
        assert not any(entry["task"] == task for entry in _proposals(f))


@pytest.mark.parametrize("peer", ["datacite", "zenodo"])
def test_peer_requires_local_capture_and_directory_authorities(tmp_path, peer):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        f.init(_cfg(peers=[peer]))
        _enabled(f)
        with f.db:
            f.db.execute("UPDATE tasks SET state='parsed' WHERE action='search'")
            for s in planner._seeds(f.db):
                if s["goal"] == "web-captures":
                    prior = planner.query_for(peer, {"kind": "goal-partition", "goal": "web-captures",
                        "carrier": "archive-index", "year": 1997})
                    f.enqueue(spec(peer, "search", prior), "fixture-" + peer, 0, 1, "fixture", "old")
            f.db.execute("UPDATE tasks SET state='parsed' WHERE action='search'")
        job = planner.refill(f, [peer], selection="value_ranked")
        task = spec(peer, "search", job["query"])
        assert job["recipe"]["kind"] == "directory-region"
        proof = planner.authority(f.db, task)
        assert proof["allowed"] and proof["basis"][0]["peer_seed"]["provider"] == peer
        for removed in (0, 1):
            cfg = _cfg(peers=[peer])
            del cfg["seeds"][removed]
            assert not planner.authority(f.db, task, seeds=cfg)["allowed"]


@pytest.mark.parametrize("date", ["1997", None, "2014"])
def test_native_localized_title_without_date_reaches_detail_not_ledger(tmp_path, date):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as f, closing(SourceQueue(tmp_path / "queue", path)) as q:
        _drain_ordinary(f)
        _enabled(f)
        for _ in range(len(growth.TITLES)):
            job = planner.refill(f, ["ia"])
            if job["recipe"].get("profile") == "es":
                break
            _finish(f)
        assert "directorio de sitios web" in job["query"]
        item = {"title": "Directorio de sitios web 1997", "identifier": "fixture-regional-1997"}
        _finish(f, item)
        assert f.db.execute("SELECT state FROM tasks WHERE action='detail'").fetchone()[0] == "queued"
        _finish(f, dict(item, date=date), [{"name": "directory.iso", "format": "ISO Image",
                         "source": "original", "size": "1048576", "sha1": "1" * 40}])
        if date != "1997":
            assert not q.intake()["enqueued"]
            return
        assert q.intake()["enqueued"] == 1
        row, = q.claim("fixture", 1, ["iso9660"], "fixture-claim", inspection_capable=True)["items"]
        assert row["task"]["source_url"].endswith("/fixture-regional-1997/directory.iso")
        assert row["task"]["source_semantics"]["historical_year_verified"] is False
        assert row["admission"]["action"] == "inspect"
        assert q.intake()["enqueued"] == 0


def test_signal_only_on_catalog_title_and_structured_year_for_carrier():
    record = {"kind": "collection_record", "provider": "ia", "title": "北海道ホームページリンク集"}
    assert source_candidates.catalog_signal(record, record["title"], "")
    assert not source_bulk_inventory.contemporary_directory(record)
    assert source_bulk_inventory.contemporary_directory({**record, "metadata_date": "1999"})
    assert not source_bulk_inventory.contemporary_directory({**record, "metadata_date": ["1999", "2001"]})
    assert not source_bulk_inventory.contemporary_directory({**record, "metadata_date": "2011"})
    assert not source_candidates.catalog_signal({**record, "title": "Bienvenido"}, "Bienvenido", "Annuaire du web")
    assert not growth.title_signal("How to access the internet")
    assert not growth.title_signal("Webverzeichnissoftware")
    assert not growth.title_signal("ISP")


def test_empty_selection_survives_reopen_and_invalidates_on_input_changes(tmp_path, monkeypatch):
    path = tmp_path / "source.sqlite"
    with closing(Frontier(path)) as f:
        _drain_ordinary(f)
        _enabled(f)
        with f.db:
            for proposal in _proposals(f):
                f.enqueue(proposal["task"], "fixture-directory", 0, 1, "fixture", "old")
            f.db.execute("UPDATE tasks SET state='parsed' WHERE state='queued'")
        assert planner.refill(f, ["ia"], now=NOW)["state"] == "search_recipes_exhausted"

    seen = []
    ordinary = planner.propose

    def observe(*a, **kw):
        seen.append(kw.get("directory_growth", False))
        yield from ordinary(*a, **kw)

    monkeypatch.setattr(planner, "propose", observe)
    with closing(Frontier(path)) as f:
        assert planner.refill(f, ["ia"], now=NOW)["state"] == "search_recipes_exhausted"
        assert not seen
        assert planner.refill(f, ["ia"], now=NOW.replace(day=29))["planned"] == 0
        assert seen == [False, True]
        seen.clear()
        f.init(_cfg((1997, 1998)))
        _finish(f)
        assert planner.refill(f, ["ia"], now=NOW.replace(day=29))["recipe"]["year"] == 1998
        assert seen == [False]


def test_duplicate_metadata_witnesses_do_not_starve_peer_providers(tmp_path):
    with closing(Frontier(tmp_path / "source.sqlite")) as f:
        cfg = _cfg(planner.YEARS, ["datacite", "zenodo"])
        f.init(cfg)
        _enabled(f)
        with f.db:
            seeds = list(planner._seeds(f.db))
            for option in list(planner.propose(f.db, seeds, planner.PROVIDERS, None, NOW)):
                f.enqueue(option["operation"]["scope"]["task"], "old", 0, 1, "fixture", "old")
            f.db.execute("UPDATE tasks SET state='parsed'")
            f.db.execute("INSERT INTO cooldown VALUES('ia',9999999999)")
        dispatched = [planner.refill(f, planner.PROVIDERS, ready_floor=2, selection="value_ranked")
                      for _ in range(6)]
        assert sorted(row["provider"] for row in dispatched) == sorted(list(planner.PROVIDERS) * 2)
        assert len({row["operation_id"] for row in dispatched}) == 6
        assert f.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert f.db.execute("SELECT until_epoch FROM cooldown WHERE provider='ia'").fetchone()[0] == 9999999999
