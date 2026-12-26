"""Discovery fixtures never acquire an original and never open a socket."""
import itertools
import json
from pathlib import Path

import pytest

from creeperman.d140 import catalog

KIND = "synthetic_fixture"
HOST = "library.example.org"
LANDING = f"https://{HOST}/catalog/web-archive"
ROUTE = {"provider": "library", "contract": "fixture", "requests_max": 2,
         "bytes_max": 1024 * 1024, "output_max_bytes": 1024 * 1024}


def _producer(root, *, directory=None, route=None, **kwargs):
    root = Path(root)
    root.mkdir(exist_ok=True, parents=True)
    scopes = root / "scopes.json"
    scopes.write_text(json.dumps({"schema": "source-page-scopes-v1", "scopes": [
        {"host": HOST, "paths": ["/catalog/"], "seeds": [LANDING], "family": "institutional-guide"}]}))
    return catalog.Producer(root / "catalog", directory or root / "feeds", data_kind=KIND,
                            scopes=scopes, routes={HOST: route or ROUTE}, **kwargs)


def _landing(filename, raw):
    return _landing_page({filename: raw})


def _landing_page(originals):
    files = []
    for filename, raw in originals.items():
        entry = {"@type": "DataDownload", "contentUrl": f"https://{HOST}/files/{filename}"}
        if raw is not None:
            entry["contentSize"] = len(raw)
        files.append(entry)
    body = {"@context": "https://schema.org", "@type": "Dataset", "name": "Internet directory collection",
            "temporalCoverage": "1998/2000", "distribution": files[0] if len(files) == 1 else files}
    return ("<html><script type='application/ld+json'>" + json.dumps(body) + "</script></html>").encode()


def example_catalog(root, *, directory=None, route=None, filename="source.txt", raw=None):
    """Return a Pages producer after robots, discovery and one immutable release.

    The discovered original is https://library.example.org/files/<filename>.
    Supplying bytes declares only contentSize, never a digest or a cached input.
    """
    producer = _producer(root, directory=directory, route=route)
    responses = {
        f"https://{HOST}/robots.txt": (200, {"content-type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
        LANDING: (200, {"content-type": "text/html"}, _landing(filename, raw)),
    }
    for _ in range(2):
        result = producer.tick(lambda url, *, headers=None: responses.pop(url), lane="pages")
    assert not responses and result["feed"], result
    return producer


def _lines(producer):
    return [json.loads(s) for file in sorted(producer.directory.glob("*.jsonl"))
            for s in file.read_bytes().splitlines()]


def test_pages_descriptor_bound_to_native_witness(tmp_path):
    producer = example_catalog(tmp_path)
    row, = _lines(producer)
    source = row["source"]
    assert {key: row[key] for key in ROUTE} == ROUTE
    assert row["transport"] == "https"
    assert source["source_url"] == f"https://{HOST}/files/source.txt"
    assert source["lineage"]["producer"] == "catalog"
    assert source["lineage"]["action"] == "consume"
    assert "input" not in source and source["expected_bytes"] is None and not source["checksums"]
    assert source["format"] == "text"
    with producer.snapshot() as db:
        decision = catalog.verify(source, db)
        assert decision["task"]["metadata_witness"]["source_url"] == LANDING
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_jobs'").fetchone()
        with pytest.raises(ValueError):
            catalog.verify({**source, "format": "html"}, db)
        with pytest.raises(ValueError):
            catalog.verify({**source, "lineage": {**source["lineage"], "action": "inspect"}}, db)
    assert not producer.tick(lane="project")["feed"]



def _catalog(root, **options):
    path = root / "seeds.json"
    path.write_text(json.dumps({"schema": "source-frontier-v1", "research_assets": False, "seeds": [
        {"provider": "ia", "family": "directories", "key": "Internet directories"}]}))
    return catalog.Producer(root / "catalog", root / "feeds", data_kind=KIND, seeds=path, providers=["ia"],
                            detail_providers=["ia"], routes={"archive.org": {**ROUTE, "provider": "ia"}}, **options)


def _wait(url, *, headers=None):
    raise catalog.NotReady(12)


def test_catalog_native_search_pagination_detail_and_cooldown(tmp_path):
    from creeperman.source_frontier import ROWS, digest, spec
    producer = _catalog(tmp_path)
    with pytest.raises(catalog.NotReady) as waiting:
        producer.tick(_wait)
    assert waiting.value.retry_after_s == 12
    with producer.snapshot() as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    requests = []

    def fetch(url, *, headers=None):
        requests.append(url)
        if len(requests) == 1:
            assert "/advancedsearch.php" in url
            data = {"response": {"docs": [{"identifier": f"fixture-{i}", "title": "Internet directory 1997"}
                                         for i in range(ROWS)]}}
        elif "/metadata/" in url:
            data = {"metadata": {"identifier": url.rsplit("/", 1)[1], "title": "Internet directory 1997",
                                 "temporalCoverage": "1998/2000"},
                    "files": [{"name": "links.txt", "source": "original", "size": "42", "format": "Text"}]}
        else:
            assert "page=2" in url
            data = {"response": {"docs": []}}
        return 200, {}, json.dumps(data).encode()

    assert not producer.tick(fetch)["feed"] and len(requests) == 1
    with producer.snapshot() as db:
        next_id = digest(spec("ia", "search", "Internet directories", 2))
        assert db.execute("SELECT 1 FROM tasks WHERE id=? AND state='queued'", (next_id,)).fetchone()
    # Restart while a continuation and the discovered item details coexist.
    producer = _catalog(tmp_path)
    for step in (2, 3):
        release = producer.tick(fetch)
        assert len(requests) == step
        if release["feed"]:
            break
    assert release["counts"] == {"consume": 1}
    row, = _lines(producer)
    assert row["source"]["expected_bytes"] == 42 and not row["source"]["checksums"]
    with producer.snapshot() as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == len(requests)
        assert catalog.verify(row["source"], db)["task"]["record_id"] in requests[-1]
    throttled = producer.tick(lambda *a, **kw: (429, {"retry-after": "300"}, b""))
    assert throttled["work"]["attempted"] == 1
    assert producer.tick(lambda *a, **kw: pytest.fail("cooldown bypassed"))["work"]["attempted"] == 0
    with producer.snapshot() as db:
        assert db.execute("SELECT 1 FROM attempts WHERE http_status=429").fetchone()
        assert db.execute("SELECT 1 FROM cooldown WHERE provider='ia'").fetchone()


def test_pages_unspent_robot_and_page_starts_requeue_without_false_receipts(tmp_path):
    producer = _producer(tmp_path)
    for expected in (0, 1):
        with pytest.raises(catalog.NotReady):
            producer.tick(_wait, lane="pages")
        with producer.snapshot() as db:
            assert db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == expected
            assert db.execute("SELECT state FROM page_tasks WHERE url=?", (LANDING,)).fetchone()[0] == "queued"
        if not expected:
            producer.tick(lambda u, **kw: (200, {}, b"User-agent: *\nAllow: /\n"), lane="pages")

    def failure(url, **kw):
        assert url == LANDING
        raise OSError("connection lost")

    producer.tick(failure, lane="pages")
    with producer.snapshot() as db:
        assert [tuple(r) for r in db.execute("SELECT kind,status FROM page_requests ORDER BY id")] == [
            ("robots", "received"), ("page", "transport_error")]


def test_project_external_ledger_preserves_parser_actions_and_rejections(tmp_path):
    from contextlib import closing

    from test_source_historical_operations import manifest
    from test_source_intake import import_files

    from creeperman import source_research_assets
    from creeperman.source_frontier import Frontier

    producer = _producer(tmp_path, page=2)
    retired = f"https://{HOST}/files/completed.txt"
    with closing(Frontier(tmp_path / "trusted.sqlite")) as f:
        source_research_assets.install(f, manifest(url=retired, disposition="reuse_completed_operation"))
        import_files(f, *({"url": f"https://{HOST}/files/archive.{ext}", "description": "Historical web archive"}
                          for ext in ("txt", "csv", "tsv", "json", "cdx", "cdxj", "warc")),
                     {"url": f"https://{HOST}/files/no-history.cdx"},
                     {"url": f"https://{HOST}/files/edition.html", "format": "html", "source_role": "original",
                      "temporalCoverage": "1996/1999"},
                     {"url": retired, "temporalCoverage": "1996/1999", "source_role": "original", "format": "text"},
                     coverage=None)
        before = f.db.total_changes
        releases = [producer.project(f.db)]
        while releases[-1]["more"]:
            releases.append(producer.project(f.db))
        assert f.db.total_changes == before
        assert all(len(r["decisions"]) <= 2 for r in releases)
        assert all(a["through"] == b["after"] for a, b in itertools.pairwise(releases))
        decisions = [line for r in releases for line in r["decisions"]]
        assert any(d["action"] == "reuse_completed_operation" for d in decisions)
        assert {d["reason"] for d in decisions} >= {"target_coverage_unknown", "unsupported_native_format"}
        actions = {}
        for row in _lines(producer):
            source = row["source"]
            decision = catalog.verify(source, f.db)
            actions[source["source_url"].rsplit(".", 1)[-1]] = (source["format"], decision["action"])
            if decision["action"] == "inspect":
                assert not decision["target_years"] and decision["historical_prior"]
        assert actions == {"txt": ("text", "inspect"), "csv": ("text", "inspect"), "tsv": ("text", "inspect"),
                           "json": ("json-metadata", "inspect"), "cdx": ("cdx", "inspect"),
                           "cdxj": ("cdxj", "inspect"), "html": ("html", "consume")}
        assert not producer.project(f.db)["decisions"]


@pytest.mark.parametrize("after_seal", [False, True])
def test_publish_crash_replays_before_another_request_or_cursor(tmp_path, monkeypatch, after_seal):
    producer = _producer(tmp_path)
    producer.tick(lambda u, **kw: (200, {}, b"User-agent: *\nAllow: /\n"), lane="pages")
    seal = catalog.supply.seal

    def fail(*args, **kwargs):
        if after_seal:
            seal(*args, **kwargs)
        raise OSError("power interruption")

    with monkeypatch.context() as patch:
        patch.setattr(catalog.supply, "seal", fail)
        with pytest.raises(OSError, match="power interruption"):
            producer.tick(lambda u, **kw: (200, {"content-type": "text/html"}, _landing("guide.txt", None)),
                          lane="pages")
    assert not producer.cursor.exists() and producer.pending.exists()
    assert bool(list(producer.directory.glob("*.receipt.json"))) is after_seal
    producer = _producer(tmp_path)
    recovered = producer.tick(lambda *a, **kw: pytest.fail("unpublished change skipped"), lane="pages")
    assert recovered["feed"] and producer.cursor.exists() and not producer.pending.exists()
    assert len(_lines(producer)) == 1
    assert not producer.tick(lane="project")["feed"]
    assert len(list(producer.directory.glob("*.receipt.json"))) == 1


def test_changed_scope_kind_and_route_recheck_the_current_witness_set(tmp_path):
    from contextlib import closing

    from test_source_intake import import_files

    from creeperman.source_frontier import Frontier

    with closing(Frontier(tmp_path / "trusted.sqlite")) as f:
        with f.db:
            f.policy.bind_competition_data_kind(KIND)
        url = f"https://{HOST}/files/edition.cdx"
        import_files(f, {"url": url})
        with pytest.raises(ValueError, match="kind mismatch"):
            catalog.Producer(tmp_path / "wrong", tmp_path / "other-feed", data_kind="recorded",
                             routes={HOST: ROUTE}).project(f.db)
        missing = catalog.Producer(tmp_path / "catalog", tmp_path / "feeds", data_kind=KIND, routes={})
        assert missing.project(f.db)["decisions"][0]["reason"] == "source_route_required"
        producer = _producer(tmp_path)
        assert producer.project(f.db)["reset_reason"] == "binding_changed"
        row, = _lines(producer)
        assert catalog.verify(row["source"], f.db)["allowed"]
        import_files(f, {"url": url, "temporalCoverage": "2013/2018"})
        with pytest.raises(ValueError, match="not admitted"):
            catalog.verify(row["source"], f.db)
        assert not producer.project(f.db)["feed"]
        cursor = json.loads(producer.cursor.read_bytes())
        producer.cursor.write_text(json.dumps({**cursor, "after": 100000}))
        assert producer.project(f.db)["reset_reason"] == "sequence_rewind"
    with closing(Frontier(tmp_path / "second.sqlite")) as other:
        import_files(other, {"url": url})
        assert producer.project(other.db)["reset_reason"] == "generation_changed"


def test_local_filters_skip_body_reads_but_rebinding_checks_every_publishable_source(tmp_path):
    from contextlib import closing
    from creeperman.source_frontier import Frontier
    from test_source_intake import import_files

    producer = _producer(tmp_path)
    other = "elsewhere.example.org"
    with closing(Frontier(producer.path)) as frontier:
        unsupported = import_files(frontier, {"url": f"https://{HOST}/files/archive.warc.gz"})
        unrouted = import_files(frontier, {"url": f"https://{other}/files/archive.cdx"})
        valid = import_files(frontier, {"url": f"https://{HOST}/files/guide.cdx"})
        reads = []

        def trace(sql):
            if sql.startswith("SELECT rowid FROM bodies WHERE sha="):
                reads.append(sql)

        frontier.db.set_trace_callback(trace)
        first = producer.project(frontier.db)
        assert first["counts"] == {"consume": 1, "defer": 2}
        assert len(reads) == 1 and valid in reads[0]
        with frontier.db:
            frontier.db.execute("UPDATE bodies SET bytes=? WHERE sha=?", (b"damaged", unrouted))
        rebound = catalog.Producer(producer.state, producer.directory, data_kind=KIND,
                                  routes={HOST: ROUTE, other: ROUTE}, formats=["warc", "cdx"])
        reads.clear()
        second = rebound.project(frontier.db)
        assert second["reset_reason"] == "binding_changed"
        assert second["counts"] == {"consume": 2, "defer": 1}
        assert any(d["reason"] == "retained metadata digest mismatch" for d in second["decisions"])
        assert len(reads) == 3 and all(any(key in sql for sql in reads) for key in (unsupported, unrouted, valid))


def test_repository_research_operations_restore_without_network(tmp_path):
    config = Path(__file__).resolve().parents[1] / "config"
    producer = catalog.Producer(tmp_path / "owner", tmp_path / "feeds", data_kind="recorded", routes={},
                                seeds=config / "source_frontier_seeds.json", scopes=config / "source_page_scopes.json",
                                providers=["ia"])
    assert not producer.tick(lane="catalog")["feed"]
    assert not producer.tick(lane="pages")["feed"]
    assets = json.loads((config / "historical_source_assets.json").read_bytes())["assets"]
    with producer.snapshot() as db:
        assert {r[0] for r in db.execute("SELECT id FROM source_research_assets WHERE active")} == {
            a["id"] for a in assets}
        assert sorted(r[0] for r in db.execute("SELECT status FROM source_research_operations WHERE active")) == (
            sorted(op.get("status", "research_only") for a in assets for op in a["operations"]))
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM page_requests").fetchone()[0] == 0
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_jobs'").fetchone()


def test_verified_source_links_are_incremental_and_do_not_inherit_dates(tmp_path):
    from test_source_link_handoff import item

    from creeperman.locking import CollectorBusy

    producer = _producer(tmp_path)
    entry = item(tmp_path, b"Contact https://example.org/contact\n"
                 b"1997 web archive index https://library.example.org/files/captures.cdxj\n")
    sha = entry["manifest"]["input"]["sha256"]
    entry["raw_cache"]["path"] = "d140://" + entry["worker"] + "/sha256/" + sha
    entry["data_kind"] = KIND
    with pytest.raises(ValueError, match="verification receipt"):
        producer.handoff({**entry, "raw_cache": {**entry["raw_cache"], "retained": True}})
    progress = producer.handoff(entry, max_records=1)
    assert not progress["complete"]
    with pytest.raises(CollectorBusy):
        _producer(tmp_path).handoff(entry)
    producer.close()
    # Interrupted scan restarts hash verification; publishing resumes from its durable cursor.
    for _ in range(16):
        completed = producer.handoff(entry, max_records=1)
        if completed["complete"]:
            break
    assert completed["complete"] and completed["new_candidates"] == 1
    assert producer.handoff(entry) == completed
    release = producer.tick(lane="project")
    assert not release["feed"] and release["decisions"][0]["reason"] == "target_coverage_unknown"
    with producer.snapshot() as db:
        saved = json.loads(db.execute("SELECT original_location FROM source_parsed_link_sources").fetchone()[0])
        assert saved == {**entry["raw_cache"], "retained": False, "storage": "verified_remote_receipt"}
        assert not db.execute("SELECT 1 FROM bodies WHERE sha=?", (sha,)).fetchone()



def _admitted(producer, source):
    from creeperman.d140 import protocol
    with producer.snapshot() as db:
        return protocol.admitted(source, source_db=db, provider=ROUTE["provider"], contract=ROUTE["contract"],
                                 transport="https", data_kind=producer.kind)


def test_native_protocol_preserves_unknown_version_and_rechecks_retained_body(tmp_path):
    import sqlite3
    from contextlib import closing

    producer = example_catalog(tmp_path)
    row, = _lines(producer)
    source = row["source"]
    task = _admitted(producer, source)
    assert task["object_identity"] == source["acquisition_key"]
    assert task["input"] == {"bytes": None, "sha256": None}
    assert task["lineage"]["source_sha256"] == source["metadata_witness"]["source_sha256"]
    unchanged = producer.directory.stat().st_mtime_ns
    assert not producer.tick(lane="project")["decisions"]
    assert producer.directory.stat().st_mtime_ns == unchanged
    with closing(sqlite3.connect(producer.path)) as db, db:
        db.execute("UPDATE bodies SET bytes=? WHERE sha=?", (b"substituted metadata", task["lineage"]["source_sha256"]))
    with pytest.raises(ValueError, match="digest mismatch"):
        _admitted(producer, source)


def test_feedback_is_receipt_scoped_cost_deduplicated_and_never_settles(tmp_path):
    producer = example_catalog(tmp_path)
    row, = _lines(producer)
    task = _admitted(producer, row["source"])
    cost = {"event_id": "worker-attempt-1", "stage": "worker", "requests": 2, "received_bytes": 43,
            "elapsed_seconds": 0.05}
    args = {"batch_id": "1" * 64, "receipt_id": "receipt1", "version": "2" * 64,
            "facts": {"source_located": True, "core_year_content": None}, "costs": [cost]}
    result = producer.feedback(task, **args)
    assert result["outcomes"] == result["costs"] == 1
    assert producer.feedback(task, **args) == {**result, "outcomes": 0, "costs": 0}
    # The second packet can establish evidence but must not duplicate the physical GETs.
    args.update(batch_id="3" * 64, receipt_id="receipt2", facts={"source_located": True, "evidence_bearing": True})
    assert producer.feedback(task, **args) == {**result, "outcomes": 1, "costs": 0}
    with pytest.raises(ValueError, match="cost receipt changed"):
        producer.feedback(task, **{**args, "batch_id": "4" * 64, "costs": [{**cost, "requests": 3}]})
    with pytest.raises(ValueError, match="witness mismatch"):
        producer.feedback({**task, "lineage": {**task["lineage"], "source_sha256": "0" * 64}}, **args)
    with pytest.raises(ValueError, match="positives"):
        producer.feedback(task, **{**args, "facts": {"evidence_bearing": False}})
    with producer.snapshot() as db:
        assert db.execute("""SELECT count(*) FROM discovery_source_outcomes
                              WHERE event_id LIKE 'd140:outcome:%'""").fetchone()[0] == 2
        assert tuple(db.execute("""SELECT count(*),sum(requests),sum(received_bytes),sum(active_seconds)
                                   FROM discovery_cost_events WHERE event_id LIKE 'd140:cost:%'""").fetchone()) == (
            1, 2, 43, None)
        assert dict(db.execute("SELECT target,label FROM discovery_source_labels WHERE subject=?",
                               (result["node"],))) == {"source_located": 1, "evidence_bearing": 1}
        assert db.execute("SELECT count(*) FROM discovery_batches").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
