"""Audited live-feedback behavior using synthetic data, never a network probe."""
import importlib.util
import hashlib
import json
import multiprocessing
import tracemalloc
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
from pathlib import Path

import pytest

from creeperman.core import audit_binding, canonical, jsonl, sha
from creeperman import catalog_relevance
from creeperman.discovery_policy import DEFAULT, validate_policy
from creeperman.settle import settle
from creeperman.source_frontier import Frontier, SCHEMA, resource, spec
from creeperman.source_pages import PageFrontier


_spec = importlib.util.spec_from_file_location(
    "policy_fixture", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fixture)
BASE = "https://library.example.org/catalog/"
COST = {"requests": 2, "bytes": 1200, "wall_millis": 100}


def configure_catalog(frontier, *tasks):
    """Authorize concrete metadata lookups without changing their ranking data."""
    catalog_relevance.register_seeds(frontier.db, {"schema": SCHEMA, "seeds": list(tasks)})


@pytest.fixture
def authority(tmp_path):
    base, audit, model, _ = fixture.make(tmp_path / "fixture")
    return base, audit, model


def reviewed(tmp_path, authority, label, keys):
    """Use the real settle implementation, including source-byte verification."""
    base, audit, model = authority
    root = tmp_path / label
    root.mkdir()
    raw = root / "original.txt"
    raw.write_text("SYNTHETIC reviewed historical directory fixture " + label)
    ledger = root / "decisions.jsonl"
    ledger.write_bytes(b"".join(canonical({
        "hostname": h, "year": year, "authority": audit_binding(audit, model)[0]["id"],
        "rule_version": "fixture-rule-v1", "validation_status": "verified_web_year",
        "reviewer": "synthetic-reviewer", "reason": "fixture only, not competition evidence",
        "evidence_id": label + ":" + h + ":" + str(year),
        "evidence_type": "historical_directory", "record_locator": "line:1",
        "date_semantics": "explicit synthetic issue year", "source_sha256": sha(raw),
        "source_path": raw.name,
    }) for h, year in keys))
    out = root / "settled"
    prior = root / "prior.jsonl"
    prior.write_bytes(b"")
    settle(base, audit, model, ledger, out, rule_version="fixture-rule-v1", reviewed=prior)
    return out


def bind_prior(f, tmp_path, authority, keys=()):
    return f.policy.import_settlement(reviewed(tmp_path, authority, "prior", keys),
                                     authority[2], prior=True)


def artifact(f, label, parent=None):
    return f.policy.register("artifact:" + label, kind="artifact", family="fixture-corpus",
                             url=BASE + label + ".iso", year=1999,
                             operator="fixture-directory-v1", parent=parent, state="unreviewed")


def import_complete(f, directory, model, node_id, scope_id):
    return f.policy.import_settlement(directory, model, node_id=node_id, complete=True,
                                     scope_id=scope_id, cost=COST)


def _parallel_import(database, directory, model, node, scope, barrier, results):
    with closing(Frontier(database)) as frontier:
        barrier.wait(timeout=20)
        results.put(import_complete(frontier, directory, model, node, scope))


@pytest.mark.parametrize("same_receipt", [False, True])
def test_concurrent_settlement_is_atomic_and_metrics_follow_unique_awards(tmp_path, authority, same_receipt):
    from creeperman import pipeline_metrics
    database = tmp_path / "concurrent.sqlite"
    with closing(Frontier(database)) as frontier:
        bind_prior(frontier, tmp_path, authority)
        with frontier.db:
            first_node = artifact(frontier, "first")
            second_node = artifact(frontier, "second")
    first = reviewed(tmp_path, authority, "first", [("new.com", 1999), ("www.new.com", 1999)])
    second = first if same_receipt else reviewed(tmp_path, authority, "second", [("new.com", 1999), ("new.com", 2000)])
    context = multiprocessing.get_context("spawn")
    barrier, results = context.Barrier(2), context.Queue()
    jobs = [(first, first_node, "first:all"),
            (second, first_node if same_receipt else second_node, "first:all" if same_receipt else "second:all")]
    processes = [context.Process(target=_parallel_import,
        args=(database, directory, authority[2], node, scope, barrier, results))
        for directory, node, scope in jobs]
    try:
        for process in processes:
            process.start()
        replies = [results.get(timeout=30) for _ in processes]
        for process in processes:
            process.join(timeout=10)
            assert process.exitcode == 0
        if same_receipt:
            assert sorted(row["idempotent"] for row in replies) == [False, True]
        else:
            assert sum(row["new_count"] for row in replies) == 3
        with closing(Frontier(database)) as frontier:
            counters = pipeline_metrics.snapshot(frontier.db)["by_stage"]["settle"]["counters"]
            assert counters["net_host_years"] == (2 if same_receipt else 3)
            assert Decimal(counters["net_eed"]) == Decimal("0.6321") * counters["net_host_years"]
            assert counters["settlement_batches"] == (1 if same_receipt else 2)
        assert not list(tmp_path.glob(".settlement-stage-*"))
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
            process.join(timeout=10)
        results.close()


def test_yielding_source_is_once_per_artifact_and_cost_is_not_stage_timing(tmp_path, authority, monkeypatch):
    from creeperman import discovery_policy, pipeline_metrics
    with closing(Frontier(tmp_path / "metrics.sqlite")) as frontier:
        bind_prior(frontier, tmp_path, authority)
        with frontier.db:
            node = artifact(frontier, "multi-batch")
            # Legacy observed families may be URLs; metrics must not reject an
            # otherwise valid award or make a high-cardinality URL label.
            frontier.db.execute("UPDATE discovery_nodes SET family=? WHERE id=?", (BASE, node))
        outputs = [reviewed(tmp_path, authority, "scope" + str(year), [("new.com", year)]) for year in (1999, 2000)]
        clock = iter([100.0, 102.5, 200.0, 204.5])
        monkeypatch.setattr(discovery_policy.time, "monotonic", lambda: next(clock))
        for year, output in zip((1999, 2000), outputs):
            import_complete(frontier, output, authority[2], node, str(year))
        metrics = pipeline_metrics.snapshot(frontier.db)
        stage = metrics["by_stage"]["settle"]
        assert stage["counters"]["yielding_batches"] == 2
        assert stage["counters"]["yielding_sources"] == 1
        assert stage["active_denominators"]["net_eed"] == 7.0
        assert {row["family"] for row in metrics["series"] if not row["historical"]} == {"unclassified"}


def init_pages(f, seeds):
    p = PageFrontier(f)
    p.init({"schema": "source-page-scopes-v1", "scopes": [{
        "host": "library.example.org", "paths": ["/catalog"], "family": "fixture-corpus",
        "seeds": [BASE + name for name in seeds],
    }]})
    return p


def test_real_catalog_choose_loads_persistent_policy_and_respects_closed_tasks(tmp_path):
    cfg = {**deepcopy(DEFAULT), "order_by": [{"field": "year", "direction": "asc"}]}
    db = tmp_path / "crawl.sqlite"
    with closing(Frontier(db, policy=cfg)) as f, f.db:
        configure_catalog(f, spec("ia", "detail", "fixture-2001"), spec("ia", "detail", "fixture-1996"))
        late = f.enqueue(spec("ia", "detail", "fixture-2001"), "corpus", 0, 100, "seed", "citation")
        early = f.enqueue(spec("ia", "detail", "fixture-1996"), "corpus", 0, 1, "seed", "citation")
        assert f.choose(["ia"], 2)["id"] == early
        f.db.execute("UPDATE tasks SET state='parsed' WHERE id=?", (early,))
        # Re-enqueue is not an implicit retry of a consumed operation.
        f.enqueue(spec("ia", "detail", "fixture-1996"), "corpus", 0, 500, "seed", "same citation")
    with closing(Frontier(db)) as f, f.db:
        assert f.policy.enabled and f.choose(["ia"], 2)["id"] == late
        f.db.execute("INSERT INTO cooldown VALUES('ia',253402300799)")
        assert f.choose(["ia"], 2) is None
        assert f.policy.summary()["reviewed_batches"] == 0


def test_successful_descendant_changes_next_live_page_fetch(tmp_path, authority):
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=DEFAULT)) as f:
        pages = init_pages(f, ["seed"])
        raw = (b'<a href="a-other1999">Web archive neutral catalog</a><p>' + b"separator " * 70
               + b'</p><a href="training1999">Web archive vernacular mirror corpus</a>'
                 b'<a href="z-next1999">Web archive vernacular mirror corpus</a>')
        with f.db:
            f.import_document_bytes(raw, "html", BASE + "seed", "fixture-corpus")
        assert pages.reuse_local(max_depth=0)["reused_local_this_run"] == 1
        with f.db:
            f.import_document_bytes(b'<a href="result.iso">historical original</a>', "html",
                                    BASE + "training1999", "fixture-corpus")
        assert pages.reuse_local(max_depth=1)["reused_local_this_run"] == 1
        record = f.db.execute("SELECT id FROM resources WHERE json_extract(body,'$.url')=?",
                              (BASE + "result.iso",)).fetchone()
        assert record is not None
        bind_prior(f, tmp_path, authority)
        delta = reviewed(tmp_path, authority, "positive", [("new.com", 1999)])
        result = import_complete(f, delta, authority[2], "artifact:" + record[0], "result-sha:all:v1")
        assert Decimal(result["net_eed"]) == Decimal("0.6321")
        trained = {r[0] for r in f.db.execute("SELECT node_id FROM discovery_training")}
        assert "page:" + BASE + "training1999" in trained
        assert "page:" + BASE + "seed" in trained
        context = f.db.execute("SELECT context FROM discovery_nodes WHERE id=?",
                               ("page:" + BASE + "z-next1999",)).fetchone()[0]
        assert "vernacular" in context
        with f.db:
            f.db.execute("INSERT INTO robots_cache VALUES('library.example.org',NULL,404,253402300799)")
        called = []
        def fetch(url):
            called.append(url)
            return 200, {"content-type": "text/html"}, b"fixture page"
        report = pages.run(1, 3, 2, 3, "fixture-agent", fetch, lambda _: None)
        assert called == [BASE + "z-next1999"]
        assert report["attempted_this_run"] == 1
        # Fetching another HTML page is not another qualified outcome.
        assert report["discovery_policy"]["reviewed_batches"] == 1
        assert f.db.execute("SELECT mode FROM discovery_choices ORDER BY seq DESC LIMIT 1").fetchone()[0] == "exploit"


def test_unique_eed_subtracts_cumulative_prior_and_preserves_host_year(tmp_path, authority):
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=DEFAULT)) as f:
        first, second = artifact(f, "first"), artifact(f, "second")
        bind_prior(f, tmp_path, authority, [("new.com", 1999)])
        keys = [("new.com", 1999), ("www.new.com", 1999), ("new.com", 2000), ("same.org", 1999)]
        delta = reviewed(tmp_path, authority, "first-batch", keys)
        result = import_complete(f, delta, authority[2], first, "first:all:v1")
        assert result["qualified_count"] == 3  # same.org was already in frozen B.
        assert result["new_count"] == 2
        assert Decimal(result["net_eed"]) == Decimal("1.2642")
        repeated = import_complete(f, delta, authority[2], first, "first:all:v1")
        assert repeated["idempotent"] and repeated["batch_id"] == repeated["id"]
        again = import_complete(f, delta, authority[2], second, "second:all:v1")
        assert again["new_count"] == 0 and Decimal(again["net_eed"]) == 0
        assert f.policy.summary()["net_eed"] == "1.2642"
        assert {tuple(r) for r in f.db.execute("SELECT hostname,year FROM discovery_seen")} == {
            ("new.com", 1999), ("new.com", 2000), ("www.new.com", 1999)}
        newer = reviewed(tmp_path, authority, "late-prior", [("late.com", 2000)])
        with pytest.raises(ValueError, match="entire cumulative prior"):
            f.policy.import_settlement(newer, authority[2], prior=True)


def test_full_zero_requires_explicit_completion_and_empty_scopes_are_distinct(tmp_path, authority):
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=DEFAULT)) as f:
        node = artifact(f, "empty")
        empty = reviewed(tmp_path, authority, "empty-batch", [])
        with pytest.raises(ValueError, match="prior settlement"):
            import_complete(f, empty, authority[2], node, "empty:all:v1")
        bind_prior(f, tmp_path, authority)
        with pytest.raises(ValueError, match="completed bounded"):
            f.policy.import_settlement(empty, authority[2], node_id=node, cost=COST)
        assert f.policy.summary()["trained_path_nodes"] == 0
        first = import_complete(f, empty, authority[2], node, "empty:all:v1")
        other = artifact(f, "other-empty")
        second = import_complete(f, empty, authority[2], other, "other-empty:all:v1")
        assert first["batch_id"] != second["batch_id"]
        assert {r[0] for r in f.db.execute("SELECT label FROM discovery_training")} == {0}
        assert f.policy.summary()["reviewed_batches"] == 2


def test_http_failure_and_parsed_catalog_do_not_train_negative_outcomes(tmp_path):
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=DEFAULT)) as f, f.db:
        configure_catalog(f, spec("ia", "detail", "fixture"), spec("datacite", "search", "historic corpus"))
        f.enqueue(spec("ia", "detail", "fixture"), "first", 0, 20, "seed", "observed")
        f.enqueue(spec("datacite", "search", "historic corpus"), "second", 0, 10, "seed", "observed")
        def fetch(url):
            if "archive.org" in url:
                return 429, {"retry-after": "600"}, b"rate limited"
            return 200, {}, b'{"data":[]}'
        report = f.run(providers=["ia", "datacite"], limit=2, interval=3, fetch=fetch, sleeper=lambda _: None)
        assert report["task_states"] == {"http_error": 1, "parsed": 1}
        assert report["discovery_policy"]["reviewed_batches"] == 0
        assert report["discovery_policy"]["trained_path_nodes"] == 0


def test_exploration_uses_source_year_operator_and_local_reuse_is_policy_ranked(tmp_path):
    cfg = {**deepcopy(DEFAULT), "explore_every": 2}
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=cfg)) as f, f.db:
        configure_catalog(f, spec("ia", "detail", "popular-1999"), spec("ia", "detail", "unexplored-1999"))
        a = f.enqueue(spec("ia", "detail", "popular-1999"), "popular", 0, 90, "seed", "observed")
        b = f.enqueue(spec("ia", "detail", "unexplored-1999"), "other", 0, 1, "seed", "observed")
        assert f.choose(["ia"], 0)["id"] == a
        assert f.choose(["ia"], 0)["id"] == b
        assert [r[0] for r in f.db.execute("SELECT mode FROM discovery_choices ORDER BY seq")] == ["exploit", "explore"]
    early = {**deepcopy(DEFAULT), "order_by": [{"field": "year", "direction": "asc"}]}
    with closing(Frontier(tmp_path / "local.sqlite", policy=early)) as f:
        pages = init_pages(f, ["issue2001", "issue1996"])
        with f.db:
            for name in ("issue2001", "issue1996"):
                f.import_document_bytes(b"already local", "html", BASE + name, "fixture-corpus")
        result = pages.reuse_local(max_local_pages=1)
        assert result["reused_local_this_run"] == 1 and result["attempted_this_run"] == 0
        assert f.db.execute("SELECT url FROM page_tasks WHERE state='reused_local'").fetchone()[0] == BASE + "issue1996"


def test_tampered_settlement_rejected_before_reward_and_unobservable_policy_rejected(tmp_path, authority):
    with closing(Frontier(tmp_path / "crawl.sqlite", policy=DEFAULT)) as f:
        node = artifact(f, "original")
        bind_prior(f, tmp_path, authority)
        delta = reviewed(tmp_path, authority, "tamper", [("new.com", 1999)])
        (delta / "1999.txt").write_text("invented.com\n")
        with pytest.raises(ValueError, match="hash mismatch"):
            import_complete(f, delta, authority[2], node, "original:all:v1")
        assert f.policy.summary()["reviewed_batches"] == 0
    cfg = {**deepcopy(DEFAULT), "order_by": [{"field": "request_bound", "direction": "asc"}]}
    with pytest.raises(ValueError, match="unobservable"):
        validate_policy(cfg)


def bulk_reviewed(tmp_path, authority, label, count, *, padding=0):
    """Make a real settle receipt from streamed, explicitly synthetic decisions."""
    base, audit, model = authority
    root = tmp_path / label
    root.mkdir()
    raw = root / "original.txt"
    raw.write_text("SYNTHETIC staging fixture; never production evidence")
    binding = audit_binding(audit, model)[0]
    ledger = root / "decisions.jsonl"
    source_sha = sha(raw)
    with ledger.open("wb") as stream:
        for n in range(count):
            stream.write(canonical({
                "hostname": f"host{n:06}.com", "year": 1999, "authority": binding["id"],
                "rule_version": "fixture-rule-v1", "validation_status": "verified_web_year",
                "reviewer": "synthetic-reviewer", "reason": "isolated storage fixture, no competition claim",
                "evidence_id": f"fixture:{n}", "evidence_type": "historical_directory",
                "record_locator": f"fixture:{n}", "date_semantics": "synthetic issue year",
                "source_sha256": source_sha, "source_path": raw.name,
                "synthetic_padding": "x" * padding,
            }))
    prior = root / "prior.jsonl"
    prior.write_bytes(b"")
    out = root / "settled"
    settle(base, audit, model, ledger, out, rule_version="fixture-rule-v1", reviewed=prior)
    return out


def assert_stage_detached(frontier, root):
    assert not any(row[1].startswith("settlement_stage_") for row in frontier.db.execute("PRAGMA database_list"))
    assert not list(root.glob(".settlement-stage-*"))


def test_disk_stage_preserves_legacy_batch_and_record_digests_with_duplicate_witnesses(tmp_path, authority):
    from creeperman.discovery_policy import fingerprint
    with closing(Frontier(tmp_path / "digest.sqlite")) as frontier:
        bind_prior(frontier, tmp_path, authority)
        delta = reviewed(tmp_path, authority, "duplicates", [("new.com", 1999), ("other.net", 2000)])
        path = delta / "reviewed_decisions.jsonl"
        first = json.loads(path.read_text(encoding="utf-8").splitlines()[0])
        # A repeated identity replaces its record without changing insertion
        # position. A different evidence id remains independently retained.
        replacements = [{**first, "reason": "last retained version — fixture only"},
                        {**first, "evidence_id": "évidence:last", "reason": "independent fixture witness"}]
        with path.open("ab") as stream:
            stream.write(b"\n")
            for row in replacements:
                stream.write(canonical(row))
        old_records = {}
        # The original importer used core.jsonl's explicit UTF-8 decoder.
        # Locale-default reads (e.g. Windows cp1252) would corrupt this oracle's
        # Unicode evidence ids and reasons before computing its expected hash.
        for _, row in jsonl(path):
            old_records[row["hostname"], row["year"], row["evidence_id"]] = row
        record_hash = hashlib.sha256()
        for key in sorted(old_records):
            record_hash.update(canonical(old_records[key]))
        node = artifact(frontier, "legacy-digest")
        assert frontier.db.in_transaction  # Preserve the existing caller contract.
        expected = fingerprint({"report": sha(delta / "report.json"), "reviewed": sha(path),
                                "node_id": node, "scope_id": "all", "prior": False})
        result = import_complete(frontier, delta, authority[2], node, "all")
        assert result["batch_id"] == expected and result["new_count"] == 2
        retained = frontier.db.execute("SELECT * FROM discovery_batch_receipts WHERE batch_id=?", (expected,)).fetchone()
        assert retained["records_sha256"] == record_hash.hexdigest()
        assert retained["reviewed_sha256"] == sha(path)
        assert retained["report"] == (delta / "report.json").read_text(encoding="utf-8")
        actual = [json.loads(row[0]) for row in frontier.db.execute(
            "SELECT record FROM discovery_reviewed_records WHERE batch_id=? ORDER BY rowid", (expected,))]
        assert actual == list(old_records.values())
        assert not frontier.db.in_transaction
        assert import_complete(frontier, delta, authority[2], node, "all")["idempotent"]
        assert_stage_detached(frontier, tmp_path)


def test_large_settlement_stages_bounded_batches_without_source_reads_under_writer(tmp_path, authority, monkeypatch):
    from creeperman import settlement_stage
    count = 12000
    delta = bulk_reviewed(tmp_path, authority, "large", count, padding=2048)
    result_path = delta / "reviewed_decisions.jsonl"
    with closing(Frontier(tmp_path / "large.sqlite")) as frontier:
        bind_prior(frontier, tmp_path, authority)
        with frontier.db:
            node = artifact(frontier, "large")
        batches, statements = [], []
        flush = settlement_stage.SettlementStage._flush_records
        encode = settlement_stage.canonical
        path_open = Path.open
        source_paths = {delta / "report.json", result_path, authority[2],
                        *(delta / f"{year}.txt" for year in range(1996, 2002))}
        def flushed(self, rows):
            assert not frontier.db.in_transaction
            batches.append(len(rows))
            return flush(self, rows)
        def encoded(record):
            assert not frontier.db.in_transaction
            return encode(record)
        def opened(path, *args, **kwargs):
            if path in source_paths:
                assert not frontier.db.in_transaction, "source bytes reread under the ledger writer"
            return path_open(path, *args, **kwargs)
        monkeypatch.setattr(settlement_stage.SettlementStage, "_flush_records", flushed)
        monkeypatch.setattr(settlement_stage, "canonical", encoded)
        monkeypatch.setattr(Path, "open", opened)
        frontier.db.set_trace_callback(statements.append)
        tracemalloc.start()
        try:
            result = import_complete(frontier, delta, authority[2], node, "large:all")
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
            frontier.db.set_trace_callback(None)
        assert result["new_count"] == count
        assert Decimal(result["net_eed"]) == count * Decimal("0.6321")
        assert sum(batches) == count and max(batches) <= 4096 and len(batches) > 1
        # The fixture carries 24 MiB of padding alone. The former full-record
        # dictionaries exceeded this bound; staging retains only one batch.
        assert peak < result_path.stat().st_size * .75
        inserts = [sql for sql in statements if sql.startswith("INSERT OR IGNORE INTO discovery_reviewed_records")]
        assert len(inserts) == 1 and "SELECT" in inserts[0]
        assert_stage_detached(frontier, tmp_path)
        print(f"synthetic settlement: keys={count}, sidecar_bytes={result_path.stat().st_size}, python_peak_bytes={peak}")


def test_staging_failure_leaves_caller_transaction_and_ledger_untouched(tmp_path, authority, monkeypatch):
    from creeperman import settlement_stage
    delta = bulk_reviewed(tmp_path, authority, "partial", 5000)
    with closing(Frontier(tmp_path / "partial.sqlite")) as frontier:
        bind_prior(frontier, tmp_path, authority)
        node = artifact(frontier, "uncommitted-caller")
        assert frontier.db.in_transaction
        flush = settlement_stage.SettlementStage._flush_records
        calls = 0
        def interrupted(self, rows):
            nonlocal calls
            flush(self, rows)
            calls += 1
            if calls == 2:
                raise ValueError("interrupted staged input")
        monkeypatch.setattr(settlement_stage.SettlementStage, "_flush_records", interrupted)
        with pytest.raises(ValueError, match="interrupted staged input"):
            import_complete(frontier, delta, authority[2], node, "partial:all")
        assert frontier.db.in_transaction
        assert frontier.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 0
        assert_stage_detached(frontier, tmp_path)
        frontier.db.rollback()
        assert frontier.policy.resolve(node) is None
        monkeypatch.setattr(settlement_stage.SettlementStage, "_flush_records", flush)
        with frontier.db:
            node = artifact(frontier, "retried")
        assert import_complete(frontier, delta, authority[2], node, "partial:all")["new_count"] == 5000
        assert_stage_detached(frontier, tmp_path)


def test_merge_failure_rolls_back_awards_receipts_and_detaches_stage(tmp_path, authority, monkeypatch):
    from creeperman import pipeline_metrics
    with closing(Frontier(tmp_path / "merge.sqlite")) as frontier:
        bind_prior(frontier, tmp_path, authority)
        with frontier.db:
            node = artifact(frontier, "merge-failure")
        delta = reviewed(tmp_path, authority, "merge-delta", [("new.com", 1999)])
        retain = frontier.policy._retain_settlement
        def interrupted(*args):
            retain(*args)
            raise RuntimeError("interrupted after retained stage merge")
        monkeypatch.setattr(frontier.policy, "_retain_settlement", interrupted)
        with pytest.raises(RuntimeError, match="after retained stage merge"):
            import_complete(frontier, delta, authority[2], node, "merge:all")
        assert frontier.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 0
        assert frontier.db.execute("SELECT count(*) FROM discovery_reviewed_records").fetchone()[0] == 0
        assert not pipeline_metrics.snapshot(frontier.db)["live"]["counters"].get("net_host_years")
        assert_stage_detached(frontier, tmp_path)
        monkeypatch.setattr(frontier.policy, "_retain_settlement", retain)
        assert import_complete(frontier, delta, authority[2], node, "merge:all")["new_count"] == 1
        assert_stage_detached(frontier, tmp_path)
