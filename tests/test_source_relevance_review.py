"""Independent acquisition-boundary regressions using isolated local runtime."""
from contextlib import closing
import hashlib

import pytest

from creeperman import source_relevance, source_semantics, source_worker
from creeperman.source_frontier import Frontier
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_network import bind, make_gate, permit_rows
from test_source_relevance_queue import legacy_job
from test_source_worker_pipeline import TOKEN, args, serving


@pytest.mark.parametrize("description,years", [
    ("Web archive captures 1998–2000, uploaded in 2026.", [1998, 1999, 2000]),
    ("Internet directory edition 1998, scanned in 2026.", [1998]),
    ("CD-ROM edition 1998, saved in 2026.", [1998]),
    ("Web archive captures 1998–2000, publication year 2026.", [1998, 1999, 2000]),
    ("Web archive captures 1998–2000, updated in 2026.", [1998, 1999, 2000]),
    ("Uploaded in 2026, web archive captures from 1998–2000.", [1998, 1999, 2000]),
    ("Uploaded in 2026, original Internet directory edition 1998.", [1998]),
    ("Scanned in 2026, original 1998 edition of an Internet directory.", [1998]),
])
def test_later_carrier_dates_do_not_relabel_historical_capture_or_edition(description, years):
    task = _described_task(description)
    decision = source_relevance.evaluate(task)
    assert decision["allowed"] and decision["target_years"] == years
    modern, = [claim for claim in task["source_semantics"]["assertions"] if claim["start_year"] == 2026]
    assert modern["time_role"] not in source_semantics.TARGET_ROLES
    assert task["source_semantics"]["historical_year_verified"] is False


@pytest.mark.parametrize("description,reason", [
    ("Web archive captures 2026, uploaded in 1998.", "outside_target_years"),
    ("Uploaded in 1998, web archive captures 2026.", "outside_target_years"),
    ("Internet directory edition 2026, scanned in 1998.", "outside_target_years"),
    ("Web archive captures 1998, uploaded in 2026, and captured again in 2026.", "conflicting_target_scope"),
    ("Internet directory uploaded in 1998.", "target_coverage_unknown"),
    ("References Internet directory edition 1998, uploaded in 2026.", "target_coverage_unknown"),
])
def test_carrier_verbs_do_not_hide_real_outside_captures_or_promote_references(description, reason):
    decision = source_relevance.evaluate(_described_task(description))
    assert not decision["allowed"] and decision["reason"] == reason


def _described_task(description):
    url = "https://publisher.example.org/original.iso"
    return {"source_role": "original", "source_url": url,
        "source_semantics": source_semantics.describe({
            "kind": "file_descriptor", "identity": url, "url": url,
            "description": description, "metadata_locator": "synthetic-publisher:edition-scope",
        })}


@pytest.mark.parametrize("target", [
    "https://data.commoncrawl.org/crawl-data/CC-MAIN-2026/warc/part.warc.gz",
    "https://commoncrawl.s3.amazonaws.com/crawl-data/part.warc.gz",
    "https://s3.amazonaws.com/commoncrawl/crawl-data/part.warc.gz",
    "https://archive.org/download/commoncrawl-fixture/part.warc.gz",
])
def test_observed_redirect_cannot_admit_common_crawl_originals(tmp_path, target):
    calls = []

    def robots(url):
        calls.append(url)
        return 404, {}, b""

    gate, _ = make_gate(tmp_path, fetch=robots)
    resolutions = []
    resolver = gate.resolver

    def resolve(host, port, **options):
        resolutions.append(host)
        return resolver(host, port, **options)

    gate.resolver = resolve
    origin = "https://publisher.example.org/history.warc.gz"
    owner = bind(gate, origin)
    first = gate.permit(origin, **owner)
    gate.record(first["permit_id"], owner["worker"], owner["token"], 302, {"location": target}, 0)
    before = list(calls), list(resolutions)
    decision = gate.permit(target, **owner)
    assert not decision["allowed"] and not decision["retryable"]
    assert decision["reason"] == "common_crawl_source_excluded"
    assert (calls, resolutions) == before
    assert [row["url"] for row in permit_rows(gate) if row["kind"] == "source"] == [origin]


@pytest.mark.parametrize("url,family", [
    ("https://data.commoncrawl.org/part.warc.gz", "synthetic-relevance"),
    ("https://publisher.example.org/part.warc.gz", "Common Crawl historical mirror"),
])
def test_legacy_manual_common_crawl_task_cannot_reuse_positive_scope(tmp_path, url, family):
    # Represent a task persisted before current exclusions. Do not force it
    # through the new enqueue API, which already rejects this corpus.
    task = target_task({"source_id": "legacy-fixture", "source_url": url,
                        "origin_family": family, "format": "warc"})
    with closing(SourceQueue(tmp_path)) as queue:
        job, saved = legacy_job(queue, task)
        assert queue.admission(saved, job=job)["reason"] == "common_crawl_source_excluded"
        assert queue.claim("fixture-worker", 1, ["warc"], "legacy-pull")["items"] == []
        assert queue.db.execute("SELECT state FROM source_jobs WHERE id=?", (job,)).fetchone()[0] == "relevance_blocked"


def test_restarted_downloaded_job_checks_current_scope_before_parser(tmp_path, monkeypatch):
    """A persisted raw_cache must not skip the Hub gate by jumping to parse."""
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    source, state = tmp_path / "source.sqlite", tmp_path / "hub"
    url = "https://publisher.example.org/directory.html"
    raw = b'<html><a href="https://historical.example.org/">Directory entry</a></html>'
    ref = {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
    scope = {"source_semantics": target_task({"source_url": url}, coverage="1999")["source_semantics"]}
    with closing(Frontier(source)) as frontier:
        with frontier.db:
            document = frontier.import_document_bytes(raw, "html", url, "synthetic-relevance",
                role="original", source_scope=scope)
    with closing(SourceQueue(state, source)) as queue:
        assert queue.intake()["retained"] == 1
        item, = queue.claim("fixture-worker", 1, ["html"], "before-withdrawal")["items"]
        assert item["admission"]["allowed"]

    with serving(open_server(source, state, TOKEN, port=0)) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        journal = source_worker.Journal(tmp_path / "worker", origin, "fixture-worker")
        job = journal.add(item)
        original = journal.objects / ref["sha256"]
        original.write_bytes(raw)
        job.update(raw_cache={**ref, "worker": journal.worker, "path": str(original)}, phase="downloaded")
        journal.save(job)
        # The saved lease and input remain immutable, while a new object-bound
        # catalog correction changes the current acquisition decision.
        with closing(Frontier(source)) as frontier:
            with frontier.db:
                frontier.record_document_role(document, "original", "synthetic corrected coverage",
                    scope={"source_semantics": target_task({"source_url": url}, coverage="2018/2020")["source_semantics"]})
        with closing(SourceQueue(state, source)) as queue:
            assert queue.admission(item["task"], job=item["id"])["reason"] == "outside_target_years"

        result = source_worker.work(args(tmp_path, server, slots=1, stream_parse=False))

    assert result["parsed"] == result["downloaded"] == 0
    assert not (journal.directory(item["token"]) / "result.jsonl").exists()
    assert not (journal.directory(item["token"]) / "result.manifest.json").exists()
    with closing(SourceQueue(state, source)) as queue:
        assert queue.pending_reviews() == []
        assert queue.db.execute("SELECT manifest FROM source_jobs WHERE id=?", (item["id"],)).fetchone()[0] is None
