"""Retained discovery pages must deliver real source jobs, not pending counts.

All pages, source bytes, hosts and clocks here are synthetic and local. The
fixture is reusable by Pages admission/maintenance tests without fetching IA.
"""
from contextlib import closing
import hashlib
import json

from creeperman.core import canonical
from creeperman.source_execution import parse_bytes
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


LANDING = "https://library.example.edu/catalog/historical-web"
ORIGINAL = "https://storage.example.edu/download?id=1996-captures"
CDX = (b'org,example,historical)/ 19960923000000 '
       b'{"url":"http://historical.example.org/","status":"200","mime":"text/html"}\n')


def historical_distribution_page(coverage=None, *, description="Historical web archive", child_coverage=None):
    """A modern catalog page describes one exact, extensionless original."""
    dataset = {
        "@context": "https://schema.org", "@type": "Dataset", "@id": "#dataset",
        "name": "Historical web archive", "description": description,
        "datePublished": "2026-12-05",
        "distribution": {"@type": "DataDownload", "contentUrl": ORIGINAL,
                         "encodingFormat": "application/x-cdxj", "contentSize": len(CDX)},
    }
    if coverage is not None:
        dataset["temporalCoverage"] = coverage
    if child_coverage is not None:
        dataset["distribution"]["temporalCoverage"] = child_coverage
    return b'<script type="application/ld+json">' + canonical(dataset) + b"</script>"


def import_catalog(frontier, raw):
    with frontier.db:
        return frontier.import_document_bytes(raw, "html", LANDING, "synthetic-historical-catalog")


def commit_cdx(queue, item, original):
    reference = {"sha256": hashlib.sha256(CDX).hexdigest(), "bytes": len(CDX)}
    manifest, parsed = parse_bytes({**item["task"], "input": reference}, CDX)
    rows = [json.loads(line) for line in parsed.splitlines()]
    observation, = [row["record"] for row in rows if row["record_type"] == "observation"]
    assert observation["hostname"] == "historical.example.org" and observation["observed_year"] == 1996
    assert manifest["qualified_new_eed"] is None
    queue.upload_path(item["token"], manifest["result"]["sha256"], "synthetic-worker").write_bytes(parsed)
    original.write_bytes(CDX)
    reply = queue.complete("synthetic-worker", item["token"], manifest,
        {**reference, "worker": "synthetic-worker", "path": str(original)})
    assert reply["status"] == "committed" and reply["review_state"] == "pending_review"
    return manifest, parsed


def test_current_catalog_evidence_wakes_intake_claims_and_commits_without_reacquiring_parsed_source(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source, clock=lambda: 100)) as queue:
        unknown = import_catalog(frontier, historical_distribution_page())
        candidate = frontier.db.execute("SELECT id FROM source_candidates WHERE url=?", (ORIGINAL,)).fetchone()[0]
        first = queue.intake()
        assert first["considered"] == first["enqueued"] == 1 and first["blocked"] == 0
        before = queue.db.execute("SELECT id,task FROM source_jobs").fetchone()
        task_before = before["task"]
        permission = queue.admission(json.loads(task_before), job=before["id"])
        assert permission["action"] == "inspect" and permission["target_years"] == []
        # A legacy consumer cannot turn the historical prior into a full GET.
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "before-evidence")["items"] == []

        # A new retained witness supplies content coverage for the exact file.
        # A recent publication date and a suggestive filename never supply it.
        dated = import_catalog(frontier, historical_distribution_page("1996/1996"))
        assert dated != unknown
        second = queue.intake()
        assert second["changed_candidates"] == second["considered"] == 1
        assert second["enqueued"] == second["retained"] == second["blocked"] == 0
        # New exact coverage changes permission, not the already queued task.
        assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (before["id"],)).fetchone()[0] == task_before
        assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 0
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "after-evidence")["items"]
        assert item["id"] == before["id"] and item["admission"]["action"] == "consume"
        assert item["task"]["source_url"] == ORIGINAL
        assert item["task"]["candidate_id"] == candidate
        assert item["task"]["source_role"] == "original"
        assert item["admission"]["allowed"] and item["admission"]["target_years"] == [1996]
        assert item["task"]["source_semantics"]["historical_year_verified"] is False

        manifest, parsed = commit_cdx(queue, item, tmp_path / "synthetic-original.cdxj")

        # Pending is the discovery disposition, not a request to download an
        # already parsed object again. Another catalog witness wakes intake,
        # but preserves the one completed job and its original receipt.
        import_catalog(frontier, historical_distribution_page("1996/1996", description="Historical web archive; catalog wording revised"))
        replay = queue.intake()
        assert replay["changed_candidates"] == replay["considered"] == 1 and replay["enqueued"] == 0
        assert frontier.db.execute("SELECT state FROM source_candidates WHERE id=?", (candidate,)).fetchone()[0] == "pending"
        jobs = queue.db.execute("SELECT id,state,attempts,manifest FROM source_jobs").fetchall()
        assert len(jobs) == 1 and (jobs[0]["id"], jobs[0]["state"], jobs[0]["attempts"]) == (item["id"], "parsed", 1)
        assert json.loads(jobs[0]["manifest"]) == manifest
        assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == parsed
        assert queue.claim("another-worker", 1, ["cdxj"], "after-completion")["items"] == []
        assert queue.intake()["changed_candidates"] == 0
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0


def test_child_distribution_period_cannot_borrow_the_parent_target_year(tmp_path):
    source = tmp_path / "source.sqlite"
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source)) as queue:
        import_catalog(frontier, historical_distribution_page("1996/2025", child_coverage="2020/2021"))
        candidate = frontier.db.execute("SELECT id,state FROM source_candidates WHERE url=?", (ORIGINAL,)).fetchone()
        assert candidate["state"] == "deferred"
        assert queue.intake()["enqueued"] == 0
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "outside-period")["items"] == []
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0


def test_exhausted_legacy_planner_enriches_unknown_original_and_delivers_once(tmp_path):
    from creeperman.source_frontier import DETAIL_PROVIDERS, digest
    from creeperman.source_query_planner import plan_pending

    source = tmp_path / "source.sqlite"
    providers = ["zenodo", "crossref"]
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source, clock=lambda: 100)) as queue:
        raw = historical_distribution_page().replace(b"Historical web archive", b"Northlake web archive")
        import_catalog(frontier, raw)
        assert queue.intake()["blocked"] == 1
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "before-enrichment")["items"] == []

        # Old versions consumed this page-feed event and stopped at
        # original_already_located. Upgrade must replay that finite feed even
        # when the old cursor was already at its allocation watermark.
        generation = frontier.db.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()[0]
        after = frontier.db.execute("SELECT seq FROM sqlite_sequence WHERE name='source_probe_changes'").fetchone()[0]
        old_key = "source-query-planner-v1:detail-first-v1:" + digest([
            tuple(sorted(providers)), None, sorted(DETAIL_PROVIDERS)])
        with frontier.db:
            frontier.db.execute("INSERT INTO settings VALUES(?,?)", (old_key, json.dumps({
                "generation": generation, "after": after})))

        planned = plan_pending(frontier, providers)
        assert planned["planned"] == 1
        plan = frontier.db.execute("SELECT provider,query,gap FROM source_query_plans").fetchone()
        assert tuple(plan) == ("zenodo", 'title:"Northlake web archive"', "target_coverage_unknown")
        assert plan_pending(frontier, providers)["considered"] == 0
        assert queue.intake()["enqueued"] == 0  # A query itself is not evidence.

        requests = []
        payload = {"hits": {"hits": [{"id": 42, "metadata": {
            "title": "Northlake web archive", "resource_type": {"type": "dataset"},
            "temporal_coverage": "1996/1996"},
            "files": [{"key": "captures.cdxj", "size": len(CDX), "links": {"self": ORIGINAL}}]}]}}

        def fetch(url):
            requests.append(url)
            assert url.startswith("https://zenodo.org/api/records?") and url != ORIGINAL
            return 200, {}, canonical(payload)

        result = frontier.run(providers=["zenodo"], limit=1, interval=0, fetch=fetch, summarize=False)
        assert result["parsed_this_run"] == 1 and len(requests) == 1
        assert queue.intake()["enqueued"] == 1
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "after-enrichment")["items"]
        assert item["task"]["source_url"] == ORIGINAL and item["admission"]["target_years"] == [1996]
        commit_cdx(queue, item, tmp_path / "synthetic-enriched.cdxj")
        assert plan_pending(frontier, providers)["planned"] == 0
        assert plan_pending(frontier, providers)["considered"] == 0
        assert queue.intake()["enqueued"] == 0
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "after-completion")["items"] == []
        assert queue.summary()["states"] == {"parsed": 1}
        assert frontier.db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1

    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source)) as queue:
        assert plan_pending(frontier, providers)["considered"] == 0
        assert queue.intake()["enqueued"] == 0
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "after-restart")["items"] == []


def test_pages_maintenance_stops_old_unrelated_requests_and_delivers_a_historical_original(tmp_path):
    from creeperman import source_retirement
    from creeperman.source_frontier import digest
    from creeperman.source_pages import PageFrontier, SCHEMA

    source = tmp_path / "source.sqlite"
    unrelated = "https://huggingface.co/datasets/fixture/counter-strike/tree/main/map-labels"
    asset = "https://huggingface.co/datasets/fixture/counter-strike/resolve/main/map-labels.svg"
    old_scope = {"host": "huggingface.co", "paths": ["/datasets/"], "seeds": [unrelated],
                 "family": "synthetic-old-finding-aid"}
    current = {"schema": SCHEMA, "discover_sources": True, "scopes": [{
        "host": "library.example.edu", "paths": ["/catalog/"], "seeds": [LANDING],
        "family": "synthetic-historical-catalog"}]}
    with closing(Frontier(source)) as frontier:
        pages = PageFrontier(frontier)
        pages.init({"schema": SCHEMA, "scopes": [old_scope], "discover_sources": True})
        with frontier.db:
            pages.enqueue(asset, digest(old_scope), 1, 20, unrelated, "synthetic legacy map asset")
        pages.init(current)
        assert dict(frontier.db.execute("SELECT url,state FROM page_tasks")) == {
            unrelated: "queued", asset: "queued", LANDING: "queued"}

    backup = tmp_path / "retired-page-intent.sqlite"
    maintenance = source_retirement.apply(source, backup=backup, page_scopes=current)
    assert maintenance["body_copies"] == 0 and backup.is_file()
    assert maintenance["queues"]["pages"]["changed_tasks"] == 2

    requests = []

    def fetch(url):
        requests.append(url)
        if url == "https://library.example.edu/robots.txt":
            return 200, {"content-type": "text/plain"}, b"User-agent: *\nAllow: /\n"
        assert url == LANDING, "unrelated legacy page must not reach HTTP: " + url
        return 200, {"content-type": "text/html"}, historical_distribution_page("1996/1996")

    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source, clock=lambda: 100)) as queue:
        assert dict(frontier.db.execute("SELECT url,state FROM page_tasks WHERE url IN (?,?)", (unrelated, asset))) == {
            unrelated: "scope_excluded", asset: "relevance_blocked"}
        pages = PageFrontier(frontier)
        report = pages.run(10, 0, None, None, "Creeperman-synthetic-test", fetch)
        assert report["attempted_this_run"] == 2 and report["pages_parsed_this_run"] == 1
        assert requests == ["https://library.example.edu/robots.txt", LANDING]
        assert dict(frontier.db.execute("SELECT host,count(*) FROM page_requests GROUP BY host")) == {
            "library.example.edu": 2}
        intake = queue.intake()
        assert intake["enqueued"] == 1 and intake["retained"] == 0
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "after-maintenance")["items"]
        assert item["task"]["source_url"] == ORIGINAL and item["admission"]["target_years"] == [1996]
        manifest, parsed = commit_cdx(queue, item, tmp_path / "synthetic-downloaded.cdxj")
        assert queue.result_path(manifest["result"]["sha256"]).read_bytes() == parsed
        assert queue.summary()["states"] == {"parsed": 1}

    # Restarting with the same current configuration preserves the maintenance
    # decisions, and a pending source disposition does not requeue its bytes.
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source, clock=lambda: 100)) as queue:
        pages = PageFrontier(frontier)
        pages.init(current)
        report = pages.run(10, 0, None, None, "Creeperman-synthetic-test", fetch)
        assert report["attempted_this_run"] == 0
        assert requests == ["https://library.example.edu/robots.txt", LANDING]
        assert queue.intake()["enqueued"] == 0
        assert queue.claim("synthetic-worker", 1, ["cdxj"], "after-restart")["items"] == []



def test_structured_inventory_reloads_only_uncovered_originals(tmp_path, monkeypatch):
    from pathlib import Path
    from creeperman.source_dispatch import admit, initialize, offer_local
    from creeperman.source_inventory_coverage import _COVERAGE_SQL, _SHORTLIST_SIZE, covered_member

    source = tmp_path / "frontier.sqlite"
    sha = hashlib.sha256(CDX).hexdigest()
    original_url = "https://storage.example.edu/first.cdxj"
    member = {"url": original_url, "format": "cdxj", "description": "Historical captures",
              "declared_sha256": sha, "size": len(CDX), "temporalCoverage": "1996/1996",
              "metadata_locator": "fixture:exact-file-coverage"}
    second_member = {**member, "url": "https://storage.example.edu/second.cdxj"}
    changed_member = {**member, "declared_sha256": "f" * 64}

    def import_inventory(frontier, members):
        with frontier.db:
            frontier.import_document_bytes(b"".join(map(canonical, members)), "file-descriptors",
                                           "https://catalog.example.edu/holdings", "historical-web")

    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source)) as queue:
        import_inventory(frontier, [member])
        result = queue.intake()
        assert result["enqueued"] == 1
        initialize(frontier.db)
        with frontier.db:
            offer_local(frontier.db, "enumerate_editions", "fixture-catalog-page")
        wait = queue.claim("synthetic-worker", 1, ["cdxj"], "first-inventory-wait",
                           storage={"available_bytes": len(CDX)})
        assert wait["claim_state"] == "source_dispatch_wait" and wait["items"] == []
        assert wait["storage"]["uncommitted_bytes"] == len(CDX)
        assert queue.db.execute("SELECT attempts FROM source_jobs").fetchone()[0] == 0
        assert admit(source, "enumerate_editions", "fixture-catalog-page")
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "first-inventory")["items"]
        assert frontier.db.execute("SELECT candidate FROM source_dispatch_grants WHERE action='consume_remaining_scope'").fetchone()[0] == item["id"] + ":0"
        original_path = tmp_path / "supplied.cdxj"
        manifest, _ = commit_cdx(queue, item, original_path)
        result_path = queue.result_path(manifest["result"]["sha256"])
        protected = {original_path, result_path}
        open_path = Path.open

        def reject_protected_reads(path, *args, **kwargs):
            assert path not in protected, f"coverage opened protected evidence: {path}"
            return open_path(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", reject_protected_reads)
        plan = [row[3] for row in queue.db.execute(
            "EXPLAIN QUERY PLAN " + _COVERAGE_SQL, (original_url, "cdxj", sha, _SHORTLIST_SIZE))]
        index_search, = [step for step in plan if "USING INDEX source_jobs_content" in step]
        assert "SEARCH source_jobs" in index_search and index_search.count("<expr>=?") == 3
        assert not any("TEMP B-TREE" in step for step in plan)
        changed_semantics = {**item["task"], "source_semantics": {**item["task"]["source_semantics"],
                                                               "core_years": [1997]}}
        assert covered_member(queue.db, changed_semantics, queue.result_path) is None

        checked = []
        retained_input = queue._retained_input

        def retained_with_trace(source_db, task):
            checked.append((task["source_url"], task["checksums"]["sha256"]))
            return retained_input(source_db, task)

        monkeypatch.setattr(queue, "_retained_input", retained_with_trace)
        import_inventory(frontier, [member, second_member, changed_member])
        result = queue.intake()
        assert result["inventory_difference"] == {"covered_members": 1, "covered_original_bytes": len(CDX)}
        assert result["enqueued"] == 2
        assert set(checked) == {(second_member["url"], sha), (original_url, changed_member["declared_sha256"])}
        row, = queue.db.execute("""SELECT body FROM source_job_witnesses
            WHERE job=? AND json_type(body,'$.inventory_coverage')='object'""", (item["id"],)).fetchall()
        receipt = json.loads(row[0])["inventory_coverage"]
        assert receipt["input"] == manifest["input"] and receipt["parser_result"] == manifest["result"]
        assert queue.intake()["inventory_difference"]["covered_members"] == 0
        assert queue.db.execute("SELECT count(*) FROM source_jobs WHERE state='parsed'").fetchone()[0] == 1



def test_bounded_inspection_uses_native_bind_original_dispatch_lane(tmp_path):
    from creeperman.source_dispatch import initialize

    source = tmp_path / "frontier.sqlite"
    with closing(Frontier(source)) as frontier, closing(SourceQueue(tmp_path / "hub", source)) as queue:
        import_catalog(frontier, historical_distribution_page())
        assert queue.intake()["enqueued"] == 1
        initialize(frontier.db)
        item, = queue.claim("synthetic-worker", 1, ["cdxj"], "bind-original-test",
                            inspection_capable=True)["items"]
        assert item["admission"]["action"] == "inspect"
        grants = frontier.db.execute("SELECT action,candidate FROM source_dispatch_grants").fetchall()
        assert [tuple(row) for row in grants] == [("bind_original", item["id"] + ":0")]
