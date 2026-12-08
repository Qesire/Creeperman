"""Integration of offline evidence receipts with the existing Hub and Worker."""
from contextlib import closing
from decimal import Decimal
import json
from zipfile import ZipFile

import pytest

from creeperman import evidence_tasks, source_worker
from creeperman.core import canonical
from creeperman.source_cohorts import report as cohort_report
from creeperman.source_directory_rules import load_source
from creeperman.source_settlement import Coordinator
from test_source_directory_rules import export_bundle, iso_file, retained, specification
from test_source_hub import TOKEN, serving
from test_source_worker_pipeline import args


def test_evidence_task_reviews_only_its_completed_job_and_reports_central_receipt(tmp_path, monkeypatch):
    image = iso_file(tmp_path, [
        ("/HTML/A.HTM;1", b'<a href="http://www.new.com/">entry one</a>'),
        ("/HTML/B.HTM;1", b'<a href="http://fresh.com/">entry two</a><img src="http://asset.com/a.png">'),
    ])
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    with serving(tmp_path) as server:
        options = args(tmp_path, server)
        with closing(source_worker.Hub(options.hub, TOKEN)) as hub:
            data = retained(tmp_path, image.read_bytes(), "iso9660", hub=hub)
        image.unlink()
        job = data["job"]["id"]
        (data["worker_state"] / "binding.json").unlink()
        source_worker.Journal(data["worker_state"], options.hub, options.worker_id)
        original_journal = data["job_path"].read_bytes()

        directory, config_path, adopted_path = [tmp_path / name for name in ("work-order", "current.json", "adopted.json")]
        scope = specification(data, profile="dated_media_directory", iso_namespace="iso_path",
                              entry_format="html_navigation", member_prefix="/HTML")
        scope.pop("page_numbers")
        config = data["config"]
        config_path.write_bytes(canonical(config))
        item = load_source(job=job, worker_state=data["worker_state"])
        labels = {}
        for line, raw in enumerate(data["parsed"].read_bytes().splitlines(), 1):
            row = json.loads(raw)
            if row["record_type"] != "observation":
                continue
            record = row["record"]
            hostname = record["hostname"]
            labels[hostname] = {"id": hostname, "parser_line": line, "group": record["media_member"]["member_path"],
                "expected": None if hostname == "asset.com" else {
                    "hostname": hostname, "year": 1996, "evidence_type": "historical_directory",
                    "date_semantics": "reviewed_media_directory_edition",
                    "record_locator": (record.get("record_locator") or record["locator"]), "original_url": "http://" + hostname + "/"}}

        assert evidence_tasks.request(directory, item, config_path, scope)["state"] == "diagnosed"
        evidence_tasks.prepare(directory, item, [labels["www.new.com"]], labeler="training reviewer")
        holdout = [labels["fresh.com"], labels["asset.com"]]
        with pytest.raises(ValueError, match="independent"):
            evidence_tasks.release(directory, item, scope, holdout, reviewer="TRAINING REVIEWER")
        receipt = evidence_tasks.release(directory, item, scope, holdout, reviewer="quality reviewer")
        assert receipt["result"]["accepted"]
        assert receipt["result"]["holdout"]["exact_cases"] == 2
        assert evidence_tasks.status(directory)["state"] == "independent_qa"
        changed = {**config, "source_review": {**config["source_review"], "rule_version": "changed"}}
        config_path.write_bytes(canonical(changed))
        with pytest.raises(ValueError, match="incumbent policy changed"):
            evidence_tasks.adopt(directory, item, config_path, adopted_path, receipt["qa_id"])
        config_path.write_bytes(canonical(config))
        adoption = evidence_tasks.adopt(directory, item, config_path, adopted_path, receipt["qa_id"])
        assert adoption == evidence_tasks.adopt(directory, item, config_path, adopted_path, receipt["qa_id"])
        assert adoption["rereview_jobs"] == [job]
        assert evidence_tasks.status(directory, queue_state=data["queue_state"])["state"] == "adopted"

        export = tmp_path / "export.zip"
        prefix = export_bundle(export, data)
        with ZipFile(export, "a") as bundle:
            bundle.writestr(prefix + "review.jsonl", data["initial"].read_bytes())
        offline_review = evidence_tasks.rereview_retained(directory, export, tmp_path / "offline-review")
        assert offline_review["stats"]["source_reviewable_keys"] == 2
        assert offline_review["original_bytes_read"] == offline_review["http_requests"] == 0
        assert evidence_tasks.status(directory)["qualified_new_eed"] is None

        def forbidden(*_args, **_kwargs):
            raise AssertionError("rereview must use the retained parser and released original receipt")

        monkeypatch.setattr(source_worker.Hub, "original", forbidden)
        options.review_config = adopted_path
        options.job = adoption["rereview_jobs"]
        reviewed = source_worker.rereview(options)
        assert reviewed["reviewed"] == reviewed["committed"] == 1
        assert evidence_tasks.status(directory, queue_state=data["queue_state"])["state"] == "rereviewed"
        with closing(Coordinator(json.loads(adopted_path.read_bytes()), queue_state=data["queue_state"])) as coordinator:
            tick = coordinator.tick()
            assert tick["errors"] == [] and len(tick["receipts"]) == 1
            result = evidence_tasks.status(directory, queue_state=data["queue_state"])
            assert result["state"] == "settlement_reported"
            assert result["qualified_new_host_years"] == 2
            assert Decimal(result["qualified_new_eed"]) == Decimal("1.2642")
            assert result["settlement_receipt"] == tick["receipts"][0]
            cohort = cohort_report(coordinator.source_db, data["queue_state"], jobs=[job])
            assert cohort["reconciliation"]["all_source_awards"]["net_keys"] == 2
            assert cohort["reconciliation"]["outside_rows_or_unmatched"]["net_keys"] == 0
            assert source_worker.rereview(options)["reviewed"] == 0
            assert coordinator.tick()["receipts"] == []
        assert data["job_path"].read_bytes() == original_journal
        assert not data["original"].exists()
