"""Real RSI control flow with a scripted worker; no model or discovery claims."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import zipfile

import pytest

from creeperman.parser_factory.research import (RSIFORME_REVISION, _rsi, export_profile,
                                                prepare_research)
from creeperman.parser_factory.runtime import oracle_result
from creeperman.parser_factory.workbench import CORPUS_SCHEMA
from creeperman.source_frontier import resource

REPOSITORY = Path(__file__).resolve().parents[1]
RSI = Path(os.environ.get("RSIFORME_ROOT", REPOSITORY / "work" / "rsiforme-reference"))
needs_rsi = pytest.mark.skipif(os.name != "posix" or not (RSI / "src/rsiforme/research.py").is_file(),
                              reason="fixed POSIX RSIforme reference required")
URL = "https://catalog.example.org/edition/1"
TARGET = "https://archive.example.org/collection"


def dump(path, value):
    Path(path).write_text(json.dumps(value), encoding="utf-8")


def fixture(root):
    spec = {"schema": "creeperman-parser-rule-v1", "id": "edition-origin", "version": "1",
        "host": "catalog.example.org", "page_type": "edition", "path_prefix": "/edition",
        "path_template": "/edition/{integer}", "channels": [{"id": "edition", "source": "xpath",
            "kind": "collection_record", "items": "//article", "fields": {
                "url": {"path": "./a/@href", "required": True},
                "title": {"path": "./h1", "required": True},
                "page_edition_date": {"path": "./time/@datetime", "required": True}}}]}
    (root / "training.html").write_text(
        '<article><h2>Edition One</h2><a href="' + TARGET + '">Origin</a>'
        '<time datetime="1998">1998</time></article>', encoding="utf-8")
    # Hand-specified field values/locations from this constructed page, rather
    # than running the candidate to manufacture its own expected output.
    expected = resource("collection_record", TARGET, url=TARGET, title="Edition One",
        metadata_locator="xpath:/html/body/article", metadata_source_url=URL,
        parser_locator="xpath:/html/body/article", parser_source_url=URL,
        parser_evidence={"url": {"locator": "xpath:/html/body/article/a/@href", "raw_value": TARGET},
            "title": {"locator": "xpath:/html/body/article/h2", "raw_value": "Edition One"},
            "page_edition_date": {"locator": "xpath:/html/body/article/time/@datetime", "raw_value": "1998"}},
        parser_context_claims=[{"subject_url": URL, "applies_to": "source_page", "dateType": "edition",
            "date": "1998", "source_locator": "xpath:/html/body/article/time/@datetime",
            "verification_state": "publisher_claim"}])
    dump(root / "training.expected.json", oracle_result({"status": "ok", "records": [expected]}))
    manifest = root / "corpus.json"
    dump(manifest, {"schema": CORPUS_SCHEMA, "corpus_kind": "synthetic_fixture", "labeler": "fixture-author",
        "cases": [{"id": "training", "group": "edition-a", "split": "train", "input": "training.html",
                   "expected": "training.expected.json", "source_url": URL},
                  {"id": "secret-holdout-case", "group": "secret-holdout-group", "split": "holdout",
                   "input": "never-open-secret.html", "expected": "never-open-secret.json",
                   "source_url": "https://secret-holdout.example.org/private"}]})
    return spec, manifest


def test_missing_labels_do_not_start_research_or_invent_an_oracle(tmp_path):
    spec, manifest = fixture(tmp_path)
    (tmp_path / "training.expected.json").unlink()
    report = prepare_research(spec, manifest, tmp_path / "research", rsiforme_root=tmp_path / "not-rsi",
                              worker_argv=["must-not-run"])
    assert report["status"] == "needs_labels" and report["prepared"] is False
    assert report["worker_launches"] == report["model_calls"] == 0
    assert not (tmp_path / "research").exists()


def test_profile_measures_zero_without_reading_or_leaking_holdout(tmp_path):
    spec, manifest = fixture(tmp_path)
    target = tmp_path / "profile.json"
    report = export_profile(spec, manifest, target)
    value = json.loads(target.read_bytes())
    assert report["exact_cases"] == 0 and report["total_cases"] == 1
    assert value["training_check"]["status"] == "evaluated"
    assert value["rsi_ready"] is False and value["release_eligible"] is False
    assert "secret-holdout" not in target.read_text()
    assert "never-open" not in target.read_text()
    assert value["authoring_packet"]["holdout_included"] is False


@needs_rsi
def test_zero_score_baseline_improves_and_confirms_with_existing_controller(tmp_path):
    spec, manifest = fixture(tmp_path)
    worker = tmp_path / "scripted-worker.py"
    worker.write_text('''import json
from pathlib import Path
import sys
handoff = json.loads(Path(sys.argv[1]).read_bytes())
rule = json.loads(Path("candidate_rule.json").read_bytes())
rule["channels"][0]["fields"]["title"]["path"] = "./h2"
rule["version"] = "2"
Path("candidate_rule.json").write_text(json.dumps(rule))
Path(sys.argv[2]).write_text(json.dumps({"decision":"evaluate",
 "hypothesis":"Constructed training heading uses h2", "change_summary":"Select the actual heading",
 "evidence_used":[handoff["parent_evaluation"]["id"], "profile.authoring_packet"],
 "next_direction":"Independent release QA remains required"}))
''', encoding="utf-8")
    result = prepare_research(spec, manifest, tmp_path / "research", rsiforme_root=RSI,
        worker_argv=[sys.executable, "-I", "-B", str(worker), "{handoff}", "{proposal}"],
        budgets={"max_trials": 1, "max_evaluations": 3, "walltime_seconds": 120,
                 "worker_timeout_seconds": 30}, task_id="fixture-maintenance-task")
    assert result["status"] == "prepared" and result["worker_launches"] == 0
    assert result["rsiforme_revision"] == RSIFORME_REVISION
    assert result["baseline_metrics"] == {"exact_cases": 0, "total_cases": 1, "training_all_passed": 0}
    _, Archive, ResearchController = _rsi(RSI)
    archive = Archive(Path(result["store"]))
    controller = ResearchController(archive)
    handoff = json.loads((Path(result["candidate_rule"]).parent / "handoff.json").read_bytes())
    assert handoff["source_paths"] == ["candidate_rule.json"]
    assert handoff["profile"]["rsi_ready"] is True
    assert handoff["profile"]["source_digest"] == archive.candidate(result["baseline_candidate"])["source_digest"]
    assert "secret-holdout" not in json.dumps(handoff)
    assert "never-open" not in json.dumps(handoff)
    assert not any("secret" in name for name in archive.config["task"]["evaluator_assets"])
    with zipfile.ZipFile(tmp_path / "research/evaluator/dependencies.zip") as dependencies:
        assert any(name.startswith("lxml/etree.") and name.endswith(".so") for name in dependencies.namelist())
        assert not any("__pycache__" in name for name in dependencies.namelist())

    # Editing caller-side samples after preparation cannot change this search's
    # fixed oracle or runtime. It is a different future task, not a score reset.
    (tmp_path / "training.html").write_text("source changed after freezing")
    dump(tmp_path / "training.expected.json", {"status": "empty", "records": []})
    controller.run(max_new_trials=0)
    trial, = controller.trials()
    assert trial["decision"] == "improved"
    assert archive.evaluation(trial["evaluation_id"])["metrics"]["exact_cases"] == 1
    final = controller.finalize()
    assert final["phase"] == "promoted"
    confirmation = archive.evaluation(final["evaluation_id"])
    assert confirmation["kind"] == "confirmation" and confirmation["metrics"]["exact_cases"] == 1
    assert confirmation["execution"]["confirmation_of"] == trial["evaluation_id"]
    assert confirmation["release_eligible"] is False and confirmation["holdout_read"] is False
    assert Path(result["confirmed_candidate"]).is_file()

    # A same-scope but semantically wrong date is a measured zero, whereas an
    # attempt to change the target scope is not a valid candidate in this task.
    from rsiforme.workflow import evaluate_local
    selected = json.loads(Path(result["confirmed_candidate"]).read_bytes())
    controls = ["date_subject", "scope"]
    if "extruct" in archive.config["task"]["context"]["dependencies"]["versions"]:
        controls.append("structured_dependency")
    for error in controls:
        candidate = tmp_path / error
        candidate.mkdir()
        changed = deepcopy(selected)
        if error == "date_subject":
            fields = changed["channels"][0]["fields"]
            fields["edition_date"] = fields.pop("page_edition_date")
        elif error == "scope":
            changed["path_prefix"] = "/"
        else:
            changed["channels"].insert(0, {"id": "structured", "source": "structured"})
        dump(candidate / "candidate_rule.json", changed)
        captured = archive.capture(candidate, lane="negative-control", hypothesis=error)
        measured = evaluate_local(archive, captured["id"], controller._evaluator())
        if error == "date_subject":
            assert measured["valid"] and measured["metrics"]["exact_cases"] == 0
        elif error == "scope":
            assert measured["valid"] is False and "scope" in measured["error"]
        else:
            assert measured["valid"] and measured["metrics"]["exact_cases"] == 1


@needs_rsi
def test_structured_channel_cannot_silently_run_without_frozen_extruct(tmp_path, monkeypatch):
    from importlib import metadata
    import creeperman.parser_factory.research as research
    spec, manifest = fixture(tmp_path)
    real_distribution = metadata.distribution

    def no_extruct(name):
        if name == "extruct":
            raise metadata.PackageNotFoundError(name)
        return real_distribution(name)

    monkeypatch.setattr(research.metadata, "distribution", no_extruct)
    result = prepare_research(spec, manifest, tmp_path / "research", rsiforme_root=RSI,
                              worker_argv=["not-launched"])
    _, Archive, _ = _rsi(RSI)
    archive = Archive(Path(result["store"]))
    changed = deepcopy(spec)
    changed["channels"].insert(0, {"id": "structured", "source": "structured"})
    candidate = tmp_path / "changed"
    candidate.mkdir()
    dump(candidate / "candidate_rule.json", changed)
    captured = archive.capture(candidate, lane="negative-control", hypothesis="missing optional dependency")
    from rsiforme.workflow import evaluate_local
    measured = evaluate_local(archive, captured["id"], Path(result["evaluator"]))
    assert measured["valid"] is False and "extruct" in measured["error"]
