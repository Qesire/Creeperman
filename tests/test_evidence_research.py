import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys

import pytest

from creeperman import evidence_research as research, source_directory_rules as rules
from creeperman.core import canonical
from creeperman import evidence_research_evaluator
from creeperman.parser_factory.research import _freeze_engine, _rsi
from test_parser_factory_research import RSI, needs_rsi
from test_source_directory_rules import iso_file, retained, specification


def evidence_fixture(tmp_path):
    image = iso_file(tmp_path, [
        ("/HTML/A.HTM;1", b'<a href="http://one.com/">entry one</a>'),
        ("/HTML/B.HTM;1", b'<a href="http://two.com/">entry two</a><img src="http://asset.com/a.png">'),
    ])
    data = retained(tmp_path, image.read_bytes(), "iso9660")
    image.unlink()
    scope = specification(data, profile="dated_media_directory", iso_namespace="iso_path",
                          entry_format="html_navigation", member_prefix="/HTML")
    scope.pop("page_numbers")
    labels = {}
    for line, raw in enumerate(data["parsed"].read_bytes().splitlines(), 1):
        row = json.loads(raw)
        if row["record_type"] != "observation":
            continue
        record = row["record"]
        hostname = record["hostname"]
        expected = None if hostname == "asset.com" else {
            "hostname": hostname, "year": 1996, "evidence_type": "historical_directory",
            "date_semantics": "reviewed_media_directory_edition",
            "record_locator": record.get("record_locator") or record["locator"],
            "original_url": record["original_url"],
        }
        labels[hostname] = {"id": hostname, "parser_line": line,
                            "group": record["media_member"]["member_path"], "expected": expected}
    item = rules.load_source(job=data["job"]["id"], queue_state=data["queue_state"])
    train = research.prepare_packet(item, None, [labels["one.com"]], split="train", scope=scope)
    holdout = research.prepare_packet(item, None, [labels["two.com"], labels["asset.com"]],
                                     split="holdout", scope=scope)
    return item, scope, labels, train, holdout


def test_frozen_directory_search_and_independent_release(tmp_path):
    item, scope, labels, train, holdout = evidence_fixture(tmp_path)
    baseline = research.score_candidate(train, None)
    assert baseline["valid"] and baseline["exact_cases"] == 0 and baseline["total_cases"] == 1
    assert not research.score_candidate(train, {**scope, "edition_year": 1997})["valid"]
    assert not research.score_candidate(train, {**scope, "date_locator": "different imprint"})["valid"]
    assert not research.score_candidate(train, {**scope, "member_prefix": "/OUTSIDE"})["valid"]
    narrowed = {k: v for k, v in scope.items() if k != "member_prefix"}
    narrowed["member_paths"] = [labels["one.com"]["group"]]
    assert research.score_candidate(train, narrowed)["passed"]
    assert not research.release_check(train, holdout, narrowed)["accepted"]
    assert research.release_check(train, holdout, scope)["accepted"]
    imprecise = {**labels["one.com"], "expected": {**labels["one.com"]["expected"], "year": 1996.0}}
    wrong_type = research.prepare_packet(item, None, [imprecise], split="train", scope=scope)
    assert research.score_candidate(wrong_type, scope)["exact_cases"] == 0
    assert not research.release_check(train, holdout, None)["accepted"]
    with pytest.raises(ValueError, match="share"):
        research.release_check(train, {**train, "split": "holdout"}, scope)
    assert rules.build_rule(item, scope)["counts"]["structurally_qualifiable_entries"] == 2

    # Exercise the same evaluator files RSI seals, without needing a coordinator.
    evaluator = tmp_path / "evaluate.py"
    shutil.copyfile(Path(evidence_research_evaluator.__file__), evaluator)
    _freeze_engine(tmp_path / "engine.zip")
    (tmp_path / "environment.json").write_bytes(canonical({
        "python": platform.python_version(), "abi": sys.implementation.cache_tag,
        "system": platform.system(), "machine": platform.machine(),
    }))
    (tmp_path / "train.json").write_bytes(canonical(train))
    (tmp_path / "candidate_rule.json").write_bytes(canonical(None))
    executed = subprocess.run([
        sys.executable, "-I", "-B", "-c",
        "import json, runpy, sys; print(json.dumps("
        "runpy.run_path(sys.argv[1])['evaluate_candidate'](sys.argv[2], sys.argv[2])))",
        str(evaluator), str(tmp_path)
    ], capture_output=True, check=True, text=True)
    frozen = json.loads(executed.stdout)
    assert frozen["valid"] and frozen["metrics"] == {"exact_cases": 0, "total_cases": 1}


@needs_rsi
def test_explicit_rsi_worker_improves_and_confirms_directory_rule(tmp_path):
    _, scope, _, train, holdout = evidence_fixture(tmp_path)
    worker = tmp_path / "scripted-worker.py"
    worker.write_text('''import json
from pathlib import Path
import sys
handoff = json.loads(Path(sys.argv[1]).read_bytes())
assert handoff["source_paths"] == ["candidate_rule.json"]
assert "two.com" not in json.dumps(handoff)
assert "asset.com" not in json.dumps(handoff)
candidate = Path("candidate_rule.json")
assert json.loads(candidate.read_bytes()) is None
candidate.write_text(json.dumps(handoff["profile"]["training_packet"]["scope"]))
Path(sys.argv[2]).write_text(json.dumps({"decision":"evaluate",
 "hypothesis":"The authorized HTML subtree uses navigation entries", "change_summary":"Select the subtree",
 "evidence_used":[handoff["parent_evaluation"]["id"], "profile.training_packet"],
 "next_direction":"Independent release QA remains required"}))
''', encoding="utf-8")
    result = research.prepare_research(train, tmp_path / "research", rsiforme_root=RSI,
        worker_argv=[sys.executable, "-I", "-B", str(worker), "{handoff}", "{proposal}"],
        budgets={"max_trials": 1, "max_evaluations": 3, "walltime_seconds": 120, "worker_timeout_seconds": 30})
    assert result["status"] == "prepared" and result["worker_launches"] == 0
    assert result["baseline_metrics"] == {"exact_cases": 0, "total_cases": 1}
    _, Archive, ResearchController = _rsi(RSI)
    archive = Archive(Path(result["store"]))
    controller = ResearchController(archive)
    controller.run(max_new_trials=0)
    trial, = controller.trials()
    assert trial["decision"] == "improved"
    assert archive.evaluation(trial["evaluation_id"])["metrics"]["exact_cases"] == 1
    final = controller.finalize()
    assert final["phase"] == "promoted"
    confirmed = archive.evaluation(final["evaluation_id"])
    assert confirmed["kind"] == "confirmation" and confirmed["metrics"]["exact_cases"] == 1
    assert confirmed["execution"]["confirmation_of"] == trial["evaluation_id"]
    assert not confirmed["release_eligible"] and not confirmed["holdout_read"]
    selected = json.loads(Path(result["confirmed_candidate"]).read_bytes())
    assert selected == scope
    assert research.release_check(train, holdout, selected)["accepted"]
