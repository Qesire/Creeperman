import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from creeperman import evidence_research as research, source_directory_rules as rules
from creeperman.core import canonical
from creeperman import evidence_research_evaluator
from creeperman.parser_factory.research import _freeze_engine
from test_source_directory_rules import iso_file, retained, specification


def test_frozen_directory_search_and_independent_release(tmp_path):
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
    baseline = research.score_candidate(train, None)
    assert baseline["valid"] and baseline["exact_cases"] == 0 and baseline["total_cases"] == 1
    assert not research.score_candidate(train, {**scope, "edition_year": 1997})["valid"]
    assert research.release_check(train, holdout, scope)["accepted"]
    assert not research.release_check(train, holdout, None)["accepted"]
    with pytest.raises(ValueError, match="share"):
        research.release_check(train, {**train, "split": "holdout"}, scope)
    assert rules.build_rule(item, scope)["counts"]["structurally_qualifiable_entries"] == 2

    # Exercise the same evaluator files RSI seals, without needing a coordinator.
    evaluator = tmp_path / "evaluate.py"
    shutil.copyfile(Path(evidence_research_evaluator.__file__), evaluator)
    _freeze_engine(tmp_path / "engine.zip")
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
