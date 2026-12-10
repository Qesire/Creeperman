"""Finite text rules: independent fixed labels to real source queue execution."""
from contextlib import closing
from copy import deepcopy
import hashlib
import importlib.util
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys

import pytest

from creeperman.core import canonical
from creeperman.parser_factory import research, tasks, text_qa, text_rules, workbench
from creeperman.source_execution import parse_to_file
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_text_rules_integration import rule

pytestmark = pytest.mark.skipif(text_rules._linear is None, reason="published text rules require the installed RE2 engine")
SOURCE = "https://source.example.org/original.txt"


def expected(hostname, stamp="1999-01-02"):
    """Hand-labeled fields and source coordinates; never derived from a parser."""
    url = "https://" + hostname + "/path"
    locator = "document:line:1"
    record = {"date": stamp, "hostname": hostname, "original_url": url, "observed_year": None,
        "kind": "text_rule_reference", "locator": locator, "reference_role": "text_reference",
        "year_evidence_for_target": False, "date_semantics": "publication date",
        "dates": [{"field": "date", "value": stamp, "canonical": stamp, "year": int(stamp[:4]),
            "semantic": "publication date", "subject": "document", "locator": locator + ":field:date"}],
        "field_evidence": {"date": {"raw_value": stamp, "locator": locator + ":field:date",
            "character_start": 0, "character_end": 10, "basis": "source_text", "boundary": "record"},
            "url": {"raw_value": url, "locator": locator + ":field:url", "character_start": 11,
                "character_end": 11 + len(url), "basis": "source_text", "boundary": "record"}},
        "raw_reference": url, "reference_value": url, "literal_kind": "text_url", "record_ordinal": 1,
        "extraction": {"channel": "text_rule_field", "status": "accepted", "character_start": 11,
            "character_end": 11 + len(url), "fragments": [[11, 11 + len(url)]], "reconstruction": []}}
    return {"status": "ok", "records": [record], "skipped": []}


def fixtures(root, *, encoding="utf-8", charset=None, hidden_in_train=False):
    root.mkdir(parents=True, exist_ok=True)
    manifests, originals = {}, {}
    for split, hostname, stamp in (("train", "example.org", "1999-01-02"), ("holdout", "example.net", "2000-02-03")):
        raw = (stamp + " https://" + hostname + "/path\n").encode(encoding)
        originals[split] = raw
        (root / (split + ".txt")).write_bytes(raw)
        (root / (split + ".expected.json")).write_bytes(canonical(expected(hostname, stamp)))
        cases = [{"id": split, "group": split + "-variant", "split": split, "input": split + ".txt",
                  "expected": split + ".expected.json", "source_url": SOURCE,
                  "context": {"origin_family": "fixture-family", "charset": charset}}]
        if split == "holdout":
            (root / "empty.txt").write_bytes("\n\n".encode(encoding))
            (root / "empty.expected.json").write_bytes(canonical({"status": "empty", "records": [], "skipped": []}))
            cases.append({"id": "empty", "group": "empty-state", "split": "holdout", "input": "empty.txt",
                "expected": "empty.expected.json", "source_url": SOURCE, "context": {"charset": charset}})
        if split == "train" and hidden_in_train:
            cases.append({"id": "SECRET-CASE", "group": "SECRET-GROUP", "split": "holdout", "input": "never-open-secret.txt",
                "expected": "never-open-secret.json", "source_url": "https://private.example.org/SECRET"})
        manifests[split] = root / (split + ".json")
        manifests[split].write_bytes(canonical({"schema": workbench.CORPUS_SCHEMA, "corpus_kind": "synthetic_fixture",
            "labeler": "independent-" + split, "cases": cases}))
    return rule(), manifests, originals


def test_text_training_profiles_preserve_layout_and_never_read_holdout(tmp_path):
    spec, corpus, _ = fixtures(tmp_path, encoding="utf-16", hidden_in_train=True)
    measured = workbench.training_check(spec, corpus["train"])
    assert measured["passed"] and measured["exact_cases"] == 1 and measured["holdout_read"] is False
    assert measured["counts"] == {"train": 1, "holdout": 0}
    updated = deepcopy(spec)
    updated["version"] = 2
    updated["channel"]["fields"]["url"]["pattern"] = r"(https?://[^\s]+)"
    second = workbench.training_check(updated, corpus["train"])
    assert second["passed"] and second["revision"] != measured["revision"]
    assert second["training_digest"] == measured["training_digest"]
    output = tmp_path / "profile.json"
    report = research.export_profile(updated, corpus["train"], output)
    assert report["exact_cases"] == 1 and report["model_calls"] == report["network_requests"] == 0
    profile = json.loads(output.read_bytes())
    assert profile["authoring_packet"]["snapshots"][0]["text"] == "1999-01-02 https://example.org/path\n"
    assert profile["authoring_packet"]["snapshots"][0]["decode_metadata"]["encoding"] == "utf-16"
    assert profile["scope"]["scope"] == spec["scope"]
    assert "SECRET" not in output.read_text() and "never-open" not in output.read_text()


@pytest.mark.parametrize("encoding,charset", [("utf-16", None), ("utf-32", None), ("cp1252", "windows-1252")])
def test_release_and_real_queue_execution_share_decoder_and_exact_binding(tmp_path, encoding, charset):
    spec, corpus, originals = fixtures(tmp_path / "corpus", encoding=encoding, charset=charset)
    release = workbench.evaluate(spec, corpus["train"], holdout=corpus["holdout"])
    assert release["passed"] and release["schema"] == text_qa.RELEASE_SCHEMA
    ref = {"sha256": hashlib.sha256(originals["train"]).hexdigest(), "bytes": len(originals["train"])}
    task = target_task({"source_id": "text-factory-fixture", "origin_family": "fixture-family", "source_url": SOURCE,
        "format": "text", "acquisition": "retained", "input": ref, "data_kind": "synthetic_fixture", "charset": charset})
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        job, inserted = queue.enqueue(task)
        assert inserted
        task = json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (job,)).fetchone()[0])
        # Ordinary enqueue retains source identity and cannot be used to adopt
        # a parser into an existing job. The explicit adoption fixes this gap.
        again, inserted = queue.enqueue(text_qa.bind_task(task, spec, release))
        assert again == job and not inserted
        assert "text_rule" not in json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (job,)).fetchone()[0])
        result = tasks.adopt_text(queue, job, spec, release)
        assert result["adopted"] and tasks.adopt_text(queue, job, spec, release)["state"] == "already_adopted"
        item, = queue.claim("synthetic-worker", 1, ["text"], "text-rule-claim")["items"]
        assert item["id"] == job and item["task"]["text_rule"] == spec
        before = queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (job,)).fetchone()[0]
        assert tasks.adopt_text(queue, job, spec, release)["state"] == "already_adopted"
        assert queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (job,)).fetchone()[0] == before
        source, output = tmp_path / "original", tmp_path / "parser.jsonl"
        source.write_bytes(originals["train"])
        manifest = parse_to_file(item["task"], source, output)
        records = [row["record"] for row in map(json.loads, output.read_bytes().splitlines())
                   if row["record_type"] == "observation" and row["record"].get("kind") == "text_rule_reference"]
        assert len(records) == 1
        records[0].pop("position")  # Adapter-added ordinal, already tested by production integration.
        wanted = expected("example.org")
        wanted["records"][0].update(source_id=task["source_id"], origin_family=task["origin_family"])
        assert text_qa.oracle_result({"status": "ok", "records": records}) == wanted
        assert manifest["stats"]["observations"] == 2
        assert records[0]["observed_year"] is None and records[0]["year_evidence_for_target"] is False
        assert queue.db.execute("SELECT count(*) FROM source_job_witnesses WHERE job=?", (job,)).fetchone()[0] == 1


@pytest.mark.parametrize("phase", ["claimed", "completed", "another_rule"])
def test_adoption_preserves_claimed_completed_and_other_rule_tasks(tmp_path, phase):
    spec, corpus, originals = fixtures(tmp_path / "corpus")
    release = text_qa.evaluate_release(spec, corpus["train"], corpus["holdout"])
    task = target_task({"source_id": "frozen-text-fixture", "origin_family": "fixture-family", "source_url": SOURCE,
        "format": "text", "acquisition": "retained", "data_kind": "synthetic_fixture",
        "input": {"sha256": hashlib.sha256(originals["train"]).hexdigest(), "bytes": len(originals["train"])}})
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        job, _ = queue.enqueue(task)
        if phase in ("claimed", "completed"):
            queue.claim("fixture-worker", 1, ["text"], "frozen-task-pull")
            if phase == "completed":
                with queue.db:
                    queue.db.execute("UPDATE source_jobs SET state='parsed',manifest='{}',result_sha=? WHERE id=?", ("f" * 64, job))
        else:
            saved = json.loads(queue.db.execute("SELECT task FROM source_jobs WHERE id=?", (job,)).fetchone()[0])
            other = deepcopy(spec)
            other["id"] = "another-rule"
            with queue.db:
                queue.db.execute("UPDATE source_jobs SET task=? WHERE id=?", (canonical({**saved, "text_rule": other}).decode(), job))
        before = tuple(queue.db.execute("SELECT task,state,manifest,result_sha FROM source_jobs WHERE id=?", (job,)).fetchone())
        with pytest.raises(ValueError, match="claimed|different text rule"):
            tasks.adopt_text(queue, job, spec, release)
        assert tuple(queue.db.execute("SELECT task,state,manifest,result_sha FROM source_jobs WHERE id=?", (job,)).fetchone()) == before
        assert queue.db.execute("SELECT count(*) FROM source_job_witnesses WHERE job=?", (job,)).fetchone()[0] == 0


def test_cli_adopts_real_queue_without_replacing_source_identity(tmp_path, capsys):
    spec, corpus, _ = fixtures(tmp_path / "corpus")
    spec_file, receipt_file = tmp_path / "rule.json", tmp_path / "release.json"
    spec_file.write_bytes(canonical(spec))
    assert workbench.main(["evaluate", "--rule", str(spec_file), "--corpus", str(corpus["train"]),
                           "--holdout", str(corpus["holdout"]), "--out", str(receipt_file)]) == 0
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        job, _ = queue.enqueue(target_task({"source_id": "remote-text-fixture", "origin_family": "fixture-family",
            "source_url": SOURCE, "format": "text", "data_kind": "synthetic_fixture"}))
    assert workbench.main(["adopt-text", "--queue", str(tmp_path / "queue"), "--job-id", job,
                           "--rule", str(spec_file), "--receipt", str(receipt_file)]) == 0
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        item, = queue.claim("fixture-worker", 1, ["text"], "cli-adopt-pull")["items"]
        assert item["id"] == job and item["task"]["text_rule"] == spec
        assert item["task"]["text_rule_release"]["input"] is None
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1


def test_missing_re2_is_infrastructure_failure_before_research(tmp_path, monkeypatch):
    spec, corpus, _ = fixtures(tmp_path / "corpus")
    monkeypatch.setattr(text_rules, "_linear", None)
    checked = workbench.training_check(spec, corpus["train"])
    assert checked["passed"] is False and checked["status"] == "engine_unavailable"
    prepared = research.prepare_research(spec, corpus["train"], tmp_path / "research",
        rsiforme_root=tmp_path / "unavailable-reference", worker_argv=["must-not-launch"])
    assert prepared["prepared"] is False and prepared["worker_launches"] == 0
    assert not (tmp_path / "research").exists()


@pytest.mark.parametrize("change", ["hostname", "date_subject", "offset", "negative"])
def test_wrong_hidden_facts_or_refusal_semantics_prevent_release(tmp_path, change):
    spec, corpus, _ = fixtures(tmp_path)
    if change == "negative":
        (tmp_path / "empty.txt").write_bytes(b"no web entry\n")
    else:
        path = tmp_path / "holdout.expected.json"
        label = json.loads(path.read_bytes())
        record = label["records"][0]
        if change == "hostname":
            record["hostname"] = "different.net"
        elif change == "date_subject":
            record["dates"][0]["subject"] = "website"
        else:
            record["field_evidence"]["url"]["character_start"] += 1
        path.write_bytes(canonical(label))
    assert workbench.training_check(spec, corpus["train"])["passed"]
    release = text_qa.evaluate_release(spec, corpus["train"], corpus["holdout"])
    assert not release["passed"]
    with pytest.raises(ValueError, match="independent release receipt"):
        text_qa.check_release(spec, release)
    assert workbench.compile_rule(spec, corpus["train"], tmp_path / "build", holdout=corpus["holdout"])["compiled"] is False
    assert not (tmp_path / "build").exists()


def test_release_receipt_checks_holdout_and_runtime_not_just_a_passed_boolean(tmp_path):
    spec, corpus, originals = fixtures(tmp_path)
    release = text_qa.evaluate_release(spec, corpus["train"], corpus["holdout"])
    for mutation in ("same_hash", "same_group", "no_holdout", "runtime", "false_match", "invalid_status", "missing_performance"):
        changed = deepcopy(release)
        train, hidden = changed["comparisons"][:2]
        if mutation == "same_hash":
            hidden["input_sha256"] = train["input_sha256"]
        elif mutation == "same_group":
            hidden["group"] = train["group"]
        elif mutation == "no_holdout":
            hidden["split"] = "train"
        elif mutation == "runtime":
            changed["runtime_fingerprint"]["implementation"]["source_text"] = "0" * 64
        elif mutation == "false_match":
            hidden["actual_sha256"] = "0" * 64
        elif mutation == "invalid_status":
            hidden["expected_status"] = "empty"
        else:
            changed["performance"]["cases"] = []
        with pytest.raises(ValueError):
            text_qa.check_release(spec, changed)
    task = {"schema": "source-execution-v1", "source_id": "fixture", "origin_family": "fixture-family",
        "source_url": SOURCE, "format": "text", "data_kind": "synthetic_fixture",
        "input": {"sha256": hashlib.sha256(originals["train"]).hexdigest(), "bytes": len(originals["train"])}}
    bound = text_qa.bind_task(task, spec, release)
    assert text_qa.verify_binding(spec, bound["text_rule_release"], bound)
    for key, value in (("source_url", SOURCE + "?different"), ("charset", "cp1252"), ("record_locator", "another"),
                       ("data_kind", "recorded"), ("input", {"sha256": "0" * 64, "bytes": 1})):
        with pytest.raises(ValueError, match="exact execution context"):
            text_qa.verify_binding(spec, bound["text_rule_release"], {**bound, key: value})


def test_text_compile_publishes_rule_receipt_and_guarded_zero_ai_wrapper(tmp_path):
    spec, corpus, originals = fixtures(tmp_path / "corpus")
    compiled = workbench.compile_rule(spec, corpus["train"], tmp_path / "build", holdout=corpus["holdout"])
    assert compiled["compiled"]
    module_spec = importlib.util.spec_from_file_location("compiled_text_rule", compiled["parser"])
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    actual = module.parse(originals["train"], SOURCE)
    assert text_qa.oracle_result(actual) == expected("example.org")
    assert "openai" not in Path(compiled["parser"]).read_text().lower()
    module.RUNTIME["implementation"]["source_text"] = "0" * 64
    with pytest.raises(ValueError, match="runtime changed"):
        module.parse(originals["train"], SOURCE)


def test_frozen_text_evaluator_loads_re2_and_scores_only_bound_training(tmp_path):
    spec, corpus, _ = fixtures(tmp_path / "corpus", hidden_in_train=True)
    measured = workbench.training_check(spec, corpus["train"])
    evaluator = tmp_path / "evaluator"
    evaluator.mkdir()
    shutil.copyfile(Path(research.__file__).with_name("research_evaluator.py"), evaluator / "evaluate.py")
    research._freeze_engine(evaluator / "engine.zip")
    dependencies = research._freeze_dependencies(evaluator / "dependencies.zip", text=True)
    assert "google-re2" in dependencies["versions"]
    research._freeze_training(corpus["train"], evaluator / "train", text=True)
    contract = {"scope": research._scope(spec), "dependencies": dependencies["versions"],
        "training_digest": measured["training_digest"], "environment": {"python": platform.python_version(),
            "python_abi": sys.implementation.cache_tag, "system": platform.system(), "machine": platform.machine()}}
    (evaluator / "contract.json").write_bytes(canonical(contract))
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (tmp_path / "output").mkdir()
    (candidate / "candidate_rule.json").write_bytes(canonical(spec))
    program = ('import importlib.util,json,sys; from pathlib import Path; '
        's=importlib.util.spec_from_file_location("frozen_evaluator",sys.argv[1]); m=importlib.util.module_from_spec(s); '
        's.loader.exec_module(m); print(json.dumps(m.evaluate_candidate(sys.argv[2],sys.argv[3])))')
    def evaluate():
        completed = subprocess.run([sys.executable, "-I", "-B", "-c", program, str(evaluator / "evaluate.py"),
            str(candidate), str(tmp_path / "output")], capture_output=True, timeout=30)
        assert completed.returncode == 0, completed.stderr.decode(errors="replace")
        return json.loads(completed.stdout)
    result = evaluate()
    assert result["valid"] and result["metrics"]["exact_cases"] == 1
    assert result["holdout_read"] is result["release_eligible"] is False
    assert result["model_calls"] == result["network_requests"] == 0
    spec["scope"]["origin_family"] = "unreviewed-family"
    (candidate / "candidate_rule.json").write_bytes(canonical(spec))
    refused = evaluate()
    assert refused["valid"] is False and "scope" in refused["error"]
    assert "SECRET" not in (evaluator / "train/corpus.json").read_text()
