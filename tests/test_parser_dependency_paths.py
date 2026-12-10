"""Real frozen evaluation keeps canonical temp paths and rejects ZIP escapes."""
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import zipfile

import pytest

from creeperman.core import canonical
from creeperman.parser_factory import research, workbench
from test_text_factory_flow import fixtures


@pytest.fixture
def frozen(tmp_path):
    spec, corpus, _ = fixtures(tmp_path / "corpus", hidden_in_train=True)
    measured = workbench.training_check(spec, corpus["train"])
    evaluator = tmp_path / "evaluator"
    evaluator.mkdir()
    shutil.copyfile(Path(research.__file__).with_name("research_evaluator.py"), evaluator / "evaluate.py")
    research._freeze_engine(evaluator / "engine.zip")
    dependencies = research._freeze_dependencies(evaluator / "dependencies.zip", text=True)
    research._freeze_training(corpus["train"], evaluator / "train", text=True)
    (evaluator / "contract.json").write_bytes(canonical({"scope": research._scope(spec),
        "dependencies": dependencies["versions"], "training_digest": measured["training_digest"],
        "environment": {"python": platform.python_version(), "python_abi": sys.implementation.cache_tag,
                        "system": platform.system(), "machine": platform.machine()}}))
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (candidate / "candidate_rule.json").write_bytes(canonical(spec))
    (tmp_path / "output").mkdir()
    (tmp_path / "runtime-parent").mkdir()
    return evaluator


def evaluate(evaluator):
    # A real alias with '..' is portable across Windows/POSIX and needs no
    # symlink privileges. Only temporary path spelling changes; the native
    # frozen dependencies, input data and evaluator run without mocks.
    program = '''
from contextlib import contextmanager
import importlib.util, json, sys, tempfile
from pathlib import Path
real_temporary_directory = tempfile.TemporaryDirectory
@contextmanager
def aliased_temporary_directory(*args, **kwargs):
    kwargs.setdefault("dir", sys.argv[4])
    with real_temporary_directory(*args, **kwargs) as directory:
        child = Path(directory) / "alias-component"
        child.mkdir()
        alias = child / ".."
        assert alias != alias.resolve()
        yield str(alias)
tempfile.TemporaryDirectory = aliased_temporary_directory
spec = importlib.util.spec_from_file_location("frozen_evaluator", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
print(json.dumps(module.evaluate_candidate(sys.argv[2], sys.argv[3])))
'''
    root = evaluator.parent
    return subprocess.run([sys.executable, "-I", "-B", "-c", program, str(evaluator / "evaluate.py"),
        str(root / "candidate"), str(root / "output"), str(root / "runtime-parent")],
        capture_output=True, timeout=30)


def test_frozen_evaluator_accepts_alias_root_and_cleans_real_native_runtime(frozen):
    completed = evaluate(frozen)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    report = json.loads(completed.stdout)
    assert report["valid"] and report["metrics"]["exact_cases"] == report["metrics"]["total_cases"] == 1
    assert report["holdout_read"] is report["release_eligible"] is False
    assert report["model_calls"] == report["network_requests"] == 0
    assert list((frozen.parent / "runtime-parent").iterdir()) == []


@pytest.mark.parametrize("bundle", ["engine.zip", "dependencies.zip"])
@pytest.mark.parametrize("escape", ["parent", "absolute"])
def test_frozen_runtime_rejects_escaping_members_under_alias_root(frozen, bundle, escape):
    outside = frozen.parent / "outside.txt"
    name = "../outside.txt" if escape == "parent" else outside.as_posix()
    with zipfile.ZipFile(frozen / bundle, "a") as archive:
        archive.writestr(name, b"must never be extracted")
    completed = evaluate(frozen)
    assert completed.returncode != 0
    error = completed.stderr.decode(errors="replace")
    assert "frozen runtime member escapes its archive" in error and "outside.txt" in error
    assert not outside.exists()
    assert list((frozen.parent / "runtime-parent").iterdir()) == []
