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
def frozen(tmp_path, request):
    text = getattr(request, "param", "text") != "html"
    if text:
        spec, corpora, _ = fixtures(tmp_path / "corpus", hidden_in_train=True)
        corpus = corpora["train"]
    else:
        from test_parser_factory_research import fixture as html_fixture
        (tmp_path / "corpus").mkdir()
        spec, corpus = html_fixture(tmp_path / "corpus")
        spec["channels"][0]["fields"]["title"]["path"] = "./h2"
    measured = workbench.training_check(spec, corpus)
    evaluator = tmp_path / "evaluator"
    evaluator.mkdir()
    shutil.copyfile(Path(research.__file__).with_name("research_evaluator.py"), evaluator / "evaluate.py")
    research._freeze_engine(evaluator / "engine.zip")
    dependencies = research._freeze_dependencies(evaluator / "dependencies.zip", text=text)
    research._freeze_training(corpus, evaluator / "train", text=text)
    (evaluator / "contract.json").write_bytes(canonical({"scope": research._scope(spec),
        "dependencies": dependencies["versions"], "training_digest": measured["training_digest"],
        "environment": {"python": platform.python_version(), "python_abi": sys.implementation.cache_tag,
                        "system": platform.system(), "machine": platform.machine()}}))
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (candidate / "candidate_rule.json").write_bytes(canonical(spec))
    (tmp_path / "output").mkdir()
    return evaluator


def evaluate(evaluator, *, interrupt=False):
    # A real alias with '..' is portable across Windows/POSIX and needs no
    # symlink privileges. Only temporary path spelling changes; the native
    # frozen dependencies, input data and evaluator run without mocks.
    program = '''
from contextlib import contextmanager
import importlib.util, json, sys, tempfile, time
from pathlib import Path
real_temporary_directory = tempfile.TemporaryDirectory
roots = []
@contextmanager
def aliased_temporary_directory(*args, **kwargs):
    with real_temporary_directory(*args, **kwargs) as directory:
        roots.append(Path(directory).resolve())
        child = Path(directory) / "alias-component"
        child.mkdir()
        alias = child / ".."
        assert alias != alias.resolve()
        yield str(alias)
tempfile.TemporaryDirectory = aliased_temporary_directory
spec = importlib.util.spec_from_file_location("frozen_evaluator", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
processes = []
if sys.argv[4] == "interrupt":
    real_popen = module.subprocess.Popen
    class InterruptedWorker(real_popen):
        interrupted = False
        def __init__(self, args, **kwargs):
            self.frozen_worker = isinstance(args, (list, tuple)) and "--score-frozen-runtime" in args
            if self.frozen_worker:
                assert not kwargs.get("start_new_session")
                self.ready = Path(args[-2]).parent / "native-ready"
            super().__init__(args, **kwargs)
            if self.frozen_worker:
                processes.append(self)
        def wait(self, *args, **kwargs):
            if self.frozen_worker and not self.interrupted:
                self.interrupted = True
                deadline = time.monotonic() + 10
                while not self.ready.exists() and self.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert self.ready.exists(), "native worker never reached the interruption fixture"
                raise KeyboardInterrupt("synthetic parent interruption")
            return super().wait(*args, **kwargs)
    module.subprocess.Popen = InterruptedWorker
    # platform.system() can launch Windows' ver subprocess. The interruption
    # belongs only to the scoring worker; unrelated subprocesses still work.
    module.subprocess.run([sys.executable, "-I", "-B", "-c", "pass"], check=True)
    assert processes == []
try:
    report = module.evaluate_candidate(sys.argv[2], sys.argv[3])
except KeyboardInterrupt:
    assert sys.argv[4] == "interrupt"
    assert len(processes) == 1 and processes[0].poll() is not None
    report = {"interrupted": True, "child_reaped": True}
else:
    assert sys.argv[4] != "interrupt", "parent interruption was not exercised"
assert roots and all(not path.exists() for path in roots)
assert not any(name in sys.modules for name in ("re2", "_re2", "lxml.etree"))
print(json.dumps(report))
'''
    root = evaluator.parent
    return subprocess.run([sys.executable, "-I", "-B", "-c", program, str(evaluator / "evaluate.py"),
        str(root / "candidate"), str(root / "output"), "interrupt" if interrupt else "normal"],
        capture_output=True, timeout=30)


def assert_runtime_clean(evaluator):
    assert list((evaluator.parent / "output").rglob("creeperman-parser-runtime-*")) == []


@pytest.mark.parametrize("frozen", ["text", "html"], indirect=True)
def test_frozen_evaluator_accepts_alias_root_and_cleans_real_native_runtime(frozen):
    completed = evaluate(frozen)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    report = json.loads(completed.stdout)
    assert report["valid"] and report["metrics"]["exact_cases"] == report["metrics"]["total_cases"] == 1
    assert report["holdout_read"] is report["release_eligible"] is False
    assert report["model_calls"] == report["network_requests"] == 0
    assert_runtime_clean(frozen)
    assert "SECRET" not in (frozen / "train/corpus.json").read_text()
    assert "secret-holdout" not in (frozen / "train/corpus.json").read_text()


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
    assert list(frozen.parent.rglob("outside.txt")) == []
    assert_runtime_clean(frozen)


def rewrite_bundle(path, edit):
    with zipfile.ZipFile(path) as archive:
        rows = [(item, edit(item.filename, archive.read(item))) for item in archive.infolist()]
    updated = path.with_suffix(".updated.zip")
    with zipfile.ZipFile(updated, "x") as archive:
        for item, data in rows:
            if data is not None:
                archive.writestr(item, data)
    updated.replace(path)


@pytest.mark.parametrize("failure", ["missing", "broken"])
def test_native_dependency_failures_remain_infrastructure_errors_and_cleanup(frozen, failure):
    def edit(name, data):
        if failure == "missing" and (name.startswith("re2/") or name.startswith("google_re2.libs/")):
            return None
        if failure == "broken" and name.startswith("re2/") and name.endswith((".so", ".pyd")):
            return b"synthetic invalid native binary"
        return data
    rewrite_bundle(frozen / "dependencies.zip", edit)
    completed = evaluate(frozen)
    assert completed.returncode != 0
    error = completed.stderr.decode(errors="replace")
    assert "frozen parser worker failed" in error
    assert "outside its frozen runtime" in error or "ImportError" in error or "ModuleNotFoundError" in error
    assert_runtime_clean(frozen)
    assert not list((frozen.parent / "output").rglob("training-check.json"))


def test_worker_scope_refusal_is_invalid_candidate_and_cleans_native_runtime(frozen):
    candidate = frozen.parent / "candidate/candidate_rule.json"
    spec = json.loads(candidate.read_bytes())
    spec["scope"]["origin_family"] = "unreviewed-family"
    candidate.write_bytes(canonical(spec))
    completed = evaluate(frozen)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    report = json.loads(completed.stdout)
    assert report["valid"] is False and report["status"] == "completed" and "scope" in report["error"]
    assert_runtime_clean(frozen)


def test_network_guard_is_installed_inside_native_worker(frozen):
    appended = b'''
_original_training_check = training_check
def training_check(*args, **kwargs):
    import socket
    try:
        socket.create_connection(("127.0.0.1", 1), timeout=0.01)
    except RuntimeError as exc:
        assert "cannot open network connections" in str(exc)
    else:
        raise AssertionError("native evaluator worker allowed a connection")
    return _original_training_check(*args, **kwargs)
'''
    rewrite_bundle(frozen / "engine.zip", lambda name, data: data + appended
                   if name == "creeperman/parser_factory/workbench.py" else data)
    completed = evaluate(frozen)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    report = json.loads(completed.stdout)
    assert report["valid"] is False and report["error"] == "network attempted while scoring the candidate"
    assert report["network_requests"] == 0 and report["holdout_read"] is False
    assert_runtime_clean(frozen)


def test_parent_interruption_kills_and_reaps_loaded_native_worker_before_cleanup(frozen):
    appended = b'''
import re2, time
from pathlib import Path
(Path(__file__).resolve().parents[2] / "native-ready").write_text("loaded", encoding="utf-8")
while True:
    time.sleep(1)
'''
    rewrite_bundle(frozen / "engine.zip", lambda name, data: data + appended
                   if name == "creeperman/parser_factory/workbench.py" else data)
    completed = evaluate(frozen, interrupt=True)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    assert json.loads(completed.stdout) == {"interrupted": True, "child_reaped": True}
    assert_runtime_clean(frozen)
