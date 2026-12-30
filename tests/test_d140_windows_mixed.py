import importlib.util
import os
from pathlib import Path

import pytest

from creeperman.d140.common import decode


spec = importlib.util.spec_from_file_location("windows_mixed",
    Path(__file__).parents[1] / "scripts/d140/windows_mixed.py")
mixed = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixed)


def completed():
    return dict(slot=1, at=1, task_id="f"*64, attempt_id="a"*32, state="complete", late=False,
                accepted=["c"*64], cost=dict(requests=1, bytes=10))


def watch(root):
    (root/"watch").mkdir()
    file = completed()["task_id"] + ".json"
    (root/"watch"/file).touch()
    return root / "deposits" / file


@pytest.mark.skipif(os.name != "nt", reason="only Windows denies replacement on open read handles")
def test_live_reader_keeps_old_heartbeat_while_business_receipt_survives(tmp_path, capsys):
    activity = mixed.Activity(tmp_path, "b"*64)
    deposit = watch(tmp_path)
    activity.flush(dict(state="starting"))
    path = tmp_path / "activity.json"
    with path.open("rb") as reader:
        activity.last = 0
        activity(completed())
        assert decode(reader.read())["last"]["state"] == "starting"
        assert decode(deposit.read_bytes())["out"]["attempt_id"] == completed()["attempt_id"]
        assert "WinError" in capsys.readouterr().err
        assert not list(tmp_path.glob("*.part"))
    activity.flush(dict(state="working"))
    current = decode(path.read_bytes())
    assert current["last"]["state"] == "working"
    assert current["heartbeat_conflicts"] == current["sample"] == current["requests"] == 1
    next_row = dict(completed(),task_id="7"*64,attempt_id="8"*32,slot=2)
    next_file = next_row["task_id"]+".json"
    (tmp_path/"watch"/next_file).touch()
    activity.last = 0
    activity(next_row)
    assert decode((deposit.parent/next_file).read_bytes())["out"]["attempt_id"] == next_row["attempt_id"]
    current = decode(path.read_bytes())
    assert current["sample"] == current["requests"] == current["used_slots"] == 2
    assert current["heartbeat_conflicts"] == 1


def conflict(code):
    error = PermissionError("access denied")
    error.winerror = code
    raise error


def test_transient_retry_and_persistent_sharing_warning(monkeypatch, capsys):
    delays, steps = [], []
    monkeypatch.setattr(mixed.time, "sleep", delays.append)

    def transient():
        steps.append(1)
        if len(steps) < 3:
            conflict(32)

    assert mixed._diagnostic(transient, "activity.json") and len(steps) == 3
    assert not mixed._diagnostic(lambda: conflict(33), "activity.jsonl")
    assert len(delays) == 5 and sum(delays) < .5
    assert "activity.jsonl" in capsys.readouterr().err
    with pytest.raises(PermissionError):
        mixed._diagnostic(lambda: conflict(112), "activity.json")


def test_receipt_failure_does_not_use_heartbeat_retry(tmp_path, monkeypatch):
    activity = mixed.Activity(tmp_path, "b"*64)
    deposit = watch(tmp_path)
    paths = []

    def fail(path, obj):
        paths.append(path)
        conflict(5)

    monkeypatch.setattr(mixed, "save", fail)
    with pytest.raises(PermissionError):
        activity(completed())
    assert paths == [deposit] and not deposit.exists()


def test_replayed_deposit_cannot_be_replaced(tmp_path):
    activity = mixed.Activity(tmp_path, "b"*64)
    deposit = watch(tmp_path)
    activity(completed())
    saved = deposit.read_bytes()
    activity(completed())
    with pytest.raises(ValueError, match="conflicting deposit"):
        activity(dict(completed(), attempt_id="9"*32))
    assert deposit.read_bytes() == saved


def test_current_worker_check_starts_without_previous_launcher_or_pulse(tmp_path):
    """A disposable release tree with only the declared Python modules and wheel assets."""
    import shutil
    import subprocess
    import sys
    import tomllib
    import zipfile
    from creeperman.d140 import native
    from creeperman.d140.common import save, sha
    from creeperman.d140.outbox import Outbox

    root = Path(__file__).resolve().parents[1]
    installed, wheel = tmp_path/"installed", tmp_path/"fixture.whl"
    package = root/"src/creeperman"
    settings = tomllib.loads((root/"pyproject.toml").read_text(encoding="utf8"))["tool"]["setuptools"]
    modules = list(package.rglob("*.py"))
    resources = [file for name,patterns in settings["package-data"].items() for pattern in patterns
                 for file in (root/"src"/Path(*name.split("."))).glob(pattern)]
    with zipfile.ZipFile(wheel,"x") as z:
        for src in modules + resources:
            relative = src.relative_to(root/"src")
            target = installed/relative
            target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(src,target)
            z.write(target,relative.as_posix())
        for directory,files in settings["data-files"].items():
            for name in files:
                src = root/name
                target = installed/directory/src.name
                target.parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(src,target)
                z.write(target,"creeperman-0.2.0.data/data/"+directory+"/"+src.name)
    package_info = installed/"creeperman-0.2.0.dist-info"
    package_info.mkdir()
    (package_info/"METADATA").write_text("Name: creeperman\nVersion: 0.2.0\n",encoding="utf8")
    (package_info/"RECORD").write_text("share/creeperman/scripts/d139/autosupply61/SHA256SUMS,,\n",encoding="utf8")
    launcher = tmp_path/"windows_mixed.py"
    shutil.copyfile(Path(mixed.__file__), launcher)
    cfg, original, staged = tmp_path/"worker.json", tmp_path/"journal/original.json", tmp_path/"staged.json"
    pin = sha(wheel)
    token = tmp_path/"fixture.token"
    token.write_bytes(b"synthetic-offline-check")
    cap = "periodical"
    parser = native.version(cap)
    adapter = native.adapter(dict(format=cap,parser_version=parser))
    settings = dict(role="worker",node_id="synthetic-worker",data_kind="recorded",push=True,capabilities=[cap],
                    baseline_authority="b"*64,baseline_index="unused",state=str(tmp_path/"state"),
                    control=dict(origin="https://offline.invalid",token_file=str(token)))
    save(cfg,settings)
    save(original,dict(settings,state=str(original.parent/"state")))
    save(tmp_path/"journal-transfer.json",dict(previous=sha(original),transfer=True))
    save(staged,dict(sha256=pin,modules=len(modules),adapters={adapter:parser}))
    Outbox(tmp_path/"state",settings["node_id"],settings["data_kind"],soft=1000,hard=2000,reserve=0)
    # No inherited PYTHONPATH or launcher directories. Check mode must not
    # claim work or even create a control connection.
    bootstrap = """
import runpy,sys
from pathlib import Path
def offline(event,args):
    if event in ('socket.connect','socket.getaddrinfo'):
        raise AssertionError('network in offline worker check')
sys.addaudithook(offline)
sys.path.insert(0, str(Path('installed').resolve()))
runpy.run_path('windows_mixed.py',run_name='__main__')
"""
    args = [sys.executable,"-IB","-c",bootstrap,"check","--config",str(cfg),"--original",str(original),
            "--wheel",str(wheel),"--staged",str(staged),"--release",pin,
            "--authority",settings["baseline_authority"],"--config-sha256",sha(cfg),"--token-sha256",sha(token)]
    result = subprocess.run(args,cwd=tmp_path,capture_output=True,text=True,timeout=90)
    assert result.returncode == 0, result.stderr
    assert "verified Windows worker "+pin[:12] in result.stdout
    assert not (tmp_path/"activity.json").exists()
