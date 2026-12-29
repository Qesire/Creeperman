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
