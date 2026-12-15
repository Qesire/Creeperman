"""The node launcher uses -m, while helpers import the package directly."""
import runpy
import sys

import pytest

from creeperman import source_worker


@pytest.mark.filterwarnings("ignore:.*creeperman.source_worker.*found in sys.modules:RuntimeWarning")
def test_worker_cli_and_helpers_share_exception_types(monkeypatch):
    # --help exercises the actual CLI without opening a journal or a network
    # connection. Its SystemExit retains the globals that dispatch work().
    monkeypatch.setattr(sys, "argv", ["creeperman.source_worker", "--help"])
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_module("creeperman.source_worker", run_name="__main__", alter_sys=True)
    assert exit_info.value.code == 0
    entry = next(frame for frame in exit_info.traceback if frame.name == "main")
    worker_globals = entry.frame.f_globals["work"].__globals__
    for name in ("SourceRecovery", "InspectionPaused", "RetryLater", "SourceFailure", "WorkStopped", "WorkYielded"):
        assert worker_globals[name] is getattr(source_worker, name)
