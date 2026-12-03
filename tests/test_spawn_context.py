"""Isolated creation flags and native detached-parent worker regression."""
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import json
import multiprocessing
import subprocess
import sys
import textwrap
from types import FunctionType

import pytest

from creeperman.spawn_context import (CREATE_NO_WINDOW, _WindowlessWinAPI,
                                     _windowless_constructor, spawn_context)


def _square(value):
    return value * value


def test_context_keeps_spawn_and_real_pool_results():
    context = spawn_context()
    assert context.get_start_method() == "spawn"
    if sys.platform != "win32":
        assert context is multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(2, mp_context=context) as pool:
        assert list(pool.map(_square, range(8))) == [n * n for n in range(8)]


def _constructor_template(self, flags=0, *, marker="retained"):
    self.result = _winapi.CreateProcess(  # resolved only in the private test namespace
        "python.exe", "unchanged command", None, None, False, flags,
        marker, None, None)


def test_private_constructor_preserves_other_flags_and_never_patches_shared_api():
    class WinAPI:
        sentinel = object()

        def CreateProcess(self, *arguments):
            return arguments

    api = WinAPI()
    constructor = FunctionType(_constructor_template.__code__, {"_winapi": api},
                               _constructor_template.__name__, (0,))
    constructor.__kwdefaults__ = {"marker": "retained"}
    private = _windowless_constructor(constructor)
    assert constructor.__globals__["_winapi"] is api
    assert private.__globals__["_winapi"].sentinel is api.sentinel
    assert private.__defaults__ == constructor.__defaults__
    assert private.__kwdefaults__ == constructor.__kwdefaults__

    def invoke(which, flags):
        target = type("Process", (), {})()
        which(target, flags)
        return target.result

    # Simultaneously starting an ordinary process must not inherit our flag.
    with ThreadPoolExecutor(4) as threads:
        results = list(threads.map(lambda item: invoke(*item),
                                   [(constructor, 0), (private, 0),
                                    (constructor, 0x400), (private, 0x400)]))
    assert [row[5] for row in results] == [0, CREATE_NO_WINDOW, 0x400, 0x400 | CREATE_NO_WINDOW]
    assert all(row[:5] == results[0][:5] and row[6:] == results[0][6:] for row in results)
    assert constructor.__globals__["_winapi"] is api


def test_create_process_failure_is_not_masked():
    failure = OSError("native creation failed")
    class WinAPI:
        def CreateProcess(self, *arguments):
            raise failure
    with pytest.raises(OSError) as caught:
        _WindowlessWinAPI(WinAPI()).CreateProcess("python.exe", "", None, None,
            False, 0, None, None, None)
    assert caught.value is failure


def test_changed_stdlib_constructor_fails_explicitly():
    with pytest.raises(RuntimeError, match="unsupported Windows"):
        _windowless_constructor(lambda self, process: None)


@pytest.mark.skipif(sys.platform != "win32", reason="native Windows detached process and console handles")
def test_detached_parent_runs_twelve_tasks_on_four_workers_without_consoles(tmp_path):
    script = tmp_path / "detached_pool.py"
    report = tmp_path / "result.json"
    log = tmp_path / "detached.log"
    script.write_text(textwrap.dedent('''\
        from concurrent.futures import ProcessPoolExecutor
        import ctypes
        import json
        import multiprocessing
        from pathlib import Path
        import os
        import sys
        import _winapi
        from multiprocessing.popen_spawn_win32 import Popen
        from creeperman.spawn_context import spawn_context

        def console():
            function = ctypes.windll.kernel32.GetConsoleWindow
            function.argtypes = []
            function.restype = ctypes.c_void_p
            return int(function() or 0)

        def initialize(barrier):
            global ready
            ready = barrier

        def calculate(number):
            if number < 4:
                ready.wait(timeout=30)
            return {"square": number * number, "pid": os.getpid(), "console": console()}

        if __name__ == "__main__":
            multiprocessing.freeze_support()
            context = spawn_context()
            assert Popen.__init__.__globals__["_winapi"] is _winapi
            with ProcessPoolExecutor(4, mp_context=context, initializer=initialize,
                                     initargs=(context.Barrier(4),)) as pool:
                results = list(pool.map(calculate, range(12), timeout=45))
            assert Popen.__init__.__globals__["_winapi"] is _winapi
            Path(sys.argv[1]).write_text(json.dumps({"parent_console": console(),
                "results": results}), encoding="utf-8")
        '''), encoding="utf-8")
    # This reproduces node_supervisor's detached parent, rather than relying on
    # the CI runner's own console/session configuration.
    with log.open("wb") as output:
        result = subprocess.run([sys.executable, str(script), str(report)],
            stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
            creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
            timeout=90)
    assert result.returncode == 0, log.read_text(encoding="utf-8", errors="replace")
    result = json.loads(report.read_text(encoding="utf-8"))
    assert result["parent_console"] == 0
    assert [row["square"] for row in result["results"]] == [n * n for n in range(12)]
    assert len({row["pid"] for row in result["results"]}) == 4
    assert all(row["console"] == 0 for row in result["results"])
