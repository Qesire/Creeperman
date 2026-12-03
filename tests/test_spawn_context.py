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


def _assert_detached_parent_console(observation):
    # ConPTY may return a message-queue HWND. Its zero-area proxy can have
    # WS_VISIBLE or be minimized: IsWindowVisible alone is not a desktop-popup
    # test. Accept only that known proxy without a displayed, nonempty window;
    # an ordinary console still fails, including a currently hidden one.
    # https://learn.microsoft.com/windows/console/getconsolewindow
    # Microsoft Terminal: src/interactivity/base/InteractivityFactory.cpp,
    # CreatePseudoWindow / SetVisibility.
    if observation["handle"] == 0:
        assert observation["visible"] is False, observation
        return
    assert observation["class_name"] == "PseudoConsoleWindow", observation
    left, top, right, bottom = observation["rect"]
    assert (not observation["visible"] or observation["minimized"]
            or right <= left or bottom <= top), observation


@pytest.mark.parametrize("handle,class_name,visible,minimized,rect,accepted", [
    (0, None, False, False, None, True),
    (123, "PseudoConsoleWindow", False, False, (0, 0, 0, 0), True),
    (123, "PseudoConsoleWindow", True, False, (0, 0, 0, 0), True),
    (123, "PseudoConsoleWindow", True, True, (-32000, -32000, -31840, -31969), True),
    (123, "PseudoConsoleWindow", True, False, (0, 0, 800, 600), False),
    (123, "ConsoleWindowClass", False, False, (0, 0, 800, 600), False),
    (123, "ConsoleWindowClass", True, False, (0, 0, 800, 600), False),
    (123, "ConsoleWindowClass", True, True, (-32000, -32000, -31840, -31969), False),
    (123, "UnexpectedWindow", False, False, (0, 0, 0, 0), False),
], ids=["no-console", "hidden-conpty", "zero-area-conpty", "minimized-conpty",
        "displayed-pseudo-window", "hidden-real-console", "visible-real-console",
        "minimized-real-console", "unknown-window"])
def test_detached_parent_console_observation_distinguishes_conpty(
        handle, class_name, visible, minimized, rect, accepted):
    observation = {"handle": handle, "class_name": class_name, "visible": visible,
                   "minimized": minimized, "rect": rect}
    if accepted:
        _assert_detached_parent_console(observation)
    else:
        with pytest.raises(AssertionError):
            _assert_detached_parent_console(observation)


@pytest.mark.skipif(sys.platform != "win32", reason="native Windows detached process and console handles")
def test_detached_parent_runs_twelve_tasks_on_four_workers_without_consoles(tmp_path):
    script = tmp_path / "detached_pool.py"
    report = tmp_path / "result.json"
    log = tmp_path / "detached.log"
    script.write_text(textwrap.dedent('''\
        from concurrent.futures import ProcessPoolExecutor
        import ctypes
        from ctypes import wintypes
        import json
        import multiprocessing
        from pathlib import Path
        import os
        import sys
        import _winapi
        from multiprocessing.popen_spawn_win32 import Popen
        from creeperman.spawn_context import spawn_context

        def console():
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            user32 = ctypes.WinDLL("user32", use_last_error=True)
            function = kernel32.GetConsoleWindow
            function.argtypes = []
            function.restype = ctypes.c_void_p
            handle = int(function() or 0)
            if not handle:
                return {"handle": 0, "class_name": None, "visible": False,
                        "minimized": False, "rect": None}
            class_name = ctypes.create_unicode_buffer(256)
            get_class = user32.GetClassNameW
            get_class.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_wchar), ctypes.c_int]
            get_class.restype = ctypes.c_int
            if not get_class(handle, class_name, len(class_name)):
                raise ctypes.WinError(ctypes.get_last_error())
            is_visible = user32.IsWindowVisible
            is_visible.argtypes = [ctypes.c_void_p]
            is_visible.restype = ctypes.c_int
            is_iconic = user32.IsIconic
            is_iconic.argtypes = [ctypes.c_void_p]
            is_iconic.restype = ctypes.c_int
            get_rect = user32.GetWindowRect
            get_rect.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.RECT)]
            get_rect.restype = ctypes.c_int
            rect = wintypes.RECT()
            if not get_rect(handle, ctypes.byref(rect)):
                raise ctypes.WinError(ctypes.get_last_error())
            return {"handle": handle, "class_name": class_name.value,
                    "visible": bool(is_visible(handle)), "minimized": bool(is_iconic(handle)),
                    "rect": [rect.left, rect.top, rect.right, rect.bottom]}

        def initialize(barrier):
            global ready
            ready = barrier

        def calculate(number):
            if number < 4:
                ready.wait(timeout=30)
            return {"square": number * number, "pid": os.getpid(), "console": console()}

        if __name__ == "__main__":
            multiprocessing.freeze_support()
            parent_console = console()
            context = spawn_context()
            assert Popen.__init__.__globals__["_winapi"] is _winapi
            with ProcessPoolExecutor(4, mp_context=context, initializer=initialize,
                                     initargs=(context.Barrier(4),)) as pool:
                results = list(pool.map(calculate, range(12), timeout=45))
            assert Popen.__init__.__globals__["_winapi"] is _winapi
            Path(sys.argv[1]).write_text(json.dumps({"parent_console": parent_console,
                "parent_console_after": console(), "results": results}), encoding="utf-8")
        '''), encoding="utf-8")
    # Reproduce node_supervisor's creation flags. The runner still determines
    # the host session; this does not claim coverage of an unattended desktop.
    with log.open("wb") as output:
        result = subprocess.run([sys.executable, str(script), str(report)],
            stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
            creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
            timeout=90)
    assert result.returncode == 0, log.read_text(encoding="utf-8", errors="replace")
    result = json.loads(report.read_text(encoding="utf-8"))
    _assert_detached_parent_console(result["parent_console"])
    _assert_detached_parent_console(result["parent_console_after"])
    assert [row["square"] for row in result["results"]] == [n * n for n in range(12)]
    assert len({row["pid"] for row in result["results"]}) == 4
    # CREATE_NO_WINDOW is the stronger worker contract. Do not apply the
    # detached parent's ConPTY allowance to pool workers.
    assert all(row["console"]["handle"] == 0 for row in result["results"]), result
