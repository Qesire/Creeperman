"""Spawn pool workers without opening a console on Windows.

``multiprocessing`` deliberately exposes contexts to libraries, but its Windows
Popen constructor does not expose CreateProcess flags.  Give just our context's
Popen constructor a private WinAPI proxy.  Its remaining implementation is the
running Python's own constructor, including virtual-environment handling,
reduction, handle lifetime and future fixes.  No process-wide module or function
is patched, so unrelated subprocesses and ordinary spawn contexts keep their
original behavior.
"""
from __future__ import annotations

from functools import update_wrapper
import multiprocessing
import sys
from types import FunctionType


CREATE_NO_WINDOW = 0x08000000


class _WindowlessWinAPI:
    def __init__(self, winapi):
        self._winapi = winapi

    def __getattr__(self, name):
        return getattr(self._winapi, name)

    def CreateProcess(self, application_name, command_line, proc_attrs,
                      thread_attrs, inherit_handles, creation_flags,
                      env_mapping, current_directory, startup_info):
        return self._winapi.CreateProcess(
            application_name, command_line, proc_attrs, thread_attrs,
            inherit_handles, creation_flags | CREATE_NO_WINDOW,
            env_mapping, current_directory, startup_info)


def _windowless_constructor(constructor):
    """Reuse CPython's spawn constructor with one local global substituted."""
    namespace = constructor.__globals__.copy()
    if "_winapi" not in namespace or "_winapi" not in constructor.__code__.co_names:
        raise RuntimeError("unsupported Windows multiprocessing spawn constructor")
    namespace["_winapi"] = _WindowlessWinAPI(namespace["_winapi"])
    result = FunctionType(constructor.__code__, namespace, constructor.__name__,
                          constructor.__defaults__, constructor.__closure__)
    result.__kwdefaults__ = constructor.__kwdefaults__
    return update_wrapper(result, constructor)


if sys.platform == "win32":
    from multiprocessing.context import SpawnContext, SpawnProcess
    from multiprocessing.popen_spawn_win32 import Popen

    class _WindowlessPopen(Popen):
        __init__ = _windowless_constructor(Popen.__init__)

    class _WindowlessProcess(SpawnProcess):
        @staticmethod
        def _Popen(process_obj):
            return _WindowlessPopen(process_obj)

    class _WindowlessContext(SpawnContext):
        Process = _WindowlessProcess

    _CONTEXT = _WindowlessContext()


def spawn_context():
    """A Windows console-free context; ordinary spawn on other platforms."""
    return _CONTEXT if sys.platform == "win32" else multiprocessing.get_context("spawn")
