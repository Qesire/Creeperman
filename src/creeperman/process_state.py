"""Inspect owned process identities without sending signals on Windows."""
import os
from pathlib import Path


def process_identity(pid):
    if type(pid) is not int or pid <= 0:
        return None
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.GetProcessTimes.argtypes = (wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4))
        kernel.GetProcessTimes.restype = wintypes.BOOL
        kernel.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel.GetExitCodeProcess.restype = wintypes.BOOL
        kernel.QueryFullProcessImageNameW.argtypes = (wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR,
                                                     ctypes.POINTER(wintypes.DWORD))
        kernel.QueryFullProcessImageNameW.restype = wintypes.BOOL
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = kernel.OpenProcess(0x1000, False, pid)
        if not handle:
            return None
        try:
            code = wintypes.DWORD()
            if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)) or code.value != 259:
                return None
            times = [wintypes.FILETIME() for _ in range(4)]
            if not kernel.GetProcessTimes(handle, *[ctypes.byref(value) for value in times]):
                return None
            length = wintypes.DWORD(32768)
            image = ctypes.create_unicode_buffer(length.value)
            if not kernel.QueryFullProcessImageNameW(handle, 0, image, ctypes.byref(length)):
                return None
            created = times[0].dwLowDateTime | times[0].dwHighDateTime << 32
            return {"pid": pid, "exe": image.value, "start_id": str(created),
                    "ticks": str(created + 504911232000000000)}
        finally:
            kernel.CloseHandle(handle)
    try:
        proc = Path("/proc") / str(pid)
        fields = (proc / "stat").read_text().rsplit(") ", 1)[1].split()
        if fields[0] == "Z":
            return None
        return {"pid": pid, "exe": os.readlink(proc / "exe"), "start_id": fields[19]}
    except (OSError, IndexError):
        return None


def process_running(record):
    """Match a saved start identity, so PID reuse is not mistaken for our service."""
    if not isinstance(record, dict):
        return False
    current = process_identity(record.get("pid"))
    if current is None:
        return False
    field = "start_id" if "start_id" in record else "ticks"
    return (field in record and str(record[field]) == current.get(field)
            and os.path.normcase(str(record.get("exe"))) == os.path.normcase(current["exe"]))
