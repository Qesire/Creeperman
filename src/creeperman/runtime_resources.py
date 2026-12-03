"""Capacity from the process's CPU and memory allocation, with explicit overrides."""
import math
import os
from pathlib import Path


def cpu_capacity():
    counts = [getattr(os, "process_cpu_count", os.cpu_count)() or 1]
    if hasattr(os, "sched_getaffinity"):
        try:
            counts.append(len(os.sched_getaffinity(0)))
        except OSError:
            pass
    # cgroup v2 and v1 quotas can be smaller than the affinity mask in a VM/container.
    try:
        quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if quota != "max":
            counts.append(max(1, math.ceil(int(quota) / int(period))))
    except (OSError, ValueError, ZeroDivisionError):
        try:
            quota = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").read_text())
            period = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us").read_text())
            if quota > 0 and period > 0:
                counts.append(max(1, math.ceil(quota / period)))
        except (OSError, ValueError):
            pass
    return max(1, min(counts))


def available_memory():
    """Best-effort available bytes, including a Linux cgroup memory limit."""
    limits = []
    if os.name == "nt":
        try:
            import ctypes
            class MemoryStatus(ctypes.Structure):
                _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong),
                            *[(name, ctypes.c_ulonglong) for name in
                              ("total_phys", "avail_phys", "total_page", "avail_page", "total_virtual", "avail_virtual", "avail_extended")]]
            status = MemoryStatus()
            status.length = ctypes.sizeof(status)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
                limits.append(status.avail_phys)
        except (AttributeError, OSError):
            pass
    else:
        try:
            values = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
            limits.append(int(values["MemAvailable"].split()[0]) * 1024)
        except (OSError, KeyError, ValueError):
            pass
        try:
            limit = Path("/sys/fs/cgroup/memory.max").read_text().strip()
            used = int(Path("/sys/fs/cgroup/memory.current").read_text())
            if limit != "max":
                limits.append(max(1, int(limit) - used))
        except (OSError, ValueError):
            pass
    return min(limits) if limits else None


def parser_slots(value=None):
    return parser_capacity(value)["parser_slots"]


def process_resident_bytes():
    """Observe this interpreter's resident size to estimate another parser process."""
    if os.name != "nt":
        try:
            return int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        except (OSError, ValueError, IndexError):
            return None
    try:
        import ctypes
        from ctypes import wintypes
        class ProcessMemory(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("faults", wintypes.DWORD),
                        *[(name, ctypes.c_size_t) for name in ("peak", "working", "pool_peak", "pool", "nonpaged_peak",
                                                              "nonpaged", "pagefile", "pagefile_peak")]]
        kernel = ctypes.WinDLL("kernel32")
        psapi = ctypes.WinDLL("psapi")
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        psapi.GetProcessMemoryInfo.argtypes = (wintypes.HANDLE, ctypes.POINTER(ProcessMemory), wintypes.DWORD)
        psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
        value = ProcessMemory()
        value.cb = ctypes.sizeof(value)
        if psapi.GetProcessMemoryInfo(kernel.GetCurrentProcess(), ctypes.byref(value), value.cb):
            return value.working
    except (AttributeError, OSError):
        pass
    return None


def parser_capacity(value=None):
    if value is not None and (type(value) is not int or value < 1):
        raise ValueError("parser workers must be a positive integer or null for automatic capacity")
    cpus, memory, resident = cpu_capacity(), available_memory(), process_resident_bytes()
    # Reserve half the currently available allocation for the OS, baseline cache,
    # fetching and transfers. Each parser estimates one interpreter plus the
    # protocol's 8 MiB input and 24 MiB output envelope. Explicit slots override it.
    per_parser = (resident if resident is not None else 32 * 1024**2) + 32 * 1024**2
    budget = memory // 2 if memory is not None else None
    automatic = min(cpus, max(1, budget // per_parser)) if budget is not None else cpus
    process_limit = None
    if os.name == "nt":
        from concurrent.futures import process
        process_limit = process._MAX_WINDOWS_WORKERS
        if value is not None and value > process_limit:
            raise ValueError(f"this Python process-pool backend allows at most {process_limit} workers on Windows; use separate disk services for more")
        automatic = min(automatic, process_limit)
    return {"parser_slots": automatic if value is None else value, "cpu_capacity": cpus,
            "available_memory_bytes": memory, "parser_memory_budget_bytes": budget,
            "observed_interpreter_bytes": resident, "estimated_bytes_per_parser": per_parser,
            "slots_explicit": value is not None, "process_pool_limit": process_limit}
