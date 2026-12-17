#!/usr/bin/env python3
"""Bounded, read-only Linux pressure sampling for Creeperman operators.

Reads /proc and optionally cgroup v2 only. Does not read source code, process
environments, credentials, command lines, or databases. Does not change services,
leases, caches, kernel settings, or concurrency. All rates use measured elapsed
time, and PID reuse/counter decreases produce unknown rates rather than zeros.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import errno
import json
import math
import os
from pathlib import Path, PurePosixPath
import sys
import time


VERSION = "1.0"
CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
MAX_FILE_BYTES = 131072
MAX_PROCESSES = 1024
MAX_CGROUPS = 32


def read_text(path: Path, errors: dict, key: str):
    """Return None on inaccessible/truncated input; never replace it with zero."""
    try:
        with path.open("rb") as stream:
            data = stream.read(MAX_FILE_BYTES + 1)
        if len(data) > MAX_FILE_BYTES:
            errors[key] = "read_limit_exceeded"
            return None
        return data.decode("utf-8", errors="replace")
    except OSError as exc:
        if exc.errno in (errno.EACCES, errno.EPERM):
            errors[key] = "permission_denied"
        elif exc.errno in (errno.ENOENT, errno.ESRCH):
            errors[key] = "not_found_or_process_exited"
        else:
            errors[key] = "os_error_%s" % exc.errno
        return None


def parse_key_values(text):
    result = {}
    if text is None:
        return result
    for line in text.splitlines():
        parts = line.replace(":", " ", 1).split()
        if len(parts) >= 2:
            try:
                result[parts[0]] = int(parts[1])
            except ValueError:
                pass
    return result


def kib(values, key):
    value = values.get(key)
    return value * 1024 if value is not None else None


def parse_cpu(text):
    if text is None:
        return None
    for line in text.splitlines():
        fields = line.split()
        if fields and fields[0] == "cpu" and len(fields) >= 9:
            try:
                return dict(zip(CPU_FIELDS, (int(v) for v in fields[1:9])))
            except ValueError:
                return None
    return None


def parse_psi(text):
    if text is None:
        return None
    result = {}
    try:
        for line in text.splitlines():
            parts = line.split()
            if parts and parts[0] in ("some", "full"):
                row = {}
                for token in parts[1:]:
                    key, value = token.split("=", 1)
                    row[key] = int(value) if key == "total" else float(value)
                if "total" not in row or not all(math.isfinite(v) for v in row.values()):
                    return None
                result[parts[0]] = row
    except (ValueError, OverflowError):
        return None
    return result or None


def parse_process_stat(text):
    if text is None:
        return None
    # comm may itself contain spaces or parentheses; /proc/PID/stat encloses it.
    end = text.rfind(")")
    start = text.find("(")
    if start < 0 or end <= start:
        return None
    try:
        pid = int(text[:start].strip())
        fields = text[end + 1:].split()  # index 0 is field 3 (state).
        return {
            "pid": pid,
            "comm": text[start + 1:end],
            "state": fields[0],
            "ppid": int(fields[1]),
            "cpu_ticks": int(fields[11]) + int(fields[12]),
            "start_ticks": int(fields[19]),
        }
    except (ValueError, IndexError):
        return None


def unified_cgroup(text):
    if text is None:
        return None
    for line in text.splitlines():
        if line.startswith("0::"):
            path = line[3:]
            if path.startswith("/") and ".." not in PurePosixPath(path).parts:
                return path
    return None


def counter_delta(old, new):
    if old is None or new is None:
        return None
    if new < old:
        return None
    return new - old


def rate(old, new, seconds):
    value = counter_delta(old, new)
    return round(value / seconds, 6) if value is not None and seconds > 0 else None


def cpu_delta(old, new):
    empty = {"execution_pct": None, "idle_pct": None, "iowait_pct": None, "steal_pct": None}
    if old is None or new is None:
        return dict(empty, reason="missing_or_malformed_snapshot")
    deltas = {k: counter_delta(old.get(k), new.get(k)) for k in CPU_FIELDS}
    if any(v is None for v in deltas.values()):
        return dict(empty, reason="missing_counter_or_counter_decreased")
    total = sum(deltas.values())
    if total <= 0:
        return dict(empty, reason="no_cpu_ticks_elapsed")
    execution = sum(deltas[k] for k in ("user", "nice", "system", "irq", "softirq"))
    return {
        "execution_pct": round(100 * execution / total, 6),
        "idle_pct": round(100 * deltas["idle"] / total, 6),
        "iowait_pct": round(100 * deltas["iowait"] / total, 6),
        "steal_pct": round(100 * deltas["steal"] / total, 6),
        "reason": None,
    }


def psi_delta(old, new, seconds):
    if old is None or new is None:
        return None
    return {
        kind: {
            "avg10_pct": row.get("avg10"),
            "avg60_pct": row.get("avg60"),
            "avg300_pct": row.get("avg300"),
            "total_stall_us": row.get("total"),
            "window_stall_pct": (
                None if rate(old.get(kind, {}).get("total"), row.get("total"), seconds) is None
                else round(rate(old.get(kind, {}).get("total"), row.get("total"), seconds) / 10000, 6)
            ),
        }
        for kind, row in new.items()
    }


def process_snapshot(proc_root, pid):
    base = proc_root / str(pid)
    errors = {}
    first = parse_process_stat(read_text(base / "stat", errors, "stat"))
    if first is None:
        return None
    status = parse_key_values(read_text(base / "status", errors, "status"))
    smaps = parse_key_values(read_text(base / "smaps_rollup", errors, "smaps_rollup"))
    io = parse_key_values(read_text(base / "io", errors, "io"))
    cg = unified_cgroup(read_text(base / "cgroup", errors, "cgroup"))
    last = parse_process_stat(read_text(base / "stat", errors, "stat_recheck"))
    if last is None or last["start_ticks"] != first["start_ticks"]:
        return None
    last.update({
        "sampled_monotonic": time.monotonic(),
        "rss_bytes": kib(status, "VmRSS"),
        "pss_bytes": kib(smaps, "Pss"),
        "swap_pss_bytes": kib(smaps, "SwapPss"),
        "vm_swap_bytes": kib(status, "VmSwap"),
        "io": {k: io.get(k) for k in ("read_bytes", "write_bytes", "cancelled_write_bytes")},
        "cgroup_v2": cg,
        "unit": next((p for p in reversed(PurePosixPath(cg).parts)
                      if p.endswith((".service", ".scope"))), None) if cg else None,
        "errors": errors,
    })
    return last


def parse_limit(text):
    if text is None:
        return {"bytes": None, "unlimited": None}
    value = text.strip()
    if value == "max":
        return {"bytes": None, "unlimited": True}
    try:
        number = int(value)
        if number < 0:
            raise ValueError
        return {"bytes": number, "unlimited": False}
    except ValueError:
        return {"bytes": None, "unlimited": None}


def parse_io_stat(text):
    if text is None:
        return None
    result = {}
    try:
        for line in text.splitlines():
            tokens = line.split()
            if not tokens:
                continue
            result[tokens[0]] = {k: int(v) for k, v in (t.split("=", 1) for t in tokens[1:])}
    except ValueError:
        return None
    return result


def cgroup_snapshot(root, cg):
    errors = {}
    base = root.joinpath(*PurePosixPath(cg).parts[1:])
    events_text = read_text(base / "memory.events", errors, "memory.events")

    def integer_file(name):
        text = read_text(base / name, errors, name)
        try:
            return int(text.strip()) if text is not None else None
        except ValueError:
            errors[name] = "malformed_integer"
            return None

    return {
        "path": cg,
        "sampled_monotonic": time.monotonic(),
        "memory_current_bytes": integer_file("memory.current"),
        "memory_swap_current_bytes": integer_file("memory.swap.current"),
        "memory_high": parse_limit(read_text(base / "memory.high", errors, "memory.high")),
        "memory_max": parse_limit(read_text(base / "memory.max", errors, "memory.max")),
        "memory_events": parse_key_values(events_text) if events_text is not None else None,
        "io_stat": parse_io_stat(read_text(base / "io.stat", errors, "io.stat")),
        "errors": errors,
    }


def snapshot(proc_root=Path("/proc"), cgroup_root=None):
    started = time.monotonic()
    errors = {}
    cpu = parse_cpu(read_text(proc_root / "stat", errors, "stat"))
    memory = parse_key_values(read_text(proc_root / "meminfo", errors, "meminfo"))
    vmstat = parse_key_values(read_text(proc_root / "vmstat", errors, "vmstat"))
    psi = {name: parse_psi(read_text(proc_root / "pressure" / name, errors, "pressure_" + name))
           for name in ("memory", "io")}
    system_at = time.monotonic()
    try:
        pids = sorted(int(p.name) for p in proc_root.iterdir() if p.name.isdecimal())
    except OSError as exc:
        pids = []
        errors["process_inventory"] = "os_error_%s" % exc.errno
    processes = {}
    for pid in pids[:MAX_PROCESSES]:
        proc = process_snapshot(proc_root, pid)
        if proc is not None:
            processes[pid] = proc
    groups = sorted({p["cgroup_v2"] for p in processes.values() if p["cgroup_v2"]})
    cgroups = ({g: cgroup_snapshot(cgroup_root, g) for g in groups[:MAX_CGROUPS]}
               if cgroup_root is not None else {})
    return {
        "started_monotonic": started,
        "system_sampled_monotonic": system_at,
        "finished_monotonic": time.monotonic(),
        "cpu": cpu,
        "memory": {k: kib(memory, k) for k in
                   ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree")},
        "vmstat": {k: vmstat.get(k) for k in ("pswpin", "pswpout")},
        "psi": psi,
        "processes": processes,
        "cgroups": cgroups,
        "coverage": {
            "processes_discovered": len(pids), "processes_attempted": min(len(pids), MAX_PROCESSES),
            "processes_sampled": len(processes), "processes_cap_reached": len(pids) > MAX_PROCESSES,
            "processes_with_pss": sum(p["pss_bytes"] is not None for p in processes.values()),
            "processes_with_io": sum(p["io"]["read_bytes"] is not None for p in processes.values()),
            "zombie_processes": sum(p["state"] == "Z" for p in processes.values()),
            "cgroups_discovered": len(groups), "cgroups_sampled": len(cgroups),
            "cgroups_cap_reached": cgroup_root is not None and len(groups) > MAX_CGROUPS,
        },
        "errors": errors,
    }


def process_delta(old, new, clock_ticks):
    row = {k: v for k, v in new.items() if k not in ("sampled_monotonic", "cpu_ticks", "io")}
    same = old is not None and old["start_ticks"] == new["start_ticks"]
    seconds = new["sampled_monotonic"] - old["sampled_monotonic"] if same else None
    row["identity_status"] = "stable" if same else ("new_pid" if old is None else "pid_reused")
    row["sample_interval_seconds"] = round(seconds, 6) if seconds is not None else None
    row["cpu_pct_one_logical_cpu"] = None
    row["io_total_bytes"] = new["io"]
    row["io_bytes_per_second"] = {k: None for k in new["io"]}
    row["counter_decreased"] = []
    if same and seconds > 0:
        cpu_rate = rate(old["cpu_ticks"], new["cpu_ticks"], seconds)
        row["cpu_pct_one_logical_cpu"] = round(cpu_rate * 100 / clock_ticks, 6) if cpu_rate is not None else None
        if new["cpu_ticks"] < old["cpu_ticks"]:
            row["counter_decreased"].append("cpu_ticks")
        for key, value in new["io"].items():
            old_value = old["io"].get(key)
            row["io_bytes_per_second"][key] = rate(old_value, value, seconds)
            if value is not None and old_value is not None and value < old_value:
                row["counter_decreased"].append(key)
    return row


def cgroup_delta(old, new):
    row = {k: v for k, v in new.items() if k != "sampled_monotonic"}
    seconds = new["sampled_monotonic"] - old["sampled_monotonic"] if old else None
    row["memory_event_deltas"] = (
        {key: counter_delta((old["memory_events"] or {}).get(key), value) if old else None
         for key, value in new["memory_events"].items()}
        if new["memory_events"] is not None else None
    )
    row["io_bytes_per_second"] = None
    if old and seconds > 0 and old["io_stat"] is not None and new["io_stat"] is not None:
        row["io_bytes_per_second"] = {
            dev: {key: rate(old["io_stat"].get(dev, {}).get(key), values.get(key), seconds)
                  for key in ("rbytes", "wbytes")}
            for dev, values in new["io_stat"].items()
        }
    return row


def report(first, second, top, page_size, clock_ticks, label):
    elapsed = second["system_sampled_monotonic"] - first["system_sampled_monotonic"]
    processes = {pid: process_delta(first["processes"].get(pid), p, clock_ticks)
                 for pid, p in second["processes"].items()}
    selectors = {
        "rss_bytes": lambda p: p["rss_bytes"],
        "pss_bytes": lambda p: p["pss_bytes"],
        "swap_pss_bytes": lambda p: p["swap_pss_bytes"],
        "vm_swap_bytes": lambda p: p["vm_swap_bytes"],
        "storage_read_bytes_per_second": lambda p: p["io_bytes_per_second"]["read_bytes"],
        "storage_write_bytes_per_second": lambda p: p["io_bytes_per_second"]["write_bytes"],
        "cpu_pct_one_logical_cpu": lambda p: p["cpu_pct_one_logical_cpu"],
    }
    ranks = {}
    for name, getter in selectors.items():
        eligible = (p for p in processes.values() if getter(p) is not None)
        ranks[name] = [p["pid"] for p in sorted(eligible, key=lambda p: (-getter(p), p["pid"]))[:top]]
    selected = sorted({pid for rows in ranks.values() for pid in rows})
    swap = {}
    for name in ("pswpin", "pswpout"):
        per_sec = rate(first["vmstat"][name], second["vmstat"][name], elapsed)
        swap[name + "_pages_per_second"] = per_sec
        swap[name + "_bytes_per_second"] = round(per_sec * page_size, 6) if per_sec is not None else None
        swap[name + "_counter_decreased"] = (
            second["vmstat"][name] < first["vmstat"][name]
            if first["vmstat"][name] is not None and second["vmstat"][name] is not None else None
        )
    return {
        "schema": "creeperman-pressure-probe/" + VERSION,
        "label": label,
        "completed_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(elapsed, 6),
        "snapshot_scan_seconds": [round(s["finished_monotonic"] - s["started_monotonic"], 6)
                                  for s in (first, second)],
        "cpu": cpu_delta(first["cpu"], second["cpu"]),
        "memory_bytes": {"first": first["memory"], "second": second["memory"]},
        "swap_activity": swap,
        "pressure": {k: psi_delta(first["psi"][k], second["psi"][k], elapsed)
                     for k in ("memory", "io")},
        "coverage": {"first": first["coverage"], "second": second["coverage"],
                     "not_present_in_second_snapshot": len(set(first["processes"]) - set(second["processes"]))},
        "system_read_errors": {"first": first["errors"], "second": second["errors"]},
        "top_rankings": ranks,
        "processes": [processes[pid] for pid in selected],
        "cgroups": [cgroup_delta(first["cgroups"].get(g), row) for g, row in second["cgroups"].items()],
        "interpretation": {
            "scope": "Two endpoint snapshots; short-lived processes between endpoints are not attributed.",
            "unknown": "null means unavailable, changed identity, invalid counter delta, or unsupported; not zero.",
            "cpu": "Host /proc/stat first eight counters. Guest counters are already included in user/nice. Execution excludes idle, iowait and steal.",
            "process_cpu": "100 percent means one logical CPU, not the whole host.",
            "memory": "PSS apportions shared resident pages; SwapPss apportions swapped pages. VmSwap is a separate status estimate. Do not add these overlapping measures.",
            "io": "Process read_bytes/write_bytes are kernel-accounted storage I/O, not network bytes or necessarily physical-device throughput.",
            "pressure": "PSI window percentage uses cumulative stall microseconds; avg10/60/300 are kernel moving averages at the second endpoint.",
            "iowait": "iowait alone does not establish disk saturation or identify the waiting process.",
            "cgroups": "Optional cgroup v2 endpoint memory/limits/events and I/O deltas. Counters do not prove cgroup identity survives recreation.",
            "limits": {"processes_per_snapshot": MAX_PROCESSES, "cgroups_per_snapshot": MAX_CGROUPS,
                       "bytes_per_read": MAX_FILE_BYTES, "process_selection_if_capped": "ascending PID; incomplete coverage is explicit"},
        },
    }


def bounded_interval(value):
    try:
        result = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("interval must be a number from 1 to 60")
    if not math.isfinite(result) or not 1 <= result <= 60:
        raise argparse.ArgumentTypeError("interval must be a finite number from 1 to 60")
    return result


def bounded_top(value):
    try:
        result = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("top must be an integer from 1 to 100")
    if not 1 <= result <= 100:
        raise argparse.ArgumentTypeError("top must be an integer from 1 to 100")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=bounded_interval, default=10.0,
                        help="seconds between snapshot starts, 1–60 (default: 10)")
    parser.add_argument("--top", type=bounded_top, default=15, help="top processes per metric, 1–100")
    parser.add_argument("--cgroups", action="store_true", help="also read up to 32 observed cgroup v2 paths")
    parser.add_argument("--label", default=None, help="operator label, for example azure or aws1")
    parser.add_argument("--output", type=Path, help="write JSON to a new local file instead of stdout")
    args = parser.parse_args(argv)
    if sys.platform != "linux":
        parser.error("this probe requires Linux /proc")
    if args.output is not None and args.output.exists():
        parser.error("output already exists; select a new path")
    cg_root = Path("/sys/fs/cgroup") if args.cgroups else None
    first = snapshot(cgroup_root=cg_root)
    time.sleep(max(0, args.interval - (time.monotonic() - first["started_monotonic"])))
    second = snapshot(cgroup_root=cg_root)
    data = report(first, second, args.top, os.sysconf("SC_PAGE_SIZE"), os.sysconf("SC_CLK_TCK"), args.label)
    data["requested_interval_seconds"] = args.interval
    output = json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
    if args.output is not None:
        with args.output.open("x", encoding="utf-8") as stream:
            stream.write(output)
    else:
        sys.stdout.write(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
