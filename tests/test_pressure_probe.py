import argparse
import errno
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "creeperman_pressure_probe.py"
SPEC = importlib.util.spec_from_file_location("pressure_probe", SCRIPT)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


def process(start=100, at=1.0, cpu=10, read=100, write=200):
    return {
        "pid": 99, "ppid": 1, "comm": "python", "state": "S", "start_ticks": start,
        "sampled_monotonic": at, "cpu_ticks": cpu,
        "rss_bytes": 4096, "pss_bytes": 2048, "swap_pss_bytes": None, "vm_swap_bytes": 0,
        "io": {"read_bytes": read, "write_bytes": write, "cancelled_write_bytes": None},
        "cgroup_v2": None, "unit": None, "errors": {},
    }


class ProbeTests(unittest.TestCase):
    def test_cpu_separates_iowait_steal_and_does_not_double_count_guest(self):
        before = probe.parse_cpu("cpu 100 0 100 100 100 0 0 0 70 0\n")
        after = probe.parse_cpu("cpu 110 0 110 140 120 0 0 20 75 0\n")
        result = probe.cpu_delta(before, after)
        self.assertEqual(result["execution_pct"], 20)
        self.assertEqual(result["iowait_pct"], 20)
        self.assertEqual(result["steal_pct"], 20)
        self.assertEqual(result["idle_pct"], 40)

    def test_stable_process_io_rates_and_cpu_units(self):
        row = probe.process_delta(process(), process(at=3, cpu=110, read=500, write=800), 100)
        self.assertEqual(row["identity_status"], "stable")
        self.assertEqual(row["io_bytes_per_second"]["read_bytes"], 200)
        self.assertEqual(row["io_bytes_per_second"]["write_bytes"], 300)
        self.assertEqual(row["cpu_pct_one_logical_cpu"], 50)
        self.assertIsNone(row["io_bytes_per_second"]["cancelled_write_bytes"])

    def test_pid_reuse_and_new_process_do_not_produce_deltas(self):
        reused = probe.process_delta(process(), process(start=200, at=3), 100)
        new = probe.process_delta(None, process(start=200, at=3), 100)
        self.assertEqual(reused["identity_status"], "pid_reused")
        self.assertEqual(new["identity_status"], "new_pid")
        for row in (reused, new):
            self.assertIsNone(row["cpu_pct_one_logical_cpu"])
            self.assertTrue(all(v is None for v in row["io_bytes_per_second"].values()))

    def test_counter_decrease_and_missing_read_are_unknown(self):
        row = probe.process_delta(process(), process(at=3, read=20, write=None), 100)
        self.assertIsNone(row["io_bytes_per_second"]["read_bytes"])
        self.assertIsNone(row["io_bytes_per_second"]["write_bytes"])
        self.assertEqual(row["counter_decreased"], ["read_bytes"])
        self.assertIsNone(probe.rate(100, 99, 10))
        cpu = probe.cpu_delta(dict.fromkeys(probe.CPU_FIELDS, 100), dict.fromkeys(probe.CPU_FIELDS, 99))
        self.assertIsNone(cpu["execution_pct"])

    def test_permission_failure_is_explicit(self):
        errors = {}
        with patch.object(Path, "open", side_effect=PermissionError(errno.EACCES, "denied")):
            content = probe.read_text(Path("/proc/99/io"), errors, "io")
        self.assertIsNone(content)
        self.assertEqual(errors, {"io": "permission_denied"})
        self.assertEqual(probe.parse_key_values(content), {})
        self.assertIsNone(probe.kib({}, "VmRSS"))

    def test_process_stat_parentheses_and_cgroup_path_constraints(self):
        tail = ["S", "1"] + ["0"] * 9 + ["25", "50"] + ["0"] * 6 + ["12345"]
        stat = probe.parse_process_stat("99 (python (probe)) " + " ".join(tail))
        self.assertEqual(stat["comm"], "python (probe)")
        self.assertEqual(stat["cpu_ticks"], 75)
        self.assertEqual(stat["start_ticks"], 12345)
        self.assertEqual(probe.unified_cgroup("0::/system.slice/hub.service\n"), "/system.slice/hub.service")
        self.assertIsNone(probe.unified_cgroup("0::/../../outside\n"))
        self.assertEqual(probe.parse_limit("max\n"), {"bytes": None, "unlimited": True})
        self.assertEqual(probe.parse_limit(None), {"bytes": None, "unlimited": None})

    def test_psi_window_delta_and_cgroup_io_reset(self):
        old = probe.parse_psi("some avg10=1.00 avg60=2.00 avg300=3.00 total=1000\n")
        new = probe.parse_psi("some avg10=1.20 avg60=2.10 avg300=3.00 total=1001000\n")
        self.assertEqual(probe.psi_delta(old, new, 10)["some"]["window_stall_pct"], 10)
        self.assertIsNone(probe.parse_psi("some avg10=nan total=1"))
        first = {"sampled_monotonic": 1, "memory_events": {"high": 5}, "io_stat": {"8:0": {"rbytes": 100}}}
        second = {"sampled_monotonic": 3, "memory_events": {"high": 1}, "io_stat": {"8:0": {"rbytes": 20}}}
        row = probe.cgroup_delta(first, second)
        self.assertIsNone(row["memory_event_deltas"]["high"])
        self.assertIsNone(row["io_bytes_per_second"]["8:0"]["rbytes"])

    def test_cli_rejects_unbounded_and_nonfinite_inputs(self):
        for value in ("0", "61", "nan", "inf", "text"):
            with self.assertRaises(argparse.ArgumentTypeError):
                probe.bounded_interval(value)
        for value in ("0", "101", "1.5"):
            with self.assertRaises(argparse.ArgumentTypeError):
                probe.bounded_top(value)


if __name__ == "__main__":
    unittest.main()
