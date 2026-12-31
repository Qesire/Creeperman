from __future__ import annotations

import unittest
import socket
from pathlib import Path

from creeperman.acceptance import MEASURED, classify, discover_tests, flatten_suite, offline_network, read_requirements, test_acceptance_ids

ROOT = Path(__file__).resolve().parents[1]


class AcceptanceContractTests(unittest.TestCase):
    def test_table_has_63_unique_ids_and_documented_method_counts(self):
        rows = read_requirements(ROOT)
        counts = {method: sum(row["验收方式"] == method for row in rows) for method in ("离线", "演练", "实测")}
        self.assertEqual({"离线": 22, "演练": 27, "实测": 14}, counts)

    def test_every_id_has_a_real_test_mapping(self):
        rows = read_requirements(ROOT)
        tests = list(flatten_suite(discover_tests(ROOT)))
        mapped = {acceptance_id for test in tests for acceptance_id in test_acceptance_ids(test)}
        self.assertEqual({row["原编号"] for row in rows}, mapped)

    def test_measured_items_remain_pending_after_offline_success(self):
        self.assertEqual("待授权", classify(MEASURED, ["passed"])[0])
        self.assertEqual("失败", classify(MEASURED, ["passed", "failed"])[0])
        self.assertEqual("未覆盖", classify(MEASURED, [])[0])

    def test_offline_and_drill_statuses_do_not_overlap(self):
        self.assertEqual("离线通过", classify("离线", ["passed"])[0])
        self.assertEqual("演练通过", classify("演练", ["passed"])[0])

    def test_socket_guard_blocks_connections_and_dns(self):
        with offline_network():
            with self.assertRaisesRegex(AssertionError, "network access is disabled"):
                socket.create_connection(("192.0.2.1", 443))
            with self.assertRaisesRegex(AssertionError, "network access is disabled"):
                socket.getaddrinfo("example.invalid", 443)


if __name__ == "__main__":
    unittest.main()
