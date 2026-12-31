from __future__ import annotations

import csv
import hashlib
import io
import json
import socket
import unittest
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from unittest.mock import patch

TARGET_COMMIT = "4e2494018b4ee3cf89541ac0157bc55d31c24a71"
MEASURED = "实测"


def _network_blocked(*args: Any, **kwargs: Any) -> None:
    raise AssertionError("network access is disabled during acceptance verification")


@contextmanager
def offline_network():
    with (
        patch.object(socket, "create_connection", side_effect=_network_blocked),
        patch.object(socket, "getaddrinfo", side_effect=_network_blocked),
        patch.object(socket.socket, "connect", side_effect=_network_blocked),
        patch.object(socket.socket, "connect_ex", side_effect=_network_blocked),
    ):
        yield


def read_requirements(root: Path) -> list[dict[str, str]]:
    with (root / "docs" / "acceptance.csv").open("r", encoding="utf-8-sig", newline="") as source:
        rows = list(csv.DictReader(source))
    ids = [row["原编号"] for row in rows]
    if len(rows) != 63 or len(set(ids)) != 63:
        raise ValueError("acceptance table must contain 63 unique ids")
    return rows


def flatten_suite(suite: unittest.TestSuite) -> Iterable[unittest.TestCase]:
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from flatten_suite(item)
        else:
            yield item


def test_acceptance_ids(test: unittest.TestCase) -> tuple[str, ...]:
    method = getattr(test, test._testMethodName)
    return tuple(getattr(method, "acceptance_ids", ()))


def discover_tests(root: Path) -> unittest.TestSuite:
    return unittest.defaultTestLoader.discover(
        start_dir=str(root / "tests"), top_level_dir=str(root)
    )


def classify(method: str, outcomes: list[str]) -> tuple[str, str]:
    if not outcomes:
        return "未覆盖", "没有映射到实际测试"
    if any(outcome in {"failed", "error"} for outcome in outcomes):
        return "失败", "关联测试失败"
    if any(outcome == "skipped" for outcome in outcomes):
        return "未覆盖", "关联测试被跳过"
    if method == MEASURED:
        return "待授权", "离线或演练子项通过；真实执行、切换或增长未执行"
    if method == "离线":
        return "离线通过", "关联离线测试通过"
    if method == "演练":
        return "演练通过", "隔离替身测试通过；不代表真实执行"
    return "未覆盖", f"未知验收方式：{method}"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def verify_acceptance(
    root: str | Path,
    out_dir: str | Path,
    suite: unittest.TestSuite | None = None,
) -> dict[str, Any]:
    root = Path(root).resolve()
    out_dir = Path(out_dir).resolve()
    requirements = read_requirements(root)
    if suite is None:
        with offline_network():
            suite = discover_tests(root)
    tests = list(flatten_suite(suite))
    mapping: dict[str, list[unittest.TestCase]] = {row["原编号"]: [] for row in requirements}
    for test in tests:
        for acceptance_id in test_acceptance_ids(test):
            if acceptance_id not in mapping:
                raise ValueError(f"unknown acceptance id {acceptance_id} on {test.id()}")
            mapping[acceptance_id].append(test)
    stream = io.StringIO()
    with offline_network():
        result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    outcomes: dict[str, str] = {test.id(): "passed" for test in tests}
    for test, _ in [*result.failures, *result.errors]:
        outcomes[test.id()] = "failed"
    for test, _ in result.skipped:
        outcomes[test.id()] = "skipped"
    items: list[dict[str, Any]] = []
    for row in requirements:
        acceptance_id = row["原编号"]
        mapped = mapping[acceptance_id]
        test_outcomes = [outcomes[test.id()] for test in mapped]
        status, detail = classify(row["验收方式"], test_outcomes)
        items.append(
            {
                "id": acceptance_id,
                "priority": row["原优先级"],
                "stage": row["责任阶段"],
                "method": row["验收方式"],
                "timing": row["验证时点"],
                "requirement": row["新架构验收要求"],
                "status": status,
                "detail": detail,
                "tests": [
                    {"id": test.id(), "outcome": outcomes[test.id()]}
                    for test in mapped
                ],
                "real_execution": "未执行" if row["验收方式"] == MEASURED else "不适用",
            }
        )
    missing = [item["id"] for item in items if item["status"] == "未覆盖"]
    failed = [item["id"] for item in items if item["status"] == "失败"]
    summary = {
        "target_commit": TARGET_COMMIT,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "run_state": "FULL_STOP",
        "network": "disabled_by_socket_guard",
        "production_writes": 0,
        "tests_run": result.testsRun,
        "test_failures": len(result.failures),
        "test_errors": len(result.errors),
        "test_skipped": len(result.skipped),
        "requirements": len(items),
        "offline_passed": sum(item["status"] == "离线通过" for item in items),
        "drill_passed": sum(item["status"] == "演练通过" for item in items),
        "pending_authorization": sum(item["status"] == "待授权" for item in items),
        "uncovered": missing,
        "failed": failed,
        "real_measurements_executed": 0,
        "complete": not missing and not failed and result.wasSuccessful(),
    }
    report = {"summary": summary, "items": items}
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "acceptance-results.json"
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    with (out_dir / "acceptance-results.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as destination:
        fields = ["id", "method", "stage", "status", "detail", "tests", "real_execution"]
        writer = csv.DictWriter(destination, fieldnames=fields)
        writer.writeheader()
        for item in items:
            writer.writerow(
                {
                    **{key: item[key] for key in fields if key != "tests"},
                    "tests": ";".join(test["id"] for test in item["tests"]),
                }
            )
    (out_dir / "unittest-output.txt").write_text(stream.getvalue(), encoding="utf-8")
    summary["report_sha256"] = _sha256(report_path)
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return report
