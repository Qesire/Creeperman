"""Raw discovery weights cannot establish eligibility for a competition batch.

Run this file with the path to an external meter.sh to verify its embedded
source and checksum pins without executing the shell script.
"""
import base64
from decimal import Decimal
import hashlib
import importlib.util
from pathlib import Path
import sys

import pytest


SOURCE = Path(__file__).resolve().parents[1] / "scripts/measure_collection_eed.py"
spec = importlib.util.spec_from_file_location("recall_meter", SOURCE)
meter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(meter)


@pytest.mark.parametrize("n", [0, 1, 2], ids=["below", "at", "above"])
def test_discovery_total_never_establishes_submission_readiness(n):
    keys = {(1998, f"seen{i}.org") for i in range(n)}
    report = meter.measure(keys, set(), {"org": Decimal("1.0000")}, Decimal("100.0000"))
    assert Decimal(report["all"]["eed"]) == n
    assert Decimal(report["minimum"]) == 1
    assert report["scope"] == "raw_discovery_diagnostic_only"
    assert report["submission_ready"] is False
    for key in ("increase_percent", "remaining", "qualified_eed", "confirmed_increment"):
        assert report[key] is None


def test_historical_overlap_and_year_totals_remain_diagnostic():
    prior = {(1998, "first.org")}
    current = prior | {(1999, "first.org"), (1999, "other.unknown")}
    report = meter.measure(current, prior, {"org": Decimal("0.7101")}, Decimal("76430446.4446"))
    assert report["minimum"] == "764304.464446"
    assert report["baseline_eed"] == "76430446.4446"
    assert report["all"] == {"keys": 3, "eed": "1.4202", "no_model": 1}
    assert report["hosts"] == 2 and report["overlap"] == 1
    assert report["existing"] == report["years"]["1998"] == {"keys": 1, "eed": "0.7101", "no_model": 0}
    assert report["collected"] == report["years"]["1999"] == {"keys": 2, "eed": "0.7101", "no_model": 1}
    assert report["submission_ready"] is False and report["confirmed_increment"] is None


def verify_meter_script(path):
    shell = path.read_text(encoding="utf-8")
    before, payload = shell.split("<<'PYFILE'\n")
    encoded, after = payload.split("\nPYFILE\n")
    source = SOURCE.read_bytes().replace(b"\r\n", b"\n")
    digest = hashlib.sha256(source).hexdigest()
    if base64.b64decode("".join(encoded.splitlines()), validate=True) != source:
        raise ValueError("embedded meter differs from the source")
    if f"tool=recall/tools/collection-{digest[:14]}.py" not in before.splitlines():
        raise ValueError("wrong collection meter filename")
    for name in ("$t", "$tool"):
        if f"""echo '{digest}  '"{name}" |sha256sum --check --quiet""" not in after:
            raise ValueError("wrong collection meter checksum")
    return digest


if __name__ == "__main__":
    print(verify_meter_script(Path(sys.argv[1])))
