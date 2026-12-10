"""Exercise the real builder under a conflicting caller SDK policy."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]


def test_build_selects_pinned_sdk_despite_caller_global_json(tmp_path):
    dotnet = shutil.which(os.environ.get("CREEPERMAN_DOTNET", "dotnet"))
    source = Path(os.environ.get("CREEPERMAN_HFS_BUILD_SOURCE", ROOT / "work/classic-hfs/CiderPress2")).resolve()
    if dotnet is None or not (source / "DiskArc/DiskArc.csproj").is_file():
        pytest.skip("requires .NET and the fixed DiskArc checkout; exercised by the HFS CI job")
    dotnet = str(Path(dotnet).resolve())
    foreign = tmp_path / "caller with another SDK"
    foreign.mkdir()
    foreign_policy = {"sdk": {"version": "11.0.100", "rollForward": "disable", "allowPrerelease": False}}
    (foreign / "global.json").write_text(json.dumps(foreign_policy), encoding="utf-8")
    inherited = subprocess.run([dotnet, "--version"], cwd=foreign, text=True,
                               capture_output=True, timeout=20, check=False)
    if inherited.returncode == 0:
        assert inherited.stdout.strip() == "11.0.100"
    else:
        # A machine with only SDK 10 cannot honor this caller's policy either.
        assert "11.0.100" in inherited.stdout + inherited.stderr
    output = tmp_path / "published helper"
    built = subprocess.run([sys.executable, str(ROOT / "scripts/build_classic_hfs.py"),
                            "--dotnet", dotnet, "--source", str(source), "--output", str(output)],
                           cwd=foreign, text=True, capture_output=True, timeout=180, check=False)
    assert built.returncode == 0, built.stdout + built.stderr
    manifest = json.loads((output / "reader-manifest.json").read_text())
    policy_bytes = (ROOT / "tools/classic_hfs/global.json").read_bytes()
    policy = json.loads(policy_bytes)
    assert manifest["sdk"] == "10.0.405" == policy["sdk"]["version"]
    assert manifest["sdk_policy"] == policy
    assert policy["sdk"]["rollForward"] == "disable"
    assert manifest["bridge_sources"]["global.json"] == hashlib.sha256(policy_bytes).hexdigest()
    assert manifest["upstream_revision"] == "47f2729533f6ca0360f31cd663d646aa07338c8b"
    handshake = subprocess.run([dotnet, str(output / "Creeperman.Hfs.dll"), "--identity"],
                               cwd=foreign, text=True, capture_output=True, timeout=10, check=True)
    assert json.loads(handshake.stdout)["protocol"] == "creeperman-hfs-v1"
    assert json.loads(handshake.stdout)["read_only"] is True
