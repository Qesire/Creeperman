#!/usr/bin/env python3
"""Build the pinned DiskArc reader bridge; never process a source original."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

UPSTREAM = "47f2729533f6ca0360f31cd663d646aa07338c8b"
REPOSITORY = "https://github.com/fadden/CiderPress2.git"
ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "tools/classic_hfs"


def run(command, **kwargs):
    return subprocess.run([str(part) for part in command], check=True, text=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "work/classic-hfs/CiderPress2")
    parser.add_argument("--output", type=Path, default=ROOT / "work/classic-hfs/publish")
    parser.add_argument("--dotnet", default=os.environ.get("CREEPERMAN_DOTNET", "dotnet"))
    parser.add_argument("--runtime", help="Optional .NET RID, e.g. win-x64 or linux-x64")
    parser.add_argument("--self-contained", action="store_true", help="Bundle runtime; requires --runtime")
    args = parser.parse_args()
    if args.self_contained and not args.runtime:
        parser.error("--self-contained requires --runtime")
    source, output = args.source.resolve(), args.output.resolve()
    sdk_policy = json.loads((PROJECT / "global.json").read_text(encoding="utf-8"))
    required_sdk = sdk_policy["sdk"]["version"]
    dotnet = shutil.which(args.dotnet)
    if dotnet is None:
        parser.error(f"install the pinned .NET SDK {required_sdk} or provide --dotnet")
    # The caller may supply a relative executable path. Resolve it before
    # entering the project's SDK-selection directory.
    dotnet = str(Path(dotnet).resolve())
    env = {**os.environ, "DOTNET_CLI_TELEMETRY_OPTOUT": "1", "DOTNET_NOLOGO": "1",
           "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
           "DOTNET_PROCESSOR_COUNT": os.environ.get("DOTNET_PROCESSOR_COUNT", "2")}
    # setup-dotnet installs an SDK but does not select it over a newer SDK
    # already present on the runner. Both commands must resolve global.json
    # from this directory, not from the caller's working directory.
    try:
        sdk = run([dotnet, "--version"], capture_output=True, env=env, cwd=PROJECT).stdout.strip()
    except subprocess.CalledProcessError:
        parser.error(f"the helper requires .NET SDK {required_sdk} from tools/classic_hfs/global.json; install it or provide --dotnet")
    if sdk != required_sdk:
        parser.error(f"the helper requires the pinned .NET SDK {required_sdk} (found {sdk})")
    if not source.exists():
        source.parent.mkdir(parents=True, exist_ok=True)
        run(["git", "clone", "--filter=blob:none", "--no-checkout", REPOSITORY, source])
        run(["git", "-C", source, "sparse-checkout", "set", "DiskArc", "CommonUtil"])
        run(["git", "-C", source, "checkout", "--detach", UPSTREAM])
    revision = run(["git", "-C", source, "rev-parse", "HEAD"], capture_output=True).stdout.strip()
    if revision != UPSTREAM:
        parser.error(f"source must be at the pinned commit {UPSTREAM}; found {revision}")
    dirty = run(["git", "-C", source, "status", "--porcelain", "--untracked-files=no"],
                capture_output=True).stdout.strip()
    if dirty:
        parser.error("the pinned upstream checkout has tracked modifications")
    command = [dotnet, "publish", PROJECT / "Creeperman.Hfs.csproj", "-c", "Release",
               "-o", output, f"-p:DiskArcSource={source}", "--disable-build-servers", "-m:1", "-v:quiet",
               "-p:UseAppHost=" + ("true" if args.self_contained else "false"),
               "--self-contained", "true" if args.self_contained else "false"]
    if args.runtime:
        command += ["--runtime", args.runtime]
    run(command, env=env, cwd=PROJECT)
    for name in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES"):
        shutil.copy2(source / name, output / ("DiskArc." + name))
    manifest = {"schema": "creeperman-classic-hfs-build-v1", "upstream_repository": REPOSITORY,
                "upstream_revision": UPSTREAM, "protocol": "creeperman-hfs-v1", "sdk": sdk,
                "runtime": args.runtime, "self_contained": args.self_contained, "sdk_policy": sdk_policy,
                "bridge_sources": {}, "artifacts": {}}
    for path in sorted(PROJECT.glob("*")):
        if path.suffix in (".cs", ".csproj") or path.name == "global.json":
            manifest["bridge_sources"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    for path in sorted(output.iterdir()):
        if path.is_file() and path.name != "reader-manifest.json":
            manifest["artifacts"][path.name] = {"bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    (output / "reader-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"built": True, "helper": str(output / "Creeperman.Hfs.dll"),
                      "upstream_revision": UPSTREAM, "sdk": sdk}))


if __name__ == "__main__":
    main()
