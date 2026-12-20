"""Offline integrity checks for the source worker variants and periodical release."""
from hashlib import sha256
from pathlib import Path
import argparse
import os
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
FLEET = HERE / "fleet"
SUPPLY = HERE / "autosupply61"
RELEASE = FLEET / "release139"
WORKER = Path("src/creeperman/source_worker.py")


def check(condition, name):
    if not condition:
        raise ValueError(f"verification failed for {name}")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def verify_manifest(path, base):
    entries = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        expected, name = line.split()
        check(name not in entries and (base / name).resolve().is_relative_to(base), name)
        check(digest(base / name) == expected, name)
        entries[name] = expected
    check(entries, path)
    return entries


def verify_roles():
    roles = HERE / "roles"
    pins = {role: expected for expected, role in (
        line.split() for line in (roles / "worker.sha256").read_text().splitlines())}
    check(set(pins) == {"base", "pc", "gcp", "aws", "sy2"}, "role names")
    original = (ROOT / WORKER).read_bytes()
    check(sha256(original).hexdigest() == pins["base"], WORKER)
    for role in ("aws", "sy2", "gcp", "pc"):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder) / WORKER
            out.parent.mkdir(parents=True)
            out.write_bytes(original)
            patch = roles / ("aws.patch" if role == "sy2" else role + ".patch")
            env = {k: v for k, v in os.environ.items()
                   if k not in {"GIT_WORK_TREE", "GIT_DIR", "GIT_INDEX_FILE"}}
            env["GIT_CEILING_DIRECTORIES"] = str(Path(folder).parent)
            subprocess.run(["git", "-c", "core.autocrlf=false", "apply",
                            "--whitespace=error", str(patch)], cwd=folder, env=env, check=True)
            check(digest(out) == pins[role], role)
            compile(out.read_bytes(), role, "exec")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tests", action="store_true", help="also run offline fleet tests and Windows portal tests")
    args = parser.parse_args()
    for group in ("d138/hub.sha256", "d130/bridge.sha256"):
        verify_manifest(ROOT / "scripts" / group, ROOT)
    verify_roles()
    supply = verify_manifest(SUPPLY / "SHA256SUMS", SUPPLY)
    check(set(supply) == {"source61.py", "feedback61.py", "recall_catalog.py", "recall_editions.py"},
          "periodical generator and dependencies")
    check(supply["recall_editions.py"] == digest(RELEASE / "creeperman/recall_editions.py"),
          "generator and fleet publication dating")
    manifest = RELEASE / "SHA256SUMS"
    pinned = verify_manifest(manifest, RELEASE)
    for name in ("azure/resident139.py", "aws/dispatch139.py", "serve139.py"):
        script = (FLEET / name).read_text(encoding="utf-8")
        check(pinned["periodical_fleet.py"] in script, name)
        if name.startswith("azure/"):
            check(digest(manifest) in script, name)
    for path in HERE.rglob("*.py"):
        compile(path.read_bytes(), str(path), "exec")
    print("Verified Hub, bridge, four Worker variants, periodical generator and public fleet pins.", flush=True)
    if args.tests:
        subprocess.run([sys.executable, "-IB", str(RELEASE / "periodical_fleet.py"), "verify"],
                       check=True, cwd=ROOT)
        test = [sys.executable, "-B", "-m", "pytest", "-q"]
        subprocess.run([*test, str(SUPPLY)], check=True, cwd=ROOT)
        subprocess.run([*test, "-o", "python_files=test*.py", str(FLEET)], check=True, cwd=ROOT)
        if os.name == "nt":
            subprocess.run([*test, str(HERE / "portal/test_fleet134.py")], check=True, cwd=ROOT)
        else:
            print("Portal requires native Windows with Tk.")


if __name__ == "__main__":
    main()
