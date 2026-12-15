"""Run the recall regression suite and seal a reproducible local rule manifest."""
from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
REGISTER = "config/recall_improvements.json"


def fingerprint(inputs):
    result = {}
    for relative in sorted(set(inputs)):
        path = (ROOT / relative).resolve(strict=True)
        if not path.is_relative_to(ROOT) or not path.is_file():
            raise ValueError("invalid project path")
        result[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def main():
    spec = json.loads((ROOT / REGISTER).read_bytes())
    cases = spec["cases"]
    if not cases or len({r["id"] for r in cases}) != len(cases):
        raise ValueError("each incident needs a unique identifier")
    tests = list(spec["regression"])
    files = [REGISTER, "scripts/verify_recall_improvements.py"]
    for rule in cases:
        if not all(rule.get(k) for k in ("incident", "rule", "measure", "tests", "entrypoint")):
            raise ValueError("incomplete case")
        implementation = rule["implementation"]
        files.extend([implementation, *rule.get("inputs", [])])
        tests.extend(rule["tests"])
        tree = ast.parse((ROOT / implementation).read_bytes())
        body = tree.body
        for part in rule["entrypoint"].split("."):
            node = next((n for n in body if isinstance(n, (ast.ClassDef, ast.FunctionDef))
                         and n.name == part), None)
            if node is None:
                raise ValueError("entrypoint missing: " + rule["entrypoint"])
            body = node.body
    names = sorted(set(tests))
    files.extend(names)
    before = fingerprint(files)
    out = ROOT / "work" / "recall-verification"
    out.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=out) as td:
        report = Path(td) / "results.xml"
        env = dict(os.environ, PYTHONPATH=str(ROOT / "src"), PYTHONDONTWRITEBYTECODE="1")
        subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider",
                        "--junitxml", str(report), *names], check=True, cwd=ROOT, env=env)
        checked = ET.parse(report).findall(".//testcase")
        if not checked or any(x.find(tag) is not None for x in checked for tag in ("failure","error","skipped")):
            raise RuntimeError("regression suite incomplete")
        for name in names:
            if not any(Path(name).stem in x.get("classname", "").split(".") for x in checked):
                raise RuntimeError("no tests executed for " + name)
        if fingerprint(files) != before:
            raise RuntimeError("inputs changed during QA")
        data = json.dumps({"cases":[r["id"] for r in cases], "passed":len(checked),
                           "files":before}, sort_keys=True, indent=2).encode()
        sha = hashlib.sha256(data).hexdigest()
        for target in (out/(sha+".json"), out/"latest.json"):
            pending = Path(td)/"result"
            pending.write_bytes(data)
            os.replace(pending, target)
        print(f"Verified {len(cases)} rules, {len(checked)} tests, manifest {sha}")


if __name__ == "__main__":
    main()

