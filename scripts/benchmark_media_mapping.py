"""Replay a deterministic offline HTML workload, optionally against a second checkout."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def make_inputs(root, pages, links):
    def member(name, filename, raw):
        (root / filename).write_bytes(raw)
        return {"member_path": name, "local_path": filename, "bytes": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest()}

    entries, members = [], []
    for page in range(pages):
        name = f"page-{page:05d}.htm"
        entries.append({"url": f"https://fixture.example.org/{name}", "path": name})
        anchors = []
        for i in range(links):
            prefix = "https://other.example.org/" if i % 2 else ""
            anchors.append(f'<a href="{prefix}item-{page}-{i}">item {i}</a>')
        html = "".join(anchors)
        members.append(member(name, name, html.encode()))
    members.append(member("map.json", "map.json", json.dumps(entries).encode()))
    manifest = root / "members.json"
    manifest.write_text(json.dumps({"schema": "media-members-v1", "source_id": "bench",
                        "origin_family": "synthetic_fixture", "container": {"id": "bench"},
                        "members": members}), encoding="utf-8")
    return manifest


def measure(src, manifest, out, pages):
    # ru_maxrss is KiB on Linux and bytes on macOS. The child includes interpreter startup.
    wrapper = """
from creeperman.media_mapping import main
main()
try:
    import resource
except ImportError:
    print("null")
else:
    print(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
"""
    started = time.perf_counter()
    result = subprocess.run([sys.executable, "-c", wrapper, "--mapping-member", "map.json",
                             "--manifest", str(manifest), "--max-pages", str(pages), "--out", str(out)],
                            env={**os.environ, "PYTHONPATH": str(src)}, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr)
    elapsed = time.perf_counter() - started
    usage = json.loads(result.stdout.splitlines()[-1])
    report = json.loads((out / "report.json").read_bytes())
    outputs = {}
    for name, expected in report["outputs"].items():
        with (out / name).open("rb") as f:
            actual = hashlib.file_digest(f, "sha256").hexdigest()
        if actual != expected:
            raise ValueError(f"incorrect output digest for {name}")
        outputs[name] = actual
    return {"wall_seconds": round(elapsed, 3),
            "peak_rss_mib": round(usage / (1024**2 if sys.platform == "darwin" else 1024), 2) if usage else None,
            "output_bytes": sum((out / name).stat().st_size for name in outputs),
            "observations": report["observations"], "review_items": report["review_items"],
            "sha256": outputs}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare-src", type=Path, help="src directory of a previous Creeperman checkout")
    parser.add_argument("--pages", type=int, default=192)
    parser.add_argument("--links", type=int, default=192)
    args = parser.parse_args()
    if args.pages < 1 or args.links < 1:
        parser.error("pages and links must be positive")
    if args.compare_src and not (args.compare_src / "creeperman/media_mapping.py").is_file():
        parser.error("compare-src must contain creeperman/media_mapping.py")
    current = Path(__file__).resolve().parents[1] / "src"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        manifest = make_inputs(root, args.pages, args.links)
        results = {}
        if args.compare_src:
            results["before"] = measure(args.compare_src.resolve(), manifest, root / "before", args.pages)
        results["current"] = measure(current, manifest, root / "current", args.pages)
        if args.compare_src and results["before"]["sha256"] != results["current"]["sha256"]:
            raise ValueError("replayed outputs differ")
        print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
