"""Reconstruct the four pinned Azure modules offline, without touching a running service."""
import argparse
import hashlib
from pathlib import Path, PurePosixPath


HERE = Path(__file__).resolve().parent
MODULES = {"source61.py", "feedback61.py", "recall_catalog.py", "recall_editions.py"}
MARKER = b"@EDGE_ROOT@"


def pins(name):
    rows = (HERE / name).read_text(encoding="ascii").splitlines()
    expected = {path: digest for digest, path in (r.split() for r in rows)}
    if set(expected) != MODULES or len(rows) != len(MODULES):
        raise ValueError(f"Unexpected module list in {name}")
    return expected


def reconstruct(edge_root):
    root = PurePosixPath(edge_root)
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError("Expected the original absolute Linux edge directory")
    public = pins("SHA256SUMS")
    target = pins("PRODUCTION.sha256")
    result = {}
    for name in sorted(MODULES):
        src = (HERE / name).read_bytes()
        if hashlib.sha256(src).hexdigest() != public[name]:
            raise ValueError(f"Public source differs for {name}")
        if src.count(MARKER) != int(name in {"source61.py", "feedback61.py"}):
            raise ValueError(f"Unexpected directory markers in {name}")
        restored = src.replace(MARKER, str(root).encode("utf-8"))
        if hashlib.sha256(restored).hexdigest() != target[name]:
            raise ValueError(f"Production digest mismatch for {name}. Check the original edge root.")
        compile(restored, name, "exec")
        result[name] = restored
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edge-root", required=True, help="Original Azure edge root, used only as text")
    parser.add_argument("--out", type=Path, help="Optional new staging directory. Omit to verify in memory.")
    args = parser.parse_args()
    modules = reconstruct(args.edge_root)
    if args.out:
        args.out.mkdir(exist_ok=False)
        for name, data in modules.items():
            with (args.out / name).open("xb") as f:
                f.write(data)
    print("Verified all four production SHA-256 digests.")


if __name__ == "__main__":
    main()
