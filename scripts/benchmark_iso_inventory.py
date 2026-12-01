"""Measure local cooked-ISO directory traversal, including writing the inventory JSONL.

The input is either an existing ISO or a temporary synthetic disc (128 directories,
256 files per directory). Use --work-dir on the target volume. Counts describe
directory entries and logical read bytes. They exclude member-body extraction.
"""
import argparse
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time


class CountReads:
    def __init__(self, source):
        self.source = source
        self.bytes = 0

    def seek(self, *args):
        return self.source.seek(*args)

    def tell(self):
        return self.source.tell()

    def read(self, size):
        data = self.source.read(size)
        self.bytes += len(data)
        return data


def make_image(path):
    from pycdlib import PyCdlib

    iso = PyCdlib()
    iso.new(interchange_level=3)
    try:
        for i in range(128):
            directory = f"/D{i:04d}"
            iso.add_directory(iso_path=directory)
            for j in range(256):
                name = f"{directory}/F{j:04d}.HTM;1"
                content = name.encode("ascii").ljust(512, b".")
                iso.add_fp(io.BytesIO(content), len(content), iso_path=name)
        iso.write(str(path))
    finally:
        iso.close()


def walk_reference(reader, root):
    # Recursively use the previous release's selective directory-list API.
    pending = [(root, frozenset())]
    while pending:
        current, ancestors = pending.pop()
        extent = reader._record(current).extent_location()
        if extent in ancestors:
            raise ValueError("cyclic ISO directory")
        rows = reader.list_dir(current)
        yield from rows
        lineage = ancestors | {extent}
        pending.extend((row["member_path"], lineage) for row in reversed(rows) if row["is_dir"])


def run_trial(mode, src, image, root, out):
    sys.path.insert(0, src)
    from creeperman import media_reader

    with image.open("rb") as source:
        counted = CountReads(source)
        start = time.perf_counter()
        identity = media_reader._local_identity(image.stat()) if mode == "current" else None
        reader = media_reader.ISOReader(counted)
        if mode == "current":
            result = media_reader.write_inventory(reader, root, source, image, out, identity)
            entries = result["files"] + result["directories"]
            digest = result["sha256"]
        else:
            h = hashlib.sha256()
            entries = 0
            with (out / "inventory.jsonl").open("xb") as output:
                for row in walk_reference(reader, root):
                    raw = media_reader.canonical(row)
                    output.write(raw)
                    h.update(raw)
                    entries += 1
            digest = h.hexdigest()
        wall = time.perf_counter() - start
    with (out / "inventory.jsonl").open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest:
            raise ValueError("written inventory differs from reported digest")
    try:
        import resource
        divisor = 1024**2 if sys.platform == "darwin" else 1024
        peak = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / divisor, 2)
    except ImportError:
        peak = None
    return {"entries": entries, "image_bytes": image.stat().st_size, "image_bytes_read": counted.bytes,
            "inventory_sha256": digest, "wall_seconds": round(wall, 5),
            "entries_per_second": round(entries / wall), "peak_rss_mib": peak}


def main():
    if sys.argv[1:2] == ["--generate"]:
        make_image(Path(sys.argv[2]))
        return
    if sys.argv[1:2] == ["--trial"]:
        _, _, mode, src, image, root, out = sys.argv
        print(json.dumps(run_trial(mode, src, Path(image), root, Path(out))))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", type=Path, help="local ISO, defaults to synthetic input")
    parser.add_argument("--directory", default="/")
    parser.add_argument("--reference-src", type=Path, help="src directory of the reference checkout")
    parser.add_argument("--work-dir", type=Path, help="temporary image and output location")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    modes = [("current", Path(__file__).resolve().parents[1] / "src")]
    if args.reference_src:
        ref = args.reference_src.resolve()
        if not (ref / "creeperman/media_reader.py").is_file():
            parser.error("--reference-src must contain creeperman/media_reader.py")
        modes.insert(0, ("reference", ref))
    with tempfile.TemporaryDirectory(dir=args.work_dir) as tmp:
        folder = Path(tmp)
        image = args.image.resolve(strict=True) if args.image else folder / "generated.iso"
        if not args.image:
            # Building pycdlib's full input tree can exceed a trial's own RSS.
            # Keep that high-water mark outside the process that spawns trials.
            subprocess.run([sys.executable, __file__, "--generate", str(image)], check=True)
        rows = {mode: [] for mode, _ in modes}
        oracle = None
        for run in range(args.runs):
            for mode, src in (modes if run % 2 == 0 else modes[::-1]):
                out = folder / f"{mode}-{run}"
                out.mkdir()
                command = [sys.executable, __file__, "--trial", mode, str(src), str(image), args.directory, str(out)]
                result = json.loads(subprocess.check_output(command, text=True))
                signature = (result["entries"], result["inventory_sha256"])
                if oracle is not None and signature != oracle:
                    raise ValueError("inventories differ")
                oracle = signature
                rows[mode].append(result)
                (out / "inventory.jsonl").unlink()
        print(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
