"""Freeze an explicitly selected CDXJ directory and publish ordered local batch outputs."""
import json
import tempfile
from pathlib import Path

from .core import canonical, sha
from .edge_transfer import MAX_SHARD
from .jobs import discovery_job, job_id
from .local_queue import export_pending
from .store import publish_new_file


def register_shard(store, path, source_id, family):
    if path.suffix.lower() == ".gz" or path.stat().st_size > MAX_SHARD:
        raise ValueError("expected plain CDXJ shards of at most 16 MiB")
    return discovery_job(store, path, source_id=source_id, origin_family=family, fmt="cdxj")


def inventory(directory):
    rows = []
    for path in sorted(directory.glob("*.cdxj"), key=lambda item: item.name):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"expected a regular CDXJ file: {path.name}")
        stat = path.stat()
        if stat.st_size > MAX_SHARD:
            raise ValueError(f"shard exceeds 16 MiB: {path.name}")
        rows.append([path.name, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino])
    if not rows:
        raise ValueError("the selected directory contains no *.cdxj files")
    return rows


def publish_json(path, value):
    raw = canonical(value)
    if path.exists():
        if path.read_bytes() != raw:
            raise ValueError(f"existing output differs: {path}")
        return
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / "publish.json"
        staged.write_bytes(raw)
        publish_new_file(staged, path)


def frozen_inputs(store, out, directory, source_id, family, snapshot):
    manifest = out / "manifest.json"
    files = inventory(directory)
    binding = {"schema": "local-directory-v1", "directory": str(directory), "store": str(store.path),
               "source_id": source_id, "origin_family": family, "snapshot": snapshot, "files": files}
    if manifest.exists():
        stored = json.loads(manifest.read_bytes())
        if stored["sha256"] != job_id(stored["body"]):
            raise ValueError("frozen directory manifest fingerprint mismatch")
        if stored["body"]["binding"] != binding:
            raise ValueError("directory, source, store or reviewed snapshot changed; use a new output directory")
        inputs = stored["body"]["inputs"]
        checked = set()
        for (name, *_), envelope in zip(files, inputs, strict=True):
            if envelope["job_id"] in checked:
                continue
            try:
                job = store.get_json(envelope["job_ref"])
                if job_id(job) != envelope["job_id"]:
                    raise ValueError("retained job differs from the frozen manifest")
                ref = job["input"]
                if (store.path / store.key(ref)).stat().st_size != ref["bytes"]:
                    raise ValueError("retained source size differs from its manifest")
            except FileNotFoundError:
                recovered = register_shard(store, directory / name, source_id, family)
                if recovered != envelope:
                    raise ValueError("the current input cannot restore the frozen source identity")
            checked.add(envelope["job_id"])
        return inputs, stored["sha256"], files

    # A process may have died while staging a private temporary file. Only
    # visible user outputs can conflict with a fresh manifest.
    if any(p for p in out.iterdir() if p.name != "batch-owner.lock" and not p.is_dir()):
        raise ValueError("choose an empty output directory for a new batch manifest")
    inputs = [register_shard(store, directory / row[0], source_id, family) for row in files]
    if inventory(directory) != files:
        raise ValueError("directory changed while binding the CDXJ objects")
    body = {"binding": binding, "inputs": inputs}
    digest = job_id(body)
    publish_json(manifest, {"body": body, "sha256": digest})
    return inputs, digest, files


def batch_output(store, out, number, result):
    receipt = result["receipt"]
    queue = out / f"batch-{number:06d}.jsonl"
    expected = receipt["pending_queue"]
    if queue.exists():
        if queue.stat().st_size != expected["bytes"] or sha(queue) != expected["sha256"]:
            raise ValueError(f"existing review queue differs: {queue}")
    else:
        export_pending(store, receipt, queue)
    publish_json(out / f"batch-{number:06d}.receipt.json",
                 {"workflow_id": result["workflow_id"], "queue": queue.name, "receipt": receipt})
    return result["workflow_id"]
