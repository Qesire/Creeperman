"""Freeze an explicitly selected CDXJ directory and publish ordered local batch outputs."""
from contextlib import nullcontext
import json
import os
import stat
import tempfile
from itertools import groupby, pairwise
from pathlib import Path

from .core import canonical, sha
from .edge_transfer import MAX_SHARD
from .jobs import discovery_job, job_id
from .local_pack import LIMIT as MICROSHARD_BYTES
from .local_queue import export_pending
from .store import publish_new_file


MICROBATCH_COUNT = 512


def register_shard(store, path, source_id, family):
    if path.suffix.lower() == ".gz" or path.stat().st_size > MAX_SHARD:
        raise ValueError("expected plain CDXJ shards of at most 16 MiB")
    return discovery_job(store, path, source_id=source_id, origin_family=family, fmt="cdxj")


def inventory(directory):
    rows = []
    # os.lstat provides the same real inode as Path.stat on regular files,
    # including on Windows where DirEntry.stat may omit the file identity.
    names = sorted(name for name in os.listdir(directory) if os.path.normcase(name).endswith(".cdxj"))
    for name in names:
        try:
            meta = os.lstat(os.path.join(directory, name))
        except FileNotFoundError as exc:
            raise ValueError(f"expected a regular CDXJ file: {name}") from exc
        if not stat.S_ISREG(meta.st_mode):
            raise ValueError(f"expected a regular CDXJ file: {name}")
        if meta.st_size > MAX_SHARD:
            raise ValueError(f"shard exceeds 16 MiB: {name}")
        rows.append([name, meta.st_size, meta.st_mtime_ns, meta.st_ctime_ns, meta.st_ino])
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


def unique_shards(inputs, files):
    # Dict insertion order keeps the first position for each immutable job identity.
    return list({item["job_id"]: (item, row[1])
                 for item, row in zip(inputs, files, strict=True)}.values())


def legacy_batch_ends(count):
    return [*range(8, count, 8), count]


def plan_batch_ends(unique):
    legacy = legacy_batch_ends(len(unique))
    if len(unique) < 64:
        return legacy
    ends = []
    offset = 0
    # Keep normal shards in groups of eight. Amortize setup across consecutive
    # small files while retaining each file's own original and line numbering.
    for small, sizes in groupby((size for _, size in unique), key=lambda n: n <= MICROSHARD_BYTES):
        max_count = MICROBATCH_COUNT if small else 8
        max_bytes = MAX_SHARD if small else 8 * MAX_SHARD
        count = used = 0
        for size in sizes:
            if count == max_count or used + size > max_bytes:
                ends.append(offset)
                count = used = 0
            count += 1
            used += size
            offset += 1
        ends.append(offset)
    # Interleaved isolated microshards need no extra one-file receipts.
    return ends if len(ends) < len(legacy) else legacy


def frozen_batch_ends(body, unique):
    if "batch_layout" not in body:
        return legacy_batch_ends(len(unique))
    layout = body["batch_layout"]
    if not isinstance(layout, dict) or layout.get("schema") != "local-directory-batches-v1":
        raise ValueError("unknown frozen batch layout")
    ends = layout.get("ends")
    if not isinstance(ends, list) or not ends or ends[-1] != len(unique):
        raise ValueError("invalid frozen batch boundaries")
    for start, end in pairwise([0, *ends]):
        if type(end) is not int or not 0 < end - start <= MICROBATCH_COUNT:
            raise ValueError("invalid frozen batch boundaries")
        if end - start > 8:
            sizes = [size for _, size in unique[start:end]]
            if max(sizes) > MICROSHARD_BYTES or sum(sizes) > MAX_SHARD:
                raise ValueError("frozen microbatch exceeds its byte limits")
    return ends


def frozen_inputs(store, out, directory, source_id, family, snapshot, *, files=None, pack_small_objects=False):
    manifest = out / "manifest.json"
    if files is None:
        files = inventory(directory)
    binding = {"schema": "local-directory-v1", "directory": str(directory), "store": str(store.path),
               "source_id": source_id, "origin_family": family, "snapshot": snapshot, "files": files}
    if manifest.exists():
        stored = json.loads(manifest.read_bytes())
        if stored["sha256"] != job_id(stored["body"]):
            raise ValueError("frozen directory manifest fingerprint mismatch")
        if "batch_layout" in stored["body"]:
            binding["schema"] = "local-directory-v2"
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
                if store.local_size(ref) != ref["bytes"]:
                    raise ValueError("retained source size differs from its manifest")
            except FileNotFoundError:
                recovered = register_shard(store, directory / name, source_id, family)
                if recovered != envelope:
                    raise ValueError("the current input cannot restore the frozen source identity")
            checked.add(envelope["job_id"])
        unique = unique_shards(inputs, files)
        ends = frozen_batch_ends(stored["body"], unique)
        return unique, ends, stored["sha256"], files

    # A process may have died while staging a private temporary file. Only
    # visible user outputs can conflict with a fresh manifest.
    if any(p for p in out.iterdir() if p.name != "batch-owner.lock" and not p.is_dir()):
        raise ValueError("choose an empty output directory for a new batch manifest")
    inputs = []
    # Bound a transaction to 8 MiB even when a directory has many large shards.
    size = 512 if pack_small_objects and all(row[1] <= 16 * 1024 for row in files) else 128
    for start in range(0, len(files), size):
        group = files[start:start + size]
        pack = pack_small_objects and all(row[1] <= MICROSHARD_BYTES for row in group)
        with store.pack_writes(bulk=len(group) >= 64) if pack else nullcontext():
            inputs.extend(register_shard(store, directory / row[0], source_id, family) for row in group)
    if inventory(directory) != files:
        raise ValueError("directory changed while binding the CDXJ objects")
    body = {"binding": binding, "inputs": inputs}
    unique = unique_shards(inputs, files)
    ends = plan_batch_ends(unique)
    if ends != legacy_batch_ends(len(unique)):
        # A runner that only understands groups of eight must reject this
        # binding before it can publish incompatible numbered exports.
        binding["schema"] = "local-directory-v2"
        body["batch_layout"] = {"schema": "local-directory-batches-v1", "ends": ends}
    digest = job_id(body)
    publish_json(manifest, {"body": body, "sha256": digest})
    return unique, ends, digest, files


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
