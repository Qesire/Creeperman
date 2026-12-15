"""Collapse byte-identical parser streams across *finished* retries on a single worker."""
import hashlib
import json
import os
from pathlib import Path
import re
import uuid

from .locking import collector_lock
from .source_result_retention import _identity, _verify
from .source_worker import _read, _sync_directory


def _candidate(worker, directory, job_id, rejected_review=None):
    job = _read(directory / "job.json")
    if (job.get("id") != job_id or job.get("phase") != "finished"
            or directory.name != hashlib.sha256(job["token"].encode()).hexdigest()
            or job.get("receipts_only")):
        return
    if any(not _read(path).get("acknowledged") for path in directory.glob("reviews/*/review-update.json")):
        return
    ack, box = job["acknowledgement"], job["outbox"]
    body = box["body"]
    if body["worker"] != worker or body["token"] != job["token"]:
        return
    path = directory / "result.jsonl"
    manifest = _read(directory / "result.manifest.json")["manifest"]
    ref = manifest["result"]
    if not ref["bytes"]:
        return
    route = box["route"]
    if route == "complete":
        if (ack.get("id") != job_id
                or body.get("result_delivery") != "full" or body.get("manifest") != manifest
                or box["result_path"] != str(path)):
            return
        if ack.get("status") == "stale" and rejected_review:
            if body["review"]["result"]["sha256"] != rejected_review:
                return
            route = "stale"
        elif ack.get("status") not in ("committed","duplicate"):
            return
    elif box["route"] != "handoff" or ack.get("status") != "handed_off":
        return
    identity = _identity(path, ref["bytes"])
    return (ref["sha256"], ref["bytes"], manifest["input"]["sha256"]), identity, route


def coalesce(root, job_id, *, apply=False, rejected_review=None):
    """Rebind a finished stream to an intact local handoff group.

    The entire link set must be inside the same job and pass inspection.
    Nothing here authorizes deleting the last local copy or a manifest.
    A stale delivery requires the exact digest of its known rejected review.
    """
    if rejected_review is not None and not re.fullmatch("[0-9a-f]{64}", rejected_review):
        raise ValueError("expected rejected review digest")
    root = Path(root).absolute()
    if (root.resolve(strict=True) != root or (root/"jobs").resolve() != root/"jobs"
            or not re.fullmatch(r"[0-9a-f]{64}", job_id)):
        raise ValueError("expected the worker root and exact job id")
    worker = _read(root / "binding.json")["worker"]
    stats = dict(groups=0, linked=0, released_bytes=0)
    groups = {}
    with collector_lock(root/"rereview"):
        for path in (root / "jobs").glob("*/result.jsonl"):
            try:
                if path.resolve() != path or path.stat().st_size == 0:
                    continue
                item = _candidate(worker, path.parent, job_id, rejected_review)
                if item:
                    key, ident, route = item
                    groups.setdefault(key, {}).setdefault(ident, []).append((path, route))
            except (KeyError, TypeError, OSError, ValueError):
                continue
        for key, nodes in groups.items():
            if len(nodes) != 2:
                continue
            older = [k for k, items in nodes.items() if any(r == "handoff" for p,r in items)
                     and all(r in ("handoff", "stale") for p,r in items)]
            current = [k for k, items in nodes.items() if len(items) == 1 and items[0][1] in ("complete","stale")]
            if not older or not current:
                continue
            old, new = older[0], current[0]
            source, target = nodes[old][0][0], nodes[new][0][0]
            before, replace = source.stat(), target.stat()
            if (before.st_nlink != len(nodes[old]) or replace.st_nlink != 1
                    or any(getattr(before,k) != getattr(replace,k) for k in ("st_dev","st_uid","st_gid","st_mode"))):
                continue
            ref = dict(sha256=key[0], bytes=key[1])
            if _verify(source,ref) != old or _verify(target,ref,local=True) != new:
                continue
            if any(_candidate(worker,p.parent,job_id,rejected_review) != (key,ident,route)
                   for ident,items in nodes.items() for p,route in items):
                continue
            stats["groups"] += 1
            if not apply:
                continue
            tmp = target.with_name(".same-result-"+uuid.uuid4().hex)
            os.link(source, tmp, follow_symlinks=False)
            try:
                actual = _identity(tmp, key[1])
                if (actual[:2] != old[:2] or actual[3:] != old[3:] or not source.samefile(tmp)
                        or tmp.stat().st_nlink != before.st_nlink+1 or _identity(target,key[1],local=True) != new):
                    raise ValueError("local result changed before consolidation")
                os.replace(tmp,target)
                _sync_directory(target.parent)
                stats["linked"] += 1
                stats["released_bytes"] += getattr(replace,"st_blocks",0) * 512
            finally:
                tmp.unlink(missing_ok=True)
    return stats


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("job_id")
    parser.add_argument("--apply",action="store_true")
    args = parser.parse_args()
    print(json.dumps(coalesce(args.root, args.job_id, apply=args.apply)))
