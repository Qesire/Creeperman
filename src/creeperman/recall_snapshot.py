"""Verify historical Git snapshots before use and release only committed cache objects."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
from pathlib import Path
import re

REPOS = {"fb": "freebsd/freebsd-ports", "nb": "NetBSD/pkgsrc", "ob": "openbsd/ports"}


def _require(condition, description):
    if not condition:
        raise ValueError(description)


def verify_source(identifier, source, ref, metadata):
    """Use Git committer date for the snapshot. Preserve the member date independently."""
    _require(re.fullmatch(r"(?:fb|nb|ob)(?:199[6-9]|200[01])[abc]?", identifier), "unknown archive")
    repo = REPOS[identifier[:2]]
    meta = ref["metadata"]
    sha = ref["commit_sha"]
    arch = ref["archive"]
    _require(re.fullmatch("[a-f0-9]{40}", sha) and re.fullmatch("[a-f0-9]{64}", arch["sha256"]),
             "bad fingerprint")
    _require(len(metadata) == meta["size"] and hashlib.sha256(metadata).hexdigest() == meta["sha256"],
             "metadata changed")
    record = json.loads(metadata)[0]
    stamp = record["commit"]["committer"]["date"]
    year = datetime.fromisoformat(stamp.replace("Z", "+00:00")).year
    _require(record["sha"] == sha and ref["tree_sha"] == record["commit"]["tree"]["sha"]
             and stamp == ref["commit_date"] and 1996 <= year <= 2001, "commit/date mismatch")
    _require(arch["url"] == f"https://codeload.github.com/{repo}/tar.gz/{sha}"
             and ref["commit_url"] == f"https://github.com/{repo}/commit/{sha}"
             and meta["url"].startswith(f"https://api.github.com/repos/{repo}/commits?"),
             "wrong repository or archive URL")
    binding = dict(source_id=identifier, year=year, field_date=stamp, commit_sha=sha,
                   commit_url=ref["commit_url"], source_url=arch["url"], sha256=arch["sha256"],
                   date_url=meta["url"], date_sha256=meta["sha256"], date_locator="[0].commit.committer.date")
    _require(all(source.get(k) == v for k, v in binding.items()), "receipt mismatch")
    return binding


def check_observation(row, binding):
    _require(all(row.get(k) == v for k, v in binding.items()), "observation source mismatch")
    pos = row["byte_offset"]
    path = row["member"] + ("!gunzip" if row["nested_gzip"] else "")
    _require(type(pos) is int and pos >= 0 and row["locator"] == f"{path}:byte:{pos}"
             and row["hostname"] == row["raw_token"].lower() and "@" not in row["raw_token"]
             and re.fullmatch("[a-f0-9]{64}", row["member_sha256"]), "invalid locator or token")


def release_cache(root, identifier, binding, size, evidence, published, *, commit=False, empty_proof=None):
    """Call after all receipts are verified, persisted and read back, never for shared inputs."""
    _require(identifier == binding["source_id"] and
             re.fullmatch(r"(?:fb|nb|ob)(?:199[6-9]|200[01])[abc]?", identifier), "invalid cache key")
    if not evidence:
        # A complete per-source result with exactly zero retained keys is distinct from no result.
        _require(isinstance(empty_proof, dict) and type(empty_proof.get("retained_keys")) is int
                 and empty_proof["retained_keys"] == 0
                 and all(empty_proof.get(k) == v for k, v in binding.items()), "no extraction proof")
    keys = set()
    for row in evidence:
        check_observation(row, binding)
        key = (row["year"], row["hostname"])
        _require(key not in keys and key in published, "absent or repeated receipt")
        keys.add(key)
    path = Path(root).resolve(strict=True) / identifier
    _require(path.is_file() and not path.is_symlink() and path.resolve(strict=True) == path,
             "invalid cache file")
    before = path.stat()
    _require(before.st_nlink == 1 and before.st_size == size and
             hashlib.sha256(path.read_bytes()).hexdigest() == binding["sha256"], "changed cache")
    if commit:
        after = path.stat()
        _require(before.st_ino == after.st_ino and before.st_size == after.st_size and
                 before.st_mtime_ns == after.st_mtime_ns and after.st_nlink == 1 and
                 not path.is_symlink(), "changed before release")
        path.unlink()
    return size

