"""Immutable policy sharing for portable D140 evidence. Restore exact semantics on every read."""
from __future__ import annotations

import hashlib

from ..core import canonical
from .common import decode, digest, fingerprint, require, save, sync_dir


def reference(folder, policy):
    return folder / (digest(policy) + ".json")


def compact(item):
    review = item["review"]
    policy = review["review_policy"]
    key = digest(review["policy_sha256"])
    require(hashlib.sha256(canonical(policy)).hexdigest() == key, "different review policy")
    reduced = {k: v for k, v in review.items() if k != "review_policy"}
    return {**item, "review": reduced, "full_sha256": fingerprint(item)}, key, policy


def store(root, path, item):
    body, key, policy = compact(item)
    shared = reference(root / "policies", key)
    if not shared.exists():
        save(shared, policy)
    require(not shared.is_symlink() and decode(shared.read_bytes()) == policy, "corrupt policy pool")
    save(path, body)
    # This is the reviewer's local restart cache. The immutable full manifest
    # is now recoverable from the prepared object plus its bound policy.
    cache = path.parent / "review.manifest.json"
    if cache.is_file() and not cache.is_symlink() and decode(cache.read_bytes()).get("manifest") == item["review"]:
        cache.unlink()
        sync_dir(cache.parent)


def load(path):
    item = decode(path.read_bytes())
    if "full_sha256" not in item:
        return item
    expected = digest(item.pop("full_sha256"))
    review = item["review"]
    require("review_policy" not in review and path.parents[2].name == "reviews", "ambiguous prepared artifact")
    policy = reference(path.parents[3] / "policies", review["policy_sha256"])
    require(policy.is_file() and not policy.is_symlink(), "missing policy pool")
    review["review_policy"] = decode(policy.read_bytes())
    require(fingerprint(item) == expected, "altered prepared review or shared policy")
    return item
