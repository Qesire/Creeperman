"""Immutable policy sharing for portable D140 evidence. Restore exact semantics on every read."""
from __future__ import annotations

import hashlib

from .common import decode, digest, fingerprint, require, save, sync_dir, wire


def reference(folder, policy):
    return folder / (digest(policy) + ".json")


def snapshot(policy):
    raw = wire(policy) + b"\n"
    return hashlib.sha256(raw).hexdigest(), raw, policy


def _full(item, raw):
    """Hash the exact v1 wire representation without encoding the large policy twice."""
    review = {**item["review"], "review_policy": None}
    shell = wire({**item, "review": review})
    slot = b'"review_policy":null'
    if shell.count(slot) != 1:
        # An unrelated nested object with the same key is allowed.
        return fingerprint(item)
    return hashlib.sha256(shell.replace(slot, b'"review_policy":' + raw[:-1], 1)).hexdigest()


def _compact(item):
    review = item["review"]
    policy = review["review_policy"]
    key = digest(review["policy_sha256"])
    actual, raw, _ = snapshot(policy)
    require(actual == key, "different review policy")
    reduced = {k: v for k, v in review.items() if k != "review_policy"}
    return {**item, "review": reduced, "full_sha256": _full(item, raw)}, key, policy, raw


def compact(item):
    return _compact(item)[:3]


def store(root, path, item):
    body, key, policy, raw = _compact(item)
    shared = reference(root / "policies", key)
    if not shared.exists():
        save(shared, policy)
    require(not shared.is_symlink() and shared.read_bytes() == raw, "corrupt policy pool")
    save(path, body)
    # This is the reviewer's local restart cache. The immutable full manifest
    # is now recoverable from the prepared object plus its bound policy.
    cache = path.parent / "review.manifest.json"
    if cache.is_file() and not cache.is_symlink() and decode(cache.read_bytes()).get("manifest") == item["review"]:
        cache.unlink()
        sync_dir(cache.parent)


def load(path, *, known=None):
    item = decode(path.read_bytes())
    if "full_sha256" not in item:
        return item
    expected = digest(item.pop("full_sha256"))
    review = item["review"]
    require("review_policy" not in review and path.parents[2].name == "reviews", "ambiguous prepared artifact")
    policy = reference(path.parents[3] / "policies", review["policy_sha256"])
    require(policy.is_file() and not policy.is_symlink(), "missing policy pool")
    raw = policy.read_bytes()
    if known is not None and known[0] == review["policy_sha256"] and known[1] == raw:
        # Read-only during the writer round. Sidecar validation still
        # checks this object's canonical digest before every settlement.
        review["review_policy"] = known[2]
    else:
        review["review_policy"] = decode(raw)
        require(snapshot(review["review_policy"])[:2] == (review["policy_sha256"], raw),
                "altered shared policy")
    require(_full(item, raw) == expected, "altered prepared review or shared policy")
    return item
