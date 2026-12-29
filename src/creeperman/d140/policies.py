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
    from .review_store import access
    item = decode(access(path).read_bytes())
    return _expand(path, item, known=known)


def archive_packet(path, known, *, encoded=None):
    """Copy canonical compact packets without rebuilding a full ruleset per row.

    The one-entry cache is bounded. The file and the restored manifest are
    independently verified on every call, including hits.
    """
    if encoded is None:
        from .review_store import access
        encoded = access(path).read_bytes()
    packet = decode(encoded)
    if "full_sha256" not in packet:
        stored, key, policy, raw = _compact(packet)
        return packet, wire(stored) + b"\n", (key, raw, policy)
    require(wire(packet) + b"\n" == encoded, "noncanonical compact packet")
    item = _expand(path, packet, known=known)
    review = item["review"]
    if known is None or known[2] is not review["review_policy"]:
        known = snapshot(review["review_policy"])
    return item, encoded, known


def _expand(path, item, *, known):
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
