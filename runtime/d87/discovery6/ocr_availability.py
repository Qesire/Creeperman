"""Classify signed IA catalogue misses separately from request failures."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from creeperman.recall_flow import valid_metadata
from creeperman.recall_editions import publication_year

NEGATIVE_SECONDS = 24 * 3600
NEGATIVE_KINDS = frozenset(("restricted_item", "no_public_ocr", "ocr_size_or_checksum", "date_unclear"))
SAFE_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*\Z")


def negative(root, name):
    """Mirror the fetcher's existing policy, never fetch or modify metadata."""
    if not SAFE_ID.fullmatch(name) or name.endswith("."):
        return None
    path = Path(root) / (name + ".meta")
    receipt = path.with_suffix(".meta.json")
    try:
        if (path.is_symlink() or receipt.is_symlink() or path.stat().st_size > 9 * 2**20
                or receipt.stat().st_size > 65536):
            return None
        raw = path.read_bytes()
        proof = json.loads(receipt.read_bytes())
        digest = hashlib.sha256(raw).hexdigest()
        if (not isinstance(proof, dict) or proof.get("url") != "https://archive.org/metadata/" + name
                or proof.get("bytes") != len(raw) or proof.get("sha256") != digest
                or not valid_metadata(name, raw)):
            return None
        document = json.loads(raw)
        flag = document["metadata"].get("access-restricted-item")
        if flag in ("true", True, "1") or document.get("is_dark"):
            return "restricted_item", digest
        public = [f for f in document["files"] if f["name"].endswith("_djvu.txt") and not f.get("private")]
        if not public:
            return "no_public_ocr", digest
        if not any(2000 < int(f.get("size", 0)) < 6 * 2**20 and f.get("sha1") for f in public):
            return "ocr_size_or_checksum", digest
        if publication_year(document["metadata"].get("date")) is None and not path.with_suffix(".ocr").exists():
            return "date_unclear", digest
    except (OSError, ValueError, TypeError, OverflowError):
        pass
    return None


def observe(window, root, name, failure):
    """A verifiable item-level miss is neither a network failure nor a success."""
    if failure:
        window.observe(failure)
        return failure, None
    if (Path(root) / (name + ".ocr")).is_file():
        window.observe("")
        return "", None
    miss = negative(root, name)
    if miss:
        return miss
    window.observe("no_receipt")
    return "no_receipt", None


class MetadataCooldown:
    """Replay only the last miss per item. Normal retry rules run first."""
    def __init__(self, root, events):
        self.root = Path(root)
        self.events = {}
        self.refresh_hints = {}
        self.cache = {}
        self.skipped = set()
        self.checked_at = {}
        self.cooldown_hits = 0
        self.cooldown_checks = 0
        latest = {}
        for event in events:
            if event["at"] >= latest.get(event["id"], -1):
                self.record(event)
                latest[event["id"]] = event["at"]

    def record(self, event):
        key = event["id"]
        self.checked_at.pop(key, None)
        self.cache.pop(key, None)
        self.events.pop(key, None)
        if not event.get("complete", True) and (event.get("failure") in NEGATIVE_KINDS
                                              or event.get("failure") == ""):
            self.events[key] = event
            self.refresh_hints[key] = event
        elif event.get("complete"):
            self.refresh_hints.pop(key, None)

    def refresh_digest(self, name, now):
        """For a scheduled retry only, bypass exactly the expired negative.

        Keep the previous observation across transport errors. Otherwise a
        timeout on the first refresh would silently renew yesterday's miss.
        The caller still enforces normal retry delays and provider stops.
        """
        event = self.refresh_hints.get(name)
        if (not event or now < event["at"] + NEGATIVE_SECONDS
                or not SAFE_ID.fullmatch(name) or name.endswith(".")
                or (self.root / (name + ".ocr")).exists()):
            return None
        current = negative(self.root, name)
        if not current or (event.get("failure") and current != (
                event["failure"], event.get("metadata_sha256"))):
            return None
        return current[1]

    def ready(self, name, now):
        event = self.events.get(name)
        if not event or now >= event["at"] + NEGATIVE_SECONDS:
            return True
        # A recent negative can only defer work, never authorise a fetch.
        # Expiry above and record() from the sole writer invalidate it immediately.
        checked = self.checked_at.get(name)
        if checked is not None and 0 <= now - checked < 30:
            self.cooldown_hits += 1
            return False
        self.checked_at.pop(name, None)
        self.cooldown_checks += 1
        # Only the single worker can install a new metadata pair. A changed
        # pair is recognized using file identity before rechecking both hashes.
        try:
            paths = [self.root / (name + suffix) for suffix in (".meta", ".meta.json")]
            def signature():
                return tuple((s.st_ino, s.st_size, s.st_mtime_ns) for s in (p.stat() for p in paths))
            before = signature()
            previous = self.cache.get(name)
            if previous and previous[0] == before:
                if not previous[1]:
                    self.checked_at[name] = now
                return previous[1]
            current = negative(self.root, name)
            if before != signature():
                return True
        except OSError:
            return True
        # v13 logged an empty failure. Trust only the verified local metadata;
        # v14 additionally binds the original digest and miss category.
        ready = not current or bool(event.get("failure") and
                    current != (event["failure"], event.get("metadata_sha256")))
        self.cache[name] = before, ready
        if not ready:
            self.checked_at[name] = now
            self.skipped.add(name)
        return ready
