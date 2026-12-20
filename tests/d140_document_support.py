"""Offline acquisition and delivery helpers using the real D140 role APIs."""
from __future__ import annotations

import hashlib

from d140_periodical_support import witness
from d140_support import KIND, Fleet, responses
from relevance_fixtures import target_task

from creeperman.d140 import native
from creeperman.d140.common import MIB, wire
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox

ROBOTS = (404, {}, b"")


def ref(raw):
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def source(fmt, raw=None, **extra):
    return target_task({"source_id": "fixture:doc", "origin_family": KIND,
                        "source_url": f"https://archive.example.org/indexes/example.{fmt}",
                        "format": fmt, **({"input": ref(raw)} if raw is not None else {}), **extra})


def edition(root, raw, *, dark=False, date=None, sha1=None, item="issue-1999", **file):
    hit = witness(root, item)
    metadata = ia_metadata(item, "Weekly news", raw, dark=dark, date=date, sha1=sha1, **file)
    return hit, metadata


def ia_metadata(item, title, raw, *, dark=False, date=None, sha1=None, **file):
    return wire({"metadata": {"identifier": item, "date": date or "1999-06-01",
                              "title": title, "collection": "fixture-news"},
                 "is_dark": dark, "files": [
                     {"name": "issue_djvu.txt", "sha1": sha1 or hashlib.sha1(raw).hexdigest(),
                      "size": str(len(raw)), **file}]})


class Documents(Fleet):
    def __init__(self, root, *, workers=None, hosts=None, discovery=None, item_servers=False, **kwargs):
        super().__init__(root / "legacy", **kwargs)
        self.root = root
        self.central = Frontier(root / "frontier", consumer_id="pc", data_kind=KIND, discovery=discovery,
                                workers=workers or {"w": native.FORMATS, "peer": ["cdxj"]},
                                providers={"provider": {"interval_s": 0, "window_seconds": 3600,
                                "requests": 40, "bytes": 50 * MIB, **({"ia_item_servers": True} if item_servers else {}),
                                "hosts": hosts or ["archive.example.org", "archive.org", "library.example.org"]}},
                                limits=self.limits, clock=self.clock, lease_seconds=60)
        self.box = Outbox(root / "worker", "w", KIND, soft=10 * MIB, hard=15 * MIB, reserve=0)
        self.worker = self.restart()

    def retain(self, *materials):
        for raw in materials:
            (self.inputs / ref(raw)["sha256"]).write_bytes(raw)

    def submit(self, task, *, online=True, **changes):
        options = {"provider": "provider", "contract": "fixture", "output_max_bytes": 4 * MIB,
                   "transport": "https" if online else "retained", "periodical_pages": self.root / "pages",
                   "requests_max": 5 if online else 0, "bytes_max": 10 * MIB if online else 0}
        return self.central.enqueue(task, **{**options, **changes})

    def collect(self, *materials, **kwargs):
        return self.restart(opener=responses(ROBOTS, *((200, {}, b) for b in materials)), **kwargs).tick()
