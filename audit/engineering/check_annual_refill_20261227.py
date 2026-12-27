"""Controlled 429 on the annual pool. Requires separately held original HTTP bodies.

Rerun the two orientations in independent processes. All index reads come from
verified snapshots. Unknown months are left pending. Never access the Internet.
"""
import argparse
import json
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Lock
from unittest.mock import patch

from check_annual_review_20261227 import CONFIG, TRACE, checked_body, indexes
from check_directory_refill_20261227 import Recorded, execute
from check_directory_field_20261227 import TRACE as PREVIOUS_TRACE
from creeperman.d140 import directory_feed as feed
from creeperman.d140.common import fingerprint, require


class Annual(Recorded):
    expected_tasks, expected_batches = 6, 6
    acquire = False
    requests = 20

    def __init__(self, source, raw, held):
        events = json.loads((source/"events.json").read_bytes())
        require(fingerprint(events) == TRACE, "unknown capture")
        self.bodies, _, _ = indexes(source, events)
        config = json.loads(CONFIG.read_bytes())["directory_feed"]["providers"]
        self.routes = {k: v for k, v in config.items() if k in feed.issue_catalogs.CATALOGS}
        self.data, self.exclude, self.calls = {}, [], []
        self.held, self.lock, self.refused = held, Lock(), False
        rows = [r for r in events["wire"] if r["service"] in self.routes.values()
                and r["phase"] in ("original", "robots") and r["status"] == 200]
        for row in rows:
            body = checked_body(raw/row["service"]/(row["sha"]+".body"), row)
            delay = median(v["duration"] for v in rows if v["url"] == row["url"])
            self.data[row["url"]] = (row, body, delay)

    def extend(self, prior, count):
        """Use a bounded number of verified HTML originals from each prior independent origin."""
        old = Recorded(prior)
        self.data.update(old.data)
        selected = set()
        for key in ("impress", "education"):
            self.routes[key] = json.loads(CONFIG.read_bytes())["directory_feed"]["providers"][key]
            index = self.bodies[key] = old.data[feed.INDEXES[key]][1]
            candidates = [r["url"] for r in feed.candidates(key, index)]
            keep = [u for u in candidates if u in old.data][:count]
            require(len(keep) == count, "missing independent pool")
            selected.update(keep)
            self.exclude.extend(u for u in candidates if u not in keep)
        events = json.loads((prior/"events.json").read_bytes())
        require(fingerprint(events) == PREVIOUS_TRACE, "changed prior")
        run = events["directories"]
        tasks = {q["task_id"] for q in run["queue"] if q["task"]["source_url"] in selected}
        completed = {a["attempt_id"] for a in run["attempts"] if a["outcome"] == "complete" and a["task_id"] in tasks}
        require(len(completed) == len(tasks) == len(selected) == 2*count, "missing prior completion")
        self.expected_tasks += len(completed)
        self.expected_batches += sum(b["attempt_id"] in completed for b in run["parts"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("held", choices=["webby", "dlib98"])
    parser.add_argument("--extend", type=Path, help="unpacked D140 multi-origin capture")
    parser.add_argument("--per-extra", type=int, choices=[4, 6])
    args = parser.parse_args()
    if args.per_extra and not args.extend:
        parser.error("--per-extra needs --extend")
    capture = Annual(Path(os.environ["D140_ANNUAL_REVIEW"]), Path(os.environ["D140_ANNUAL_ORIGINALS"]), args.held)
    if args.extend:
        capture.extend(args.extend, args.per_extra or 4)
    with TemporaryDirectory() as tmp, patch.object(feed.Index, "read", lambda idx, acquire: capture.bodies.get(idx.key)):
        data = execute(Path(tmp), capture, include_collections=False)
    if args.extend:
        data["previous_trace"] = PREVIOUS_TRACE
    print(json.dumps(dict(data, held=args.held, trace=TRACE, discovery="verified_snapshot_replay"),
                     sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
