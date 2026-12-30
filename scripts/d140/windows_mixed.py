"""Restart an already migrated Windows worker against its current release.

Use the installed worker environment, with its wheel first on PYTHONPATH.
The approved config and token hashes, authority and wheel pin come from the
deployment receipts. This entry point never stages, migrates or resets state.
"""
import argparse
from collections import Counter
from contextlib import closing
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

from creeperman.d140.common import decode, digest, require, save, sha, wire
from creeperman.locking import collector_lock


def _diagnostic(write, name):
    for delay in (0, .025, .05, .1):
        if delay:
            time.sleep(delay)
        try:
            write()
            return True
        except OSError as exc:
            code = getattr(exc, "winerror", None)
            if code not in (5, 32, 33):
                raise
    print(f"Windows heartbeat {name} deferred after sharing conflict (WinError {code})",
          file=sys.stderr, flush=True)
    return False


class Activity:
    """Droppable heartbeat and strict watched-task deposits share no error handler."""
    def __init__(self, root, release):
        self.root, self.release, self.start = root, digest(release), time.time()
        self.states, self.reasons, self.slots = Counter(), Counter(), set()
        self.requests = self.volume = self.samples = self.last = self.cold = self.conflicts = 0

    def __call__(self, row):
        self.samples += 1
        self.states[row["state"]] += 1
        self.reasons[str(row.get("reason") or row.get("error") or "unknown")[:72]] += 1
        self.requests += int(row.get("cost", {}).get("requests", 0))
        self.volume += int(row.get("cost", {}).get("bytes", 0))
        if row.get("late"):
            self.states["late"] += 1
        if row.get("task_id") and row["state"] == "complete":
            self.slots.add(row["slot"])
            filename = digest(row["task_id"]) + ".json"
            if not row.get("late") and (self.root / "watch" / filename).is_file():
                fields = ("state", "reason", "task_id", "coverage", "cost", "accepted", "attempt_id",
                          "deposit", "durability", "late")
                out = {key: row[key] for key in fields if key in row}
                dest = self.root / "deposits" / filename
                require(dest.resolve() == dest, "redirected deposit")
                if dest.exists():
                    previous = decode(dest.read_bytes())["out"]
                    require(previous["task_id"] == out["task_id"] and
                            previous["attempt_id"] == out["attempt_id"], "conflicting deposit")
                else:
                    save(dest, dict(slot=row["slot"], at=row["at"], out=out))
        if time.time() - self.last >= 3:
            self.flush(row)

    def flush(self, row):
        now = self.last = time.time()
        fields = ("slot", "at", "state", "reason", "running", "capacity", "target", "parsers",
                  "network_active", "verified_width", "claim_ms", "elapsed_ms", "mixed",
                  "probes", "returns_due", "control_bound")
        diag = dict(at=now, start=self.start, release=self.release, pid=os.getpid(), sample=self.samples,
                    outcomes=dict(self.states), reasons=dict(self.reasons.most_common(12)),
                    used_slots=len(self.slots), requests=self.requests, bytes=self.volume,
                    heartbeat_conflicts=self.conflicts, last={k: row[k] for k in fields if k in row})
        path = self.root / "activity.json"
        require(path.resolve() == path, "redirected heartbeat")
        if not _diagnostic(lambda: save(path, diag, replace=True), path.name):
            self.conflicts += 1
        if now - self.cold >= 30:
            log = self.root / "activity.jsonl"
            require(log.resolve() == log, "redirected heartbeat log")

            def append():
                with log.open("ab") as stream:
                    stream.write(wire(diag) + b"\n")

            if not _diagnostic(append, log.name):
                self.conflicts += 1
            self.cold = now


def verified_worker(args):
    from creeperman.d140 import deployment, native, ocr
    from creeperman.d140.cli import Node

    root, pin = args.config.parent, digest(args.release)
    require(args.config.resolve() == args.config and sha(args.config) == digest(args.config_sha256),
            "unexpected worker configuration")
    cfg = decode(args.config.read_bytes())
    require(cfg["data_kind"] == "recorded" and cfg["role"] == "worker" and cfg["push"]
            and cfg["baseline_authority"] == args.authority and cfg["control"]["origin"].startswith("https://")
            and sha(Path(cfg["control"]["token_file"])) == digest(args.token_sha256), "worker identity changed")
    original = decode(args.original.read_bytes())
    marker = decode((root / "journal-transfer.json").read_bytes())
    require(marker["previous"] == sha(args.original) and marker["transfer"]
            and all(original[k] == cfg[k] for k in ("node_id", "control", "baseline_authority", "baseline_index"))
            and Path(cfg["state"]) == root / "state" and (root / "state/outbox.sqlite").is_file()
            and Path(original["state"]) == args.original.parent / "state", "existing journal required")
    staged = decode(args.staged.read_bytes())
    require(staged["sha256"] == pin and deployment.check_wheel(args.wheel, pin) == staged["modules"],
            "release mismatch")
    for kind in cfg["capabilities"]:
        parser = native.version(kind)
        adapter = native.adapter({"format": kind, "parser_version": parser})
        require(parser == staged["adapters"][adapter], "adapter mismatch")
    require(ocr.load_labels()[0] == native.LABELS, "different OCR labels")
    node = Node(args.config)
    require(node.values == cfg and node.release in (None, pin), "changed worker binding")
    node.release = pin
    return node


def main():
    from creeperman.d140 import channels

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("check", "run"))
    for name in ("config", "original", "wheel", "staged"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("release", "authority", "config-sha256", "token-sha256"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    root = args.config.parent
    node = verified_worker(args)
    print("verified Windows worker", node.release[:12], "layout", channels.layout(node), flush=True)
    if args.mode == "check":
        return
    stop = root / ("STOP-" + node.release[:12])
    controls = SimpleNamespace(pause_file=root / "PAUSE", stop_file=stop)
    with collector_lock(root / "live"), collector_lock(args.original.parent / "state/worker-pool"):
        require(not stop.exists() and not controls.pause_file.exists(), "worker paused or stopped")
        with closing(node.job("work").__self__) as worker:
            require(worker.capabilities == set(node.values["capabilities"])
                    and worker.opener.port == node.values["source_proxy_port"] and worker.opener.resolve_ia
                    and worker.baseline.frozen.authority == args.authority, "worker runtime mismatch")
        log = Activity(root, node.release)
        log.flush(dict(state="starting"))
        try:
            channels.run(node, controls, log)
        finally:
            log.flush(dict(state="stopped"))


if __name__ == "__main__":
    main()
