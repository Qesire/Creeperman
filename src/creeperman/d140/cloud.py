"""Independent services for the D140 controller. No request handler can run settlement."""
from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import signal
import socket
import threading
import time
from contextlib import ExitStack, closing
from decimal import Decimal
from pathlib import Path

from ..core import sha
from ..locking import CollectorBusy, collector_lock
from ..runtime_resources import process_resident_bytes
from . import checkpoint, direct, local, operations, portal, replica
from .cli import Node
from .common import decode, digest, integer, mkdir, require, save, wire


def machine():
    identity = Path("/etc/machine-id")
    raw = identity.read_bytes() if identity.is_file() else socket.gethostname().encode()
    return hashlib.sha256(raw).hexdigest()


def validate(root, meta, *, assets=True):
    checkpoint.verify_head(root, meta)
    reviewed = 0
    if assets:
        for _ in local.checkpoint_assets(root, meta["kind"]):
            reviewed += 1
    with portal.readonly(root / "inbox.sqlite") as db:
        pending = db.execute("SELECT count(*) FROM incoming WHERE state IN ('ACKED','RECEIVED')").fetchone()[0]
        require(not db.execute("SELECT 1 FROM settlement_round").fetchone(), "incomplete review round")
    return dict(**replica._reference(meta), checked_assets=reviewed, pending=pending)


def settings(root, baseline, kind):
    return dict(source_review=decode((root / "review.json").read_bytes()), baseline=str(baseline),
                data_kind=kind, shared_frozen_index=True, pool_policies=True)


def doctor(inbox, baseline, meta):
    """Exercise the real reader and historical publication in an isolated restored copy."""
    from ..source_settlement import Coordinator
    from ..local_transfer import current_snapshot
    from .probe import open_baseline

    require(not (inbox.root / "WRITER").exists(), "run doctor on a disposable restore")
    result = validate(inbox.root, meta, assets=False)
    with open_baseline(baseline / "baseline.json") as frozen:
        require(frozen.authority == meta["authority"] and frozen.kind == meta["kind"] == inbox.kind,
                "B identity differs")
        result["years_reused"] = frozen.index.metrics["years_reused"]
    cfg = local._configuration(inbox, settings(inbox.root, baseline, inbox.kind))
    with closing(Coordinator(cfg)) as writer:
        current, _ = current_snapshot(cfg)
        require(writer.binding["id"] == meta["authority"] and writer.review.data_kind == inbox.kind
                and current["reviewed_sha256"] == writer._meta("published_sha256") == meta["reviewed"],
                "authority did not resume")
        result["policy"] = writer.review.policy_sha256
    checkpoint.verify_head(inbox.root, meta)
    return result


class Controller:
    def __init__(self, config):
        self.node = Node(config)
        self.cfg = self.node.values["controller"]
        self.root = self.node.root
        self.fcfg = self.node.path(self.cfg["frontier"])
        self.baseline = self.node.path(self.cfg["baseline"])
        self.status = mkdir(self.node.path(self.cfg["status"]))
        self.backups = self.node.path(self.cfg["archive"])
        self.spool = self.node.path(self.cfg["deposits"])
        self.owner = self.cfg["owner"]
        require(self.node.role == "consumer" and not self.node.values.get("vault")
                and self.owner["machine"] == machine(), "wrong writer host or role")
        self.fence()
        self.inbox = self.node.inbox()
        self.settings = settings(self.root, self.baseline, self.node.kind)
        self.control = None
        self.annual_queue = None
        self.review_bins = operations.ReviewBins()

    def fence(self):
        marker = self.root / "WRITER"
        require(not marker.is_symlink() and decode(marker.read_bytes()) == self.owner
                and sha(self.root / "authority/frozen.json") == digest(self.owner["freeze"])
                and digest(self.owner["release"]) and digest(self.owner["handoff"])
                and self.owner["machine"] == machine(), "writer fence missing or inactive")

    def frontier(self):
        if self.control is None:
            node = Node(self.fcfg)
            require(node.path(node.values["direct"]["root"]) == self.spool, "unbound deposits")
            self.control = node.frontier()
        return self.control

    def receiver(self):
        result = direct.absorb(self.frontier(), self.spool, self.inbox)
        state = "error" if result["errors"] else "received" if result["deposits"] else "idle"
        return dict(state=state, **result)

    def writer(self):
        primary = self._review()
        # One owner and the same settlement lock for both types of evidence.
        # The network service queues candidates and can never publish A.
        if primary["state"] not in ("idle", "consumed"):
            return primary
        from . import edition_awards
        request = edition_awards.next_request(self.inbox, self.status.parent / "edition-approved")
        if request is not None:
            try:
                direct = edition_awards.settle(self.inbox, self.settings, request, fence=self.fence)
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                # An invalid item must not block delivery or unrelated reviews.
                self.fence()
                save(self.status.parent / "edition-held" / request.name,
                     dict(approval=request.stem, state="blocked", reason=type(error).__name__, at=time.time()))
                direct = None
                primary.update(held_edition=request.stem)
            if direct:
                primary.update(state="consumed", directory=direct["directory"], trial=direct["trial"],
                               reviewed=direct["reviewed"], net=primary.get("net", 0) + direct["net"],
                               eed=str(Decimal(primary.get("eed", "0")) + Decimal(direct["eed"])))
        if "followup" not in self.cfg:
            return primary
        followup = self.node.path(self.cfg["followup"])
        annual = self.node.path(self.cfg["annual"])
        if not (followup.is_file() and annual.is_file() and
                (self.status.parent / "annual-window.json").is_file()):
            return primary
        if self.annual_queue is None:
            from .annual_queue import Queue
            self.annual_queue = Queue(self.root, followup)
        from .annual_awards import settle
        secondary = settle(self.inbox, self.settings, self.annual_queue, annual,
                           limit=integer(self.cfg.get("group", 24), 1))
        if secondary:
            secondary.update(batches=primary.get("batches", 0),
                             net=primary.get("net", 0) + secondary["net"],
                             eed=str(Decimal(primary.get("eed", "0")) + Decimal(secondary["eed"])))
            return secondary
        return primary

    def _review(self):
        if not self.inbox.ready(1):
            return dict(state="idle")
        result = local.consume(self.inbox, self.settings, processes=1, limit=integer(self.cfg.get("group", 24), 1))
        entries = result.pop("batches", [])
        return dict(state=result["state"], batches=len(entries),
                    net=sum(e["new_count"] for e in entries),
                    eed=str(sum((Decimal(e["net_eed"]) for e in entries), Decimal(0))),
                    reviewed=result.get("published_sha256"))

    def backup(self):
        with collector_lock(self.backups / "publish"):
            previous = replica.manifest(self.backups, replica.head(self.backups)["sha256"])
            require(previous["authority"] == self.owner["authority"] and previous["freeze"] == self.owner["freeze"],
                    "foreign cold archive")
            files = {"network/frontier.sqlite": Node(self.fcfg).root / "frontier.sqlite"}
            for key in ("annual", "followup"):
                if key in self.cfg:
                    path = self.node.path(self.cfg[key])
                    if path.is_file():
                        files["network/" + key + ".sqlite"] = path
            report = checkpoint.capture(self.root, self.backups, self.settings["source_review"],
                                        previous=previous, extra=files)
            require(replica.inspect(self.backups / (report["sha256"] + ".zst"), report["sha256"]) == report,
                    "snapshot failed readback")
            replica.advance(self.backups, report, previous["sha256"])
            return dict(state="published", head=replica._reference(report), added=report["added"])

    def feedback(self):
        from .series_yield import tick
        return tick(self)

    def dashboard(self):
        path = self.status / "annual.json"
        annual = decode(path.read_bytes()) if path.is_file() else None
        result = operations.render(self.fcfg, self.root, self.status, self.backups,
                                   self.status / "index.html", annual=annual, cache=self.review_bins)
        return dict(state="rendered", page=result)

    def run(self, role, stop, *, once=False):
        tick = {"writer": 0.4, "receiver": 0.3, "dashboard": 60, "feedback": 300}.get(role, 1)
        target = self.status / (role + ".json")
        last = None
        written = 0
        total = 0
        with collector_lock(self.root / ("service-" + role)), ExitStack() as stack:
            self.fence()
            if role in ("annual", "annualplan"):
                from . import annual_service
                if role == "annualplan":
                    q, frozen = annual_service.prepare(self, stack)
                    job = lambda: q.project(frozen)
                else:
                    verifier = annual_service.Service(self, stack)
                    job = lambda: verifier.tick(once=once)
            else:
                job = getattr(self, role)
            while not stop.is_set():
                self.fence()
                start = time.monotonic()
                try:
                    result = job()
                except CollectorBusy:
                    if once:
                        raise
                    stop.wait(0.25)
                    continue
                except Exception as e:
                    save(target, dict(at=time.time(), state="error", reason=type(e).__name__), replace=True)
                    raise
                now = time.time()
                state = result["state"]
                total += result.get("frames", 0) + result.get("batches", 0)
                if (once or state != last or state not in ("idle", "checking", "projected", "cooldown")
                        or now - written >= (10 if role in ("annual", "annualplan") else 30)):
                    result.update(at=now, duration=time.monotonic()-start, total=total,
                                  resident=process_resident_bytes(), free=shutil.disk_usage(self.root).free)
                    if role == "writer":
                        result.update(edition_v1=True, cdx_page_v1=True, cdx_authority=self.owner["authority"])
                    save(target, result, replace=True)
                    written = now
                    last = state
                    if once or state not in ("idle", "received", "consumed"):
                        print(wire(result).decode(), flush=True)
                if once:
                    return result
                if state in ("received", "consumed", "checking", "projected"):
                    continue
                stop.wait(tick if state not in ("error", "memory_pressure", "disk_pressure") else 5)


def mirror(config):
    node = Node(config)
    require(node.role == "consumer" and not node.values.get("controller"), "not a mirror")
    source = node.values["mirror"]
    client = node.client(source)
    return replica.pull(client, node.root, authority=digest(source["authority"]),
                        kind=node.kind, reserve=integer(source["reserve"]))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("writer", "receiver", "backup", "mirror", "dashboard", "restore", "doctor",
                                         "annualplan", "annual", "feedback"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--sha256")
    parser.add_argument("--destination", type=Path)
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args(argv)
    os.umask(0o077)
    if args.role == "mirror":
        print(wire(mirror(args.config)).decode())
    elif args.role == "restore":
        meta = checkpoint.restore(args.archive, digest(args.sha256), args.destination)
        print(wire(replica._reference(meta)).decode())
    elif args.role == "doctor":
        node = Node(args.config)
        meta = decode((node.root / ".checkpoint").read_bytes())
        print(wire(doctor(node.inbox(), args.baseline, meta)).decode())
    else:
        stop = threading.Event()
        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, lambda *args: stop.set())
        Controller(args.config).run(args.role, stop, once=args.once or args.role == "backup")


if __name__ == "__main__":
    main()
