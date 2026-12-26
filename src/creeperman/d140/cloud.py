"""Independent services for the D140 controller. No request handler can run settlement."""
from __future__ import annotations

import argparse
import hashlib
import http.client
import os
import shutil
import signal
import socket
import sqlite3
import ssl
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
from .common import decode, digest, fingerprint, integer, mkdir, require, save, wire


def machine():
    identity = Path("/etc/machine-id")
    raw = identity.read_bytes() if identity.is_file() else socket.gethostname().encode()
    return hashlib.sha256(raw).hexdigest()


class _ReceiverBusy(Exception):
    def __init__(self, cause, delay=None):
        self.reason = type(cause).__name__
        self.delay = delay


class _ReceiverControl:
    """Read the local grant database, but send ACKs to its existing RPC owner."""

    def __init__(self, node, inbox):
        from .registry import address
        from .transport import Client

        config, listen = node.values["frontier"], node.values["listen"]
        self.consumer, self.kind = config["consumer_id"], node.kind
        self.path = node.root / "frontier.sqlite"
        require(node.role == "frontier" and self.consumer == inbox.consumer and self.kind == inbox.kind
                and self.consumer not in config["workers"], "wrong receiver authority")
        with portal.readonly(self.path) as db:
            identity = db.execute("SELECT value FROM identity WHERE name='frontier-v1'").fetchone()
            require(identity and identity[0] == wire([self.kind, self.consumer]), "foreign Frontier")

        host, port = listen["host"], integer(listen["port"], 1, 65535)
        if host not in ("127.0.0.1", "::1"):
            address(host)
        ipv6 = ":" in host
        local_ack = node.ack_unix()
        if not local_ack:
            # In TCP mode only, verify this address belongs to the controller.
            # AF_UNIX-only receivers instead verify the peer UID and socket inode.
            with socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET) as probe:
                probe.bind((host, 0))
        endpoint = f"[{host}]" if ipv6 else host
        origin = f"https://{endpoint}:{port}"
        pem = node.path(listen["cert_file"]).read_text(encoding="ascii")
        leaf, end, _ = pem.partition("-----END CERTIFICATE-----")
        require(end and leaf.strip().startswith("-----BEGIN CERTIFICATE-----"), "missing Frontier certificate")
        pin = hashlib.sha256(ssl.PEM_cert_to_DER_cert(leaf.lstrip() + end)).hexdigest()
        self.client = Client(origin, node.secret(listen["token_files"][self.consumer]),
                             limits=node.limits, ca_pem=pem, certificate_sha256=pin,
                             ack_root=node.root if local_ack else None)
        # Permit a private CA's configured leaf as the local trust anchor.
        # Host, validity and the exact leaf pin are still checked before auth.
        self.client.context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN

    def ack_batch(self, consumer, body):
        from .transport import RemoteError

        require(consumer == body["consumer_id"] == self.consumer, "wrong ACK actor")
        checksum = fingerprint({"method": "ack_batch", "body": body})
        try:
            result = self.client.ack_batch(consumer, body)
        except RemoteError as exc:
            if exc.status != 503:
                raise
            raise _ReceiverBusy(exc, exc.retry_after_s) from exc
        except (ConnectionError, TimeoutError, http.client.IncompleteRead, ssl.SSLEOFError) as exc:
            raise _ReceiverBusy(exc) from exc
        # A response from a different database on this machine does not
        # authorize a transition. The RPC owner commits before its response.
        with portal.readonly(self.path) as db:
            row = db.execute("""SELECT digest,response FROM operations
                WHERE actor=? AND request_id=? AND method='ack_batch'""", (consumer, body["request_id"])).fetchone()
            require(row and row["digest"] == checksum and row["response"] == wire(result),
                    "uncommitted or foreign Frontier ACK")
        return result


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
                data_kind=kind, shared_frozen_index=True, pool_policies=True, receipt_only=True)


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
    _receiver_progress = None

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
        self.review_pool = None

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
            listen = node.values.get("listen", {})
            available = (all(listen.get(k) for k in ("host", "port", "cert_file"))
                         and self.inbox.consumer in listen.get("token_files", {}))
            via_owner = self.cfg.get("ack_via_frontier", available)
            require(type(via_owner) is bool and (not via_owner or available), "missing Frontier ACK endpoint")
            require(not node.ack_unix() or via_owner, "local ACK requires the Frontier owner")
            self.control = _ReceiverControl(node, self.inbox) if via_owner else node.frontier()
        return self.control

    def receiver(self):
        result = direct.absorb(self.frontier(), self.spool, self.inbox, progress=self._receiver_progress)
        progressed = result["frames"] or result["acked"]
        if result["errors"]:
            state = "partial" if progressed else "error"
        else:
            state = "received" if result["deposits"] or progressed else "idle"
        return dict(state=state, **result)

    def writer(self):
        primary = self._review()
        # One owner and the same settlement lock for both types of evidence.
        # The network service queues candidates and can never publish A.
        if primary["state"] not in ("idle", "consumed"):
            return primary
        from . import custodian_awards, edition_awards
        group = integer(self.cfg.get("group", 24), 1)
        approved = self.status.parent / "edition-approved"
        for result in (edition_awards.drain(self.inbox, self.settings, approved, fence=self.fence, limit=group),
                       custodian_awards.drain(self.inbox, self.settings, fence=self.fence)):
            if result:
                self._merge(primary, result)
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
            self._merge(primary, secondary)
        return primary

    @staticmethod
    def _merge(primary, other):
        for key, value in other.items():
            if key not in ("state", "eed", "net", "batches"):
                primary[key] = value
        if other["state"] == "consumed":
            primary["state"] = "consumed"
        primary["net"] = primary.get("net", 0) + other.get("net", 0)
        primary["eed"] = str(Decimal(primary.get("eed", "0")) + Decimal(other.get("eed", "0")))

    def _review(self):
        if not self.inbox.has_ready():
            return dict(state="idle")
        # Only the main process opens A. The reusable pool validates independent
        # evidence streams under the normal CPU, memory and disk admission checks.
        workers = self.cfg.get("review_processes", "auto")
        lanes = local.parser_slots() if workers == "auto" else integer(workers, 1)
        result = local.consume(self.inbox, self.settings, processes=lanes, pool=self.review_pool,
                               limit=integer(self.cfg.get("group", 24), 1))
        entries = result.pop("batches", [])
        return dict(state=result["state"], batches=len(entries),
                    transport_only=sum("transport" in e for e in entries),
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
        from . import periodical_feedback, series_yield
        # The diagnostics and source-price projections can run before
        # annual follow-up is enabled. Configured inputs still fail closed.
        report = series_yield.tick(self) if self.cfg.get("followup") else dict(state="idle", series_enabled=False)
        report["diagnosis"] = periodical_feedback.tick(self)
        from . import source_price
        report["pricing"] = source_price.tick(self)
        return report

    def dashboard(self):
        path = self.status / "annual.json"
        annual = decode(path.read_bytes()) if path.is_file() else None
        result = operations.render(self.fcfg, self.root, self.status, self.backups,
                                   self.status / "index.html", annual=annual, cache=self.review_bins,
                                   controller_node=self.node)
        return dict(state="rendered", page=result)

    def run(self, role, stop, *, once=False):
        tick = {"writer": 0.4, "receiver": 0.3, "dashboard": 60, "feedback": 300}.get(role, 1)
        target = self.status / (role + ".json")
        last = None
        written = 0
        total = 0
        with collector_lock(self.root / ("service-" + role)), ExitStack() as stack:
            self.fence()
            if role == "receiver":
                # One run may have registered a page before a later ACK
                # lost its reply. Preserve completed pages over busy retries.
                self._receiver_progress = dict(frames=0, acked=0)
                stack.callback(setattr, self, "_receiver_progress", None)
            if role == "writer":
                stack.callback(setattr, self, "review_pool", None)
                self.review_pool = stack.enter_context(closing(local.ReviewPool()))
            if role in ("annual", "annualplan"):
                from . import annual_service
                if role == "annualplan":
                    q, frozen = annual_service.prepare(self, stack)
                    from .corroboration import Pool
                    pool = Pool(q)

                    def job():
                        report = q.project(frozen)
                        try:
                            delta = pool.tick()
                            report["corroboration"] = delta
                            if (delta["seq"] < delta["horizon"] or delta["settled"]
                                    or delta["priority"]) and report["state"] == "idle":
                                report["state"] = "projected"
                        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                            # Preserve independent annual capture access during recovery.
                            report["corroboration_error"] = type(exc).__name__
                        return report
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
                    result = dict(state="busy", reason="CollectorBusy", retry_after_s=.25)
                except Exception as e:
                    busy = isinstance(e, sqlite3.OperationalError) and (
                        getattr(e, "sqlite_errorcode", 0) & 255) == sqlite3.SQLITE_BUSY
                    if once or role != "receiver" or not (busy or isinstance(e, _ReceiverBusy)):
                        save(target, dict(at=time.time(), state="error", reason=type(e).__name__), replace=True)
                        raise
                    # Durable request and receipts survive a busy WAL or an
                    # unavailable RPC owner. Never switch to a second writer.
                    result = dict(state="busy", reason="SQLITE_BUSY" if busy else e.reason,
                                  retry_after_s=tick if busy else max(tick, e.delay or 0))
                now = time.time()
                state = result["state"]
                if role == "receiver":
                    total = self._receiver_progress["frames"]
                    result["acked_total"] = self._receiver_progress["acked"]
                else:
                    total += result.get("frames", 0) + result.get("batches", 0)
                if (once or state != last or state not in ("idle", "checking", "projected", "cooldown", "busy")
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
                if role == "feedback" and result.get("diagnosis", {}).get("pending"):
                    continue
                if state in ("received", "consumed", "checking", "projected"):
                    continue
                if role == "receiver" and state == "partial":
                    continue
                if state == "busy" and "retry_after_s" in result:
                    stop.wait(result["retry_after_s"])
                else:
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
                                         "annualplan", "annual", "feedback", "health"))
    parser.add_argument("--config", type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--sha256")
    parser.add_argument("--destination", type=Path)
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args(argv)
    os.umask(0o077)
    if args.role == "health":
        if not args.config:
            parser.error("health requires --config")
        print(wire(operations.health(Node(args.config))).decode())
    elif args.role == "mirror":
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
