"""Abrupt process termination at durable D140 boundaries. Only synthetic data and fake HTTP.

Run from a source distribution with tests and the package under test importable.
No shutdown hooks, network connections, cloud clients or credentials are used.
"""

from __future__ import annotations

import argparse
import io
import os
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from creeperman.d140 import feedback, history, local, registry
from creeperman.d140.common import DEFAULT_LIMITS, MIB, database, decode, fingerprint, require, save, sync, wire
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from d140_support import KIND, Fleet, cdx, config

PIN = fingerprint("synthetic-worker-build")
NODE = "spot-sim"
LIMITS = replace(DEFAULT_LIMITS, records=2)
STOPS = (
    "claim_committed",
    "response_pending",
    "frame_sealed",
    "report_committed",
    "cleanup_authorized",
    "cleanup_done",
)
EXIT = 72
RAW = b"".join(cdx("host" + str(i) + ".com") for i in range(4))


def open_site(root):
    f = Fleet(root, limits=LIMITS)
    f.central = Frontier(
        root / "control",
        workers=f.central.workers,
        consumer_id="pc",
        data_kind=KIND,
        providers=f.central.providers,
        limits=LIMITS,
        clock=f.clock,
        lease_seconds=60,
        elastic={"releases": [PIN], "affinity": True, "memory_bytes": {"cdxj": LIMITS.uncompressed}},
    )
    box = Outbox(root / "persist", NODE, KIND, soft=MIB, hard=2 * MIB, reserve=0)
    return f, box


def install(f):
    profile = dict(
        node_id=NODE,
        instance_id="sim-1",
        storage_identity="sim-disk",
        reader_identity="sim-reader",
        cloud="fixture",
        region="test",
        zone="test-1",
        capabilities=["cdxj"],
        sustained_vcpu=1,
        memory_total_bytes=4 * 1024 * MIB,
        memory_reserve_bytes=0,
        provisioning="spot",
        termination_action="STOP",
        expires_at=20000,
        release_sha256=PIN,
        address="100.100.0.5",
        port=8444,
        data_kind=KIND,
        reader_cert_sha256=fingerprint("offline-cert"),
        reader_token_sha256=fingerprint("offline-read"),
        worker_token_sha256=fingerprint("offline-work"),
    )
    registry.change(f.central, NODE, 0, record=profile)
    f.enqueue(RAW, node_id=NODE, online=True)


def worker(f, box, stop=None):
    @contextmanager
    def opener(url, agent, timeout):
        robots = url.endswith("/robots.txt")
        with (f.root / "requests.log").open("ab") as stream:
            stream.write(b"r" if robots else b"b")
            sync(stream)
        if stop == "response_pending" and not robots:
            os._exit(EXIT)
        body = io.BytesIO(b"" if robots else RAW)
        body.status = 404 if robots else 200
        body.getheaders = lambda: []
        yield body

    return Worker(box, f.central, clock=f.clock, limits=LIMITS, release=PIN, opener=opener)


def abrupt(root, stop):
    require(decode((root / "fixture.json").read_bytes()) == {"kind": KIND, "phase": stop}, "wrong drill root")
    f, box = open_site(root)

    def after(obj, method, test=bool):
        fn = getattr(obj, method)

        def wrapped(*args, **kwargs):
            result = fn(*args, **kwargs)
            if test(result):
                os._exit(EXIT)
            return result

        setattr(obj, method, wrapped)

    if stop == "claim_committed":
        after(f.central, "claim_batch", lambda r: r["tasks"])
    elif stop == "frame_sealed":
        after(box, "stage", lambda _: True)
    elif stop == "report_committed":
        after(f.central, "report_batch")
    elif stop == "cleanup_authorized":
        after(box, "accept_claim", lambda _: True)
    elif stop == "cleanup_done":
        after(box, "cleanup")
    worker(f, box, stop).tick()
    raise RuntimeError("abrupt termination boundary not reached")


def scenario(root, stop):
    root.mkdir()
    save(root / "fixture.json", {"kind": KIND, "phase": stop})
    f, box = open_site(root)
    install(f)
    pc = Inbox(root / "consumer", "pc", KIND, limits=LIMITS, disk_reserve=0, backlog_bytes=MIB, clock=f.clock)
    settings = config(root)
    history.freeze(pc.root, settings, isolation="retained_only")
    if stop.startswith("cleanup"):
        require(worker(f, box).tick()["state"] == "complete", "pre-ACK attempt failed")
        require(pc.pull(f.central, {NODE: box})["acked"] == 2, "pre-ACK failed")
    command = [sys.executable, "-B", __file__, "--child", str(root), "--stop", stop]
    child = subprocess.run(command, timeout=120, check=False)
    require(child.returncode == EXIT, "unexpected child result")
    f, box = open_site(root)
    f.now += 1
    w = worker(f, box)
    phase = box.journal()[0]
    for _ in range(4):
        w.tick()
        with database(f.central.path) as db:
            if db.execute("SELECT state FROM tasks").fetchone()[0] == "PRODUCED":
                break
        f.now += 61
    require(box.journal()[0] is None, "worker journal not reconciled")
    if not stop.startswith("cleanup"):
        require(len(f.pending()) == 2, "missing pending frames")
        for _ in range(2):
            w.tick()
        require(len(f.pending()) == 2, "lost frames while consumer offline")
        require(pc.pull(f.central, {NODE: box})["acked"] == 2, "missing ACK")
    require(not f.pending() and not pc.pull(f.central, {NODE: box})["acked"], "duplicate delivery")
    w.tick()
    w.tick()
    require(box.capacity()["used"] == 0, "not cleaned")
    local.consume(pc, settings, limit=8, processes=1)
    first = feedback.export(pc, root / "feedback")
    local.consume(pc, settings, limit=8, processes=1)
    second = feedback.export(pc, root / "feedback-again")
    require(
        first == second and first["net_keys"] == 4 and first["batches"] == 2, "duplicate or missing settlement"
    )
    raw = (root / "requests.log").read_bytes()
    with database(f.central.path) as db:
        frames = db.execute("SELECT manifest,state FROM batches").fetchall()
        spans = sorted(tuple(decode(row[0])["coverage"][k] for k in ("start", "end")) for row in frames)
        require(spans == [(1, 3), (3, 5)] and all(row[1] == "CLEANED" for row in frames), "wrong coverage")
        calls, unknown = db.execute("SELECT sum(requests),sum(unknown) FROM attempts").fetchone()
        charged, size = db.execute("SELECT requests,bytes FROM providers").fetchone()
        require(
            calls == len(raw) == charged and unknown == int(stop == "response_pending"), "lost request charges"
        )
        require(
            size == (MIB + len(RAW) if unknown else raw.count(b"b") * len(RAW)), "incorrect body accounting"
        )
        require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "frontier damage")
    registry.change(f.central, NODE, 1, state="draining")
    registry.change(f.central, NODE, 2, state="revoked")
    return dict(
        stop=stop,
        journal_at_restart=phase,
        requests=calls,
        body_attempts=raw.count(b"b"),
        unknown=unknown,
        charged_bytes=size,
        coverage=spans,
        cleaned=len(frames),
        settled_once=first["net_keys"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--stop", choices=STOPS)
    args = parser.parse_args()
    if args.child:
        abrupt(args.child, args.stop)
    with TemporaryDirectory() as directory:
        rows = []
        for stop in [args.stop] if args.stop else STOPS:
            receipt = scenario(Path(directory) / stop, stop)
            rows.append(receipt)
            print(wire(receipt).decode(), flush=True)
    if args.output:
        save(
            args.output,
            dict(
                data_kind=KIND,
                real_preemptions=0,
                real_requests=0,
                source_bytes=len(RAW),
                mechanism="os._exit after durable boundary; process restart on the same local filesystem",
                scenarios=rows,
            ),
        )


if __name__ == "__main__":
    main()
