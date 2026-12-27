"""Exercise work --continuous on 116 retained search pages with one TLS identity.

Run on a loopback-capable machine with OpenSSL and the private publisher replay
specified by D140_SUPPLY_INPUTS. Only the authenticated local control plane is
online. The benchmark does not issue any source request or settle any rows.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import json
import os
from math import ceil
from pathlib import Path
import secrets
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event, Lock, Thread
from time import monotonic, sleep, time

from check_publisher_field_20261227 import PREFIX, d, load
from creeperman import source_review
from creeperman.d140 import direct, evidence, potential, transport
from creeperman.d140.common import MIB, database, decode, fingerprint, require, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import slot_roots
from creeperman.d140.publisher_feed import Feed
from creeperman.d140.publisher_window import HOST, _store


def prepare(folder, archive):
    _, data, order, *_ = load(archive)
    store = folder/"print"
    store.mkdir()
    for url in [d.HOME, d.HOME+"books", *order]:
        if url in data:
            ref, raw = data[url]["ref"], data[url]["body"]
        else:
            ref, raw = d._receipt(archive/"search", "print", url)
        require(_store(store, raw) == ref["sha256"], "changed replay page")
        save(store/(fingerprint(url)+".json"), ref)
    cert, key = folder/"local.pem", folder/"local.key"
    cfg = folder/"openssl.cnf"
    cfg.write_text("[req]\ndistinguished_name=dn\n[dn]\n")
    subprocess.run(["openssl", "req", "-config", str(cfg), "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "1", "-keyout", str(key), "-out", str(cert),
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"],
                   capture_output=True, timeout=20, check=True,
                   env={**os.environ, "MSYS2_ARG_CONV_EXCL":"*"})
    return data


@contextmanager
def listener(folder, hub, intake, tokens):
    with transport.Server(("127.0.0.1", 0), tokens, frontier=hub, intake=intake,
                          cert_file=folder/"local.pem", key_file=folder/"local.key") as server:
        thread = Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield "https://127.0.0.1:"+str(server.server_port)
        finally:
            server.shutdown()
            thread.join()


def launch(config):
    stop = config.with_suffix(".stop")
    command = [sys.executable, "-m", "creeperman.d140", "--config", str(config),
               "work", "--continuous", "--stop-file", str(stop)]
    return command, stop


def interrupt(config, intake):
    """Lose both upload replies after durable deposits, before local ACK."""
    receive = intake.receive
    two, release, guard = Event(), Event(), Lock()
    deposited = set()

    def hold(*args, **kwargs):
        reply = receive(*args, **kwargs)
        with guard:
            deposited.add(reply["attempt_id"])
            if len(deposited) == 2:
                two.set()
        require(release.wait(20), "missing interruption")
        return reply

    command, _ = launch(config)
    with TemporaryFile() as output:
        intake.receive = hold
        try:
            with subprocess.Popen(command, stdout=output) as worker:
                try:
                    require(two.wait(15), "did not receive two deposits")
                finally:
                    if worker.poll() is None:
                        worker.kill()
                    worker.wait(timeout=10)
        finally:
            intake.receive = receive
            release.set()
    pending = set()
    for root in slot_roots(config.parent/"worker").values():
        with database(root/"outbox.sqlite") as db:
            phase, body = db.execute("SELECT phase,body FROM journal").fetchone()
            require(phase == "REPORT", "worker already accepted a reply")
            pending.add(decode(body)["attempt_id"])
    require(pending == deposited and len(pending) == 2, "lost the interrupted attempts")
    return pending


def execute(config, hub, intake, inbox, count):
    command, stop = launch(config)
    # The CLI runs normally, including its own Node.execute() and resource sizing.
    # Drain on the PC after all reports, allowing out-of-order unlink confirmation.
    with TemporaryFile() as output, subprocess.Popen(command, stdout=output) as worker:
        try:
            start = monotonic()
            acked = 0
            with database(hub.path) as db:
                while monotonic()-start < 120:
                    require(worker.poll() is None, "worker stopped before cleanup")
                    reported, cleaned = db.execute("""SELECT count(*),count(cleaned) FROM batches""").fetchone()
                    if reported == count and acked < count:
                        intake.account("w")
                        receipt = direct.absorb(hub, intake.root, inbox, limit=count)
                        require(not receipt["errors"], "direct delivery failed")
                        acked += receipt["acked"]
                    if cleaned == count and acked == count:
                        break
                    sleep(.02)
                else:
                    raise TimeoutError("waiting for complete TLS delivery")
        finally:
            stop.touch()
            try:
                require(worker.wait(timeout=15) == 0, "unclean worker shutdown")
            except subprocess.TimeoutExpired:
                worker.kill()
                raise
        output.seek(0)
        reports = [decode(line) for line in output]
    complete = [r for r in reports if r.get("state") == "complete"]
    require(len(complete) == len({r["task_id"] for r in complete}) == count, "invalid worker results")
    return complete


def measure(rows, results):
    attempts = [(r["issued"], r["reported"]) for r in rows]
    # The controller owns both timestamps. End leases before counting starts
    # at the same time. These intervals include dispatch, delivery and accounting.
    active = peak = overlap = 0
    for _, delta in sorted((t, step) for start,end in attempts for t,step in ((start,1),(end,-1))):
        overlap += int(delta == 1 and active > 0)
        active += delta
        peak = max(active, peak)
    span = max(end for _,end in attempts)-min(start for start,_ in attempts)
    # started_at uses the server clock from the grant and a monotonic delta.
    # Keep the result separate from lease occupancy. elapsed_ms includes
    # Worker._collect's local waits and excludes delivery. Round down to
    # avoid treating a rounded-up millisecond as evidence of earlier work.
    local_end = [(r["issued"], r["started_at"]+max(0, r["elapsed_ms"]-1)/1000) for r in rows]
    early = sum(any(begin < issued < end for begin,end in local_end) for issued,_ in attempts)
    claim = sorted(r["claim_ms"] for r in results)
    return dict(issued_before_prior_local_finish=early,
                claim_p50_ms=median(claim), claim_p95_ms=claim[ceil(.95*len(claim))-1],
                lease_peak=peak, overlapping_grants=overlap, grant_to_report_s=round(span,4),
                mean_leases=round(sum(end-start for start,end in attempts)/span,3),
                reports_per_s=round(len(attempts)/span,3))


def trial(folder, name, data, width, *, restart=False):
    root = folder/name
    root.mkdir()
    hub = Frontier(root/"hub", data_kind="recorded", consumer_id="pc", workers={"w":["html"]},
                   providers={"print":dict(hosts=[HOST], interval_s=3, requests=1, bytes=MIB, window_seconds=3600)},
                   publisher=dict(reserve_bytes=0, claimants=["w"]))
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", time())
    feed = Feed(hub, folder, terms={"zh":list(PREFIX)}, provider="print", shared_inputs=True,
                max_pending=len(data))
    require(feed.tick()["created"] == len(data) == 116, "incomplete backlog")
    inbox = Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=128*MIB)
    intake = direct.Intake(hub, root/"spool", nodes=["w"], reserve=0)
    tokens = {n:secrets.token_urlsafe(40) for n in ("w","pc")}
    config = root/"worker.json"
    (root/"token").write_text(tokens["w"], encoding="ascii")
    with listener(folder, hub, intake, tokens) as origin:
        settings = dict(state="worker", node_id="w", role="worker", data_kind="recorded",
                        inputs="../print", capabilities=["html"], push=True,
                        outbox=dict(soft=128*MIB, hard=192*MIB, reserve=0),
                        control=dict(origin=origin, token_file="token", ca_file="../local.pem"))
        if width is not None:
            settings["concurrency"] = width
        save(config, settings)
        if restart:
            pending = interrupt(config, intake)
            save(config, dict(settings, concurrency=1), replace=True)
        results = execute(config, hub, intake, inbox, len(data))
    with database(hub.path) as db:
        rows = list(db.execute("SELECT * FROM attempts"))
        require(len(rows) == len(data) and {r["node_id"] for r in rows} == {"w"} and
                {r["task_id"] for r in rows} == {r["task_id"] for r in results} and
                all(r["outcome"] == "complete" and r["issued"] < r["reported"] < r["expires"]
                    and r["late"] == r["requests"] == r["bytes"] == 0 for r in rows),
                "incorrect task or lease")
        require(db.execute("SELECT count(*) FROM direct_reports").fetchone()[0] == len(data)
                and db.execute("SELECT count(*) FROM producer_retired").fetchone()[0] == len(data)
                and db.execute("""SELECT count(DISTINCT task_id) FROM batches
                                  WHERE state='CLEANED' AND lost IS NULL AND received IS NOT NULL
                                  AND cleaned IS NOT NULL""").fetchone()[0] == len(data),
                "missing direct receipt, ACK or retirement")
        require(not db.execute("SELECT 1 FROM providers WHERE requests>0").fetchone(), "source was requested")
    for path in slot_roots(root/"worker").values():
        with database(path/"outbox.sqlite") as db:
            require(not db.execute("SELECT 1 FROM files").fetchone()
                    and not db.execute("SELECT 1 FROM anomalies").fetchone()
                    and not db.execute("SELECT 1 FROM journal WHERE phase IS NOT NULL").fetchone(),
                    "unfinished slot")
    matches = 0
    urls = set()
    for item in inbox.ready(len(data)+1):
        task, manifest = item["task"],item["manifest"]
        url = task["source_url"]
        require(url in data and url not in urls and not item["late"], "wrong inbox page")
        urls.add(url)
        rows_in = evidence.records(inbox.file(manifest["batch_id"]), task, manifest, hub.limits)
        observed = Counter(source_review._directory_entry_key(r["record"]) for r in rows_in
                           if r["record_type"] == "observation" and r["record"].get("kind") == "html_reference"
                           and (r["record"].get("extraction") or {}).get("status", "accepted") == "accepted")
        expect = data[url]["rows"]
        require(all(observed[source_review._entry_selector_key(e["selector"])] == 1 for e in expect),
                "missing or ambiguous entry")
        matches += len(expect)
    require(urls == set(data) and matches == 1954, "incomplete evidence delivery")
    if restart:
        replayed = [r for r in results if r["attempt_id"] in pending]
        require(len(replayed) == 2 and {r["slot"] for r in replayed} == {0,1} and
                all(r["slot"] == 0 or r["attempt_id"] in pending for r in results),
                "did not drain secondary journal after downsizing")
        return dict(production=False, net_eed=None, source_requests=0, tls_loopback=True,
                    interrupted_deposits=len(pending), resumed_reports=len(replayed),
                    initial_slots=width, restart_slots=1, attempts=len(rows),
                    acked=len(urls), cleaned=len(urls), selectors=matches)
    measured = measure(rows, results)
    allowed = [r.get("admission",r.get("target",1)) for r in results]
    require(measured["lease_peak"] == 1 if width == 1 else measured["lease_peak"] > 1,
            "expected overlap requires a machine with spare capacity")
    return dict(**measured, slots_with_completions=len({r.get("slot",0) for r in results}),
                capacity_peak=max(r.get("capacity",1) for r in results),
                target_peak=max(r.get("target",1) for r in results),
                admission_p50=median(allowed), admission_peak=max(allowed),
                identities=1, acked=len(urls), cleaned=len(urls), selectors=matches)


def run(folder, archive, rounds):
    data = prepare(folder, archive)
    modes = {"one":1, "default":None}
    results = {k:[] for k in modes}
    for i in range(rounds):
        for mode in (list(modes) if i%2 == 0 else reversed(modes)):
            results[mode].append(trial(folder, mode+str(i), data, modes[mode]))
    rates = {k:median(t["reports_per_s"] for t in trials) for k,trials in results.items()}
    return dict(production=False, net_eed=None, source_requests=0, tls_loopback=True,
                median_reports_per_s=rates, trials=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, choices=range(1,11), default=3)
    parser.add_argument("--restart-only", action="store_true",
                        help="stop the isolated child with two unconfirmed reports and resume with one slot")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        folder, archive = Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"])
        if args.restart_only:
            result = trial(folder, "restart", prepare(folder, archive), 2, restart=True)
        else:
            result = run(folder, archive, args.rounds)
    print(json.dumps(result, sort_keys=True, indent=2))
