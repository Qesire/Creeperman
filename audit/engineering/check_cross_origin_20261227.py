"""Measure work-conserving dispatch under isolated pressure on three TLS origins.

Run with PYTHONPATH=src and OpenSSL. One D140 CLI Worker, one parser and one
direct consumer, on a private real-time fixture. A first 429 pushes one
job into retry and leaves a second high-priority one awaiting that origin.
While another origin is slow, publish independent jobs to the third origin.
Use the controller's attempt times and a separate record of real TLS requests.
No external I/O, synthetic time, budget resets or edits to queue state.
Each fast/slow/fast block reports medians over its final eight requests and
peak healthy GETs over all sixteen. The second throttled original may run
after the provider hold. The first failed original retains its longer retry.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.client import HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import ssl
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Lock, Timer
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit

from check_download_pipeline_20261227 import KIND, RULES, certificate, prepare, serve, sweep
from creeperman.d140 import channels, cli, direct, evidence, transport
from creeperman.d140.common import MIB, database, require, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox

HOSTS = ["throttled.example.org", "slow.example.org", "healthy.example.org"]
RETRY = 3
TAIL = 4.5
PHASES = (0.008, 0.32, 0.008)
PER_PHASE = 16
HEALTHY = PER_PHASE * len(PHASES)
LINES = 16


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        origin = self.server
        require(self.headers["Host"] == HOSTS[origin.index], "misdirected GET")
        code = 200
        if self.path == "/robots.txt":
            body = RULES
        else:
            with origin.lock:
                if origin.index == 2:
                    origin.order[self.path] = origin.seen
                phase = origin.seen // PER_PHASE
                origin.seen += 1
            if origin.index == 0 and origin.seen == 1:
                code, body = 429, b""
            else:
                body = origin.files[self.path]
                if origin.index == 1:
                    origin.slow.set()
                sleep(TAIL if origin.index == 1 else PHASES[phase])
        self.send_response(code)
        if code == 429:
            self.send_header("Retry-After", str(RETRY))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def origins(stack, cert, key, objects, slow, calls, order):
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(cert, key)
    client = ssl.create_default_context(cafile=str(cert))
    ports, lock = {}, Lock()
    for i, host in enumerate(HOSTS):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.index, server.files = i, objects[host]
        server.slow, server.lock, server.seen, server.order = slow, lock, 0, order
        server.socket = server_tls.wrap_socket(server.socket, server_side=True)
        ports[host] = stack.enter_context(serve(server))

    @contextmanager
    def local(url, agent, timeout, *, headers=None, check_deadline):
        p = urlsplit(url)
        require(p.scheme == "https" and p.netloc in ports and not p.query
                and (p.path == "/robots.txt" or p.path in objects[p.netloc]), "outside fixture")
        check_deadline()
        conn = HTTPSConnection("127.0.0.1", ports[p.netloc], timeout=timeout, context=client)
        start = time()
        try:
            conn.request("GET", p.path, headers={**(headers or {}), "Host": p.netloc})
            with conn.getresponse() as response:
                try:
                    yield response
                finally:
                    with lock:
                        calls.append((url, start, time(), response.status))
        finally:
            conn.close()

    return local


def trial(folder, cert, key):
    policies = {f"p{i}": dict(hosts=[host], requests=2*(HEALTHY+4), window_seconds=3600,
                bytes=(HEALTHY+4)*MIB, interval_s=0, adaptive=dict(initial_s=.03))
                for i, host in enumerate(HOSTS)}
    hub = Frontier(folder/"hub", workers={"w":["cdxj"]}, consumer_id="pc", data_kind=KIND,
                   providers=policies, publisher=dict(reserve_bytes=0, claimants=["w"],
                   parallel=list(policies)), idle_seconds=1)
    deferred = []

    # prepare() generates a round-robin triple. Use the real queue only
    # for two throttled originals, one slow original and all healthy ones.
    def enqueue(source, **options):
        i = int(options["provider"][1:])
        if i == 2:
            deferred.append((source, options))
        elif len(deferred) < (2 if i == 0 else 1):
            hub.enqueue(source, priority=2-i, **options)

    objects, _ = prepare(SimpleNamespace(enqueue=enqueue), HOSTS, HEALTHY*3, LINES, False)
    slow, finish = Event(), Event()
    intake = direct.Intake(hub, folder/"spool", nodes=["w"], reserve=0)
    inbox = Inbox(folder/"pc", "pc", KIND, disk_reserve=0, backlog_bytes=128*MIB)
    tokens = {n: secrets.token_urlsafe(40) for n in ("w", "pc")}
    (folder/"token").write_text(tokens["w"], encoding="ascii")
    calls, results, order = [], [], {}
    args = SimpleNamespace(command="work", continuous=True, stop_file=folder/"stop", pause_file=None)

    def publish():
        require(slow.wait(10), "slow source never started")
        sleep(.10)
        for i, (source, options) in enumerate(deferred):
            if i and i % 8 == 0:
                sleep(.06)
            hub.enqueue(source, **options)

    def consume():
        total = 0
        while True:
            stopping = finish.is_set()
            receipt = direct.absorb(hub, intake.root, inbox, limit=16)
            require(not receipt["errors"], "inbox error")
            total += receipt["acked"]
            if stopping:
                return total
            finish.wait(.06)

    def log(item):
        require(item["state"] in ("complete", "retry", "waiting"), "unexpected " + str(item.get("reason")))
        if item["state"] != "waiting":
            results.append(item)
            if len(results) == HEALTHY+3:
                args.stop_file.touch()

    with ExitStack() as stack:
        opener = origins(stack, cert, key, objects, slow, calls, order)
        stack.enter_context(patch.object(channels, "cpu_capacity", lambda: 1))
        port = stack.enter_context(serve(transport.Server(("127.0.0.1", 0), tokens, frontier=hub,
                                       intake=intake, cert_file=cert, key_file=key)))
        save(folder/"worker.json", dict(state="worker", role="worker", node_id="w", data_kind=KIND,
             capabilities=["cdxj"], push=True, outbox=dict(soft=128*MIB, hard=192*MIB, reserve=0),
             control=dict(origin="https://127.0.0.1:"+str(port), token_file="token", ca_file="../local.pem")))
        node = cli.Node(folder/"worker.json")
        original = node.job

        def job(command):
            tick = original(command)
            tick.__self__.opener = opener
            return tick
        node.job = job
        pool = stack.enter_context(ThreadPoolExecutor(2))
        producer, receiver = pool.submit(publish), pool.submit(consume)
        timer = Timer(24, args.stop_file.touch)
        timer.start()
        try:
            with patch.object(cli, "_log", log):
                node.execute(args)
        finally:
            timer.cancel()
            finish.set()
        producer.result()
        require(receiver.result() == HEALTHY+2, "missing inbox receipts")
        for slot in channels.open_jobs(node, stack, 1).values():
            slot.tick(paused=True)
            require(slot.box.journal()[0] is None, "unfinished journal")
            with database(slot.box.path) as db:
                require(not db.execute("SELECT 1 FROM files").fetchone(), "leftover bytes")
    return measure(hub, inbox, results, calls, objects, order)


def gaps(spans, start, stop):
    """Wall time with no activity over [start,stop), merging nested intervals."""
    empty, cursor = [], start
    for a, b in sorted(spans):
        if a >= stop:
            break
        if cursor < a:
            empty.append(a-cursor)
        cursor = max(cursor, b)
    if cursor < stop:
        empty.append(stop-cursor)
    return dict(total_ms=round(sum(empty)*1000, 2), max_ms=round(max(empty, default=0)*1000, 2))


def measure(hub, inbox, results, calls, objects, order):
    with database(hub.path) as db:
        rows = [dict(r) for r in db.execute("""SELECT a.*,t.description,t.enqueued,t.provider,t.not_before
            FROM attempts a JOIN tasks t USING(task_id) ORDER BY a.issued""")]
        budgets = {r["provider"]:(r["requests"],r["bytes"]) for r in db.execute("SELECT * FROM providers")}
        states = dict(db.execute("SELECT state,count(*) FROM tasks WHERE provider='p0' GROUP BY state"))
        delivery = db.execute("""SELECT count(*),count(DISTINCT task_id) FROM batches
            WHERE state='CLEANED' AND lost IS NULL AND received IS NOT NULL""").fetchone()
        require(tuple(delivery) == (HEALTHY+2,)*2, "missing cleanup")
    require(len(rows) == len(results) == len({r["task_id"] for r in rows}) == HEALTHY+3 and
            {r["parsers"] for r in results} == {1}, "bad worker or attempts")
    metrics = {r["task_id"]:r for r in results}
    by_provider = [[r for r in rows if r["provider"] == f"p{i}"] for i in range(3)]
    (refusal, recovered), (tail,), good = by_provider
    until = refusal["reported"] + RETRY
    require(refusal["outcome"] == "retry" and refusal["reason"] == "service_backoff_429"
            and refusal["retry_after"] == RETRY and states.get("DEFERRED") == 1
            and refusal["not_before"] >= refusal["reported"]+30
            and recovered["issued"] >= until
            and recovered["task_id"] != refusal["task_id"]
            and max(r["reported"] for r in rows) < refusal["not_before"], "cooldown or retry lost")
    require(all(r["outcome"] == "complete" for r in good + [tail, recovered]), "incomplete healthy task")
    for i, group in enumerate(by_provider):
        expected = 0
        for row in group:
            url = json.loads(row["description"])["source_url"]
            path = urlsplit(url).path
            (get,) = [call for call in calls if call[0] == url]
            _, a, b, status = get
            require(status == (429 if row is refusal else 200) and row["issued"] <= a < b <= row["reported"]
                    and row["node_id"] == "w" and not row["late"] and not row["unknown"]
                    and row["requests"] == 2, "HTTP or grant mismatch")
            row.update(start=a, end=b)
            if i == 2:
                row["ordinal"] = order[path]
            expected += len(RULES)+(len(objects[HOSTS[i]][path]) if row is not refusal else 0)
        physical = [c for c in calls if urlsplit(c[0]).hostname == HOSTS[i]]
        if i == 0:
            require(sum(c[1] >= until for c in physical) == 2
                    and not any(refusal["end"] < c[1] < until for c in physical),
                    "HTTP inside Retry-After")
        require(budgets[f"p{i}"] == (len(physical),expected) == (len(group)*2,sum(r["bytes"] for r in group)),
                "source accounting mismatch")
    items = inbox.ready(HEALTHY+3)
    require(len(items) == HEALTHY+2, "inbox incomplete")
    for item in items:
        manifest = item["manifest"]
        require(not item["late"] and len(list(evidence.records(inbox.file(manifest["batch_id"]),
                item["task"], manifest, hub.limits))) == LINES, "invalid evidence")
    # Until the final healthy issue a positive ready count is observed when
    # more tasks have been enqueued than leased. No-lease gaps over that set
    # are an upper bound on starvation; transient local pressure may also apply.
    ready = list(zip(sorted(r["enqueued"] for r in good), sorted(r["issued"] for r in good)))
    busy = [(r["issued"], r["reported"]) for r in rows]
    busy_healthy = [(r["issued"],r["reported"]) for r in good]
    work = [(r["start"], r["end"]) for r in good]
    ready_periods = []
    for a, b in ready:
        require(a <= b, "lease predates submission")
        if ready_periods and a <= ready_periods[-1][1]:
            ready_periods[-1] = (ready_periods[-1][0], max(b, ready_periods[-1][1]))
        else:
            ready_periods.append((a, b))

    def idle(spans):
        samples = [gaps(spans, a, b) for a, b in ready_periods]
        return dict(total_ms=round(sum(s["total_ms"] for s in samples),2),
                    max_ms=max(s["max_ms"] for s in samples))

    during = [r for r in good if refusal["reported"] < r["issued"] < until]
    overlap = [r for r in during if tail["start"] < r["issued"] < r["reported"] < min(tail["end"], until)]
    require(len(overlap) >= 3, "no useful cross-source refill")
    by_start = sorted(good, key=lambda r: r["ordinal"])
    require([r["ordinal"] for r in by_start] == list(range(HEALTHY)), "incorrect server order")
    require(min(r["enqueued"] for r in good) > tail["start"], "pre-filled healthy queue")
    phases = []
    for i, lag in enumerate(PHASES):
        block = by_start[i*PER_PHASE:(i+1)*PER_PHASE]
        sample = [metrics[r["task_id"]] for r in block[-8:]]
        phases.append(dict(delay_ms=int(lag*1000), download_ms=round(median(r["download_ms"] for r in sample), 3),
                     window=median(r["download_limit"] for r in sample),
                     target=median(r["target"] for r in sample),
                     peak_gets=sweep([(r["start"],r["end"]) for r in block])[0]))
    require(phases[1]["window"] > max(phases[0]["window"], phases[2]["window"]), "window not adaptive")
    return dict(attempts=len(rows), healthy=len(good), acked=len(items), cleaned=len(items),
                physical_requests=len(calls), charged_bytes=sum(b[1] for b in budgets.values()),
                rejected_requests=1, throttled_attempts=len(by_provider[0]), throttled_remaining=states,
                provider_hold_s=round(until-refusal["reported"],3), phase_medians=phases,
                during_hold_issued=len(during), during_hold_and_slow_issued_and_reported=len(overlap),
                during_slow_issued_and_reported=sum(tail["start"] < r["issued"] < r["reported"] < tail["end"]
                                                    for r in good),
                recovered_after_429_s=round(recovered["issued"]-refusal["end"], 4),
                recovery_delay_ms=round((recovered["issued"]-until)*1000, 2),
                failed_task_deferred_s=round(refusal["not_before"]-refusal["reported"], 3),
                other_issued_after_429=all(r["issued"] > refusal["reported"] for r in good),
                observed_after_429_s=round(max(r["reported"] for r in rows)-refusal["end"], 3),
                first_healthy_get_ms=round((min(r["start"] for r in good)-ready[0][0])*1000, 2),
                slow_bonus_peak=max(r["slow_downloads"] for r in results),
                first_healthy_claim_ms=round((good[0]["issued"]-min(r["enqueued"] for r in good))*1000,2),
                elapsed_s=round(max(b for a,b in busy)-min(a for a,b in busy),3),
                healthy_ready_s=round(sweep(ready)[2], 4), ready_without_lease=idle(busy),
                healthy_lease_coverage=round(1-idle(busy_healthy)["total_ms"]/(1000*sweep(ready)[2]), 5),
                ready_without_healthy_lease=idle(busy_healthy), ready_without_healthy_get=idle(work))


def run():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        cert, key = certificate(root)
        trials = [trial(root/str(i), cert, key) for i in range(3)]

    def key(name):
        return median(r[name] for r in trials)

    summary = dict(recovery_delay_ms=key("recovery_delay_ms"),
        ready_without_healthy_lease_ms=median(
        r["ready_without_healthy_lease"]["total_ms"] for r in trials),
        longest_without_healthy_lease_ms=max(r["ready_without_healthy_lease"]["max_ms"] for r in trials),
        healthy_lease_coverage=key("healthy_lease_coverage"),
        first_healthy_claim_ms=key("first_healthy_claim_ms"), first_healthy_get_ms=key("first_healthy_get_ms"),
        phase_medians=[{k:median(r["phase_medians"][i][k] for r in trials)
                        for k in trials[0]["phase_medians"][i]} for i in range(len(PHASES))])
    return dict(production=False, net_eed=None, tls_loopback=True, fixture=KIND, workers=1, parsers=1,
                summary=summary,
                slow_s=TAIL, retry_after_s=RETRY, phase_size=PER_PHASE, trials=trials)


if __name__ == "__main__":
    print(json.dumps(run(), indent=2, sort_keys=True))
