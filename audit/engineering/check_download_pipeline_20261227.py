"""One real D140 worker, separate TLS loopback servers, delayed synthetic CDXJ.

Run with PYTHONPATH=src and OpenSSL installed. No external requests, retained
files, prescheduled leases, cost overrides or simulated clocks. The fixture
opener maps each approved synthetic host to a different local TLS port.
For the two-item late arrival test only, limit the reported CPU capacity to
one parser. Publish the second task 30 ms after the first original GET reaches
its server. Use --late-only to compare the same schedule on an older tree.
All elapsed spans use the controller's first issue and last report. GET spans
cover client TLS setup through response consumption, excluding robots. Thus
no_original_get_s also includes control, robots and reporting. The two extra
times subtract each mode's own zero-delay median from its delayed median.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from http.client import HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import ssl
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread, Timer
from time import sleep, time
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit

from creeperman.d140 import channels, cli, direct, evidence, transport
from creeperman.d140.common import MIB, database, require, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.source_semantics import describe

KIND = "synthetic_fixture"
RULES = b"User-agent: *\nAllow: /\n"


def certificate(folder):
    cert, key = folder/"local.pem", folder/"local.key"
    cfg = folder/"openssl.cnf"
    cfg.write_text("[req]\ndistinguished_name=dn\n[dn]\n")
    subprocess.run(["openssl", "req", "-config", str(cfg), "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "1", "-keyout", str(key), "-out", str(cert),
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"],
                   capture_output=True, timeout=20, check=True,
                   env={**os.environ, "MSYS2_ARG_CONV_EXCL":"*"})
    return cert, key


@contextmanager
def serve(server):
    with server:
        thread = Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        require(self.headers["Host"] == self.server.host, "wrong origin")
        body = RULES if self.path == "/robots.txt" else self.server.files[self.path]
        if self.path != "/robots.txt":
            self.server.arrived.set()
            sleep(self.server.delay)
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def origins(stack, objects, cert, key, delay, times, arrived):
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(cert, key)
    client = ssl.create_default_context(cafile=str(cert))
    ports = {}
    for host, files in objects.items():
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.arrived = arrived
        server.host, server.files, server.delay = host, files, delay
        server.socket = server_context.wrap_socket(server.socket, server_side=True)
        ports[host] = stack.enter_context(serve(server))
    lock = Lock()

    @contextmanager
    def open_local(url, agent, timeout, *, headers=None, check_deadline):
        p = urlsplit(url)
        require(p.scheme == "https" and p.netloc in ports and
                (p.path == "/robots.txt" or p.path in objects[p.netloc]), "unexpected fixture URL")
        check_deadline()
        conn = HTTPSConnection("127.0.0.1", ports[p.netloc], timeout=timeout, context=client)
        start = time()
        try:
            conn.request("GET", p.path, headers={**(headers or {}), "Host": p.netloc})
            with conn.getresponse() as response:
                yield response
                finish = time()
                require(response.status == 200 and response.length == 0, "incomplete response")
                with lock:
                    times.setdefault((p.netloc, p.path), []).append((start, finish))
        finally:
            conn.close()
    return open_local


def prepare(hub, hosts, count, lines, late):
    deferred = []
    objects = {host: {} for host in hosts}
    for i in range(count):
        provider = i % len(hosts)
        host, path = hosts[provider], f"/item/{i}.cdxj"
        url = "https://" + host + path
        body = b"".join(('org,example)/ 19990919111213 ' + json.dumps(dict(
            url=f"http://item{i}-{j}.example.org/", status="200", mime="text/html",
            digest="fixture")) + "\n").encode() for j in range(lines))
        objects[host][path] = body
        source = dict(source_id="fixture:"+str(i), origin_family=KIND, source_role="original",
                      source_url=url, format="cdxj", input=dict(sha256=sha256(body).hexdigest(), bytes=len(body)),
                      source_semantics=describe(dict(kind="file_descriptor", identity=url, url=url,
                          metadata_locator="synthetic-fixture:target-scope:"+str(i), temporalCoverage="1996/2001")))
        options = dict(provider=f"p{provider}", contract="fixture", transport="https",
                       requests_max=2, bytes_max=MIB, output_max_bytes=MIB)
        if i and late:
            deferred.append((source, options))
        else:
            hub.enqueue(source, **options)

    def later(arrived):
        require(arrived.wait(10), "first GET did not start")
        sleep(.03)
        for task, options in deferred:
            hub.enqueue(task, **options)
    return objects, later


def sweep(spans):
    edges = sorted((t, mark) for start, end in spans for t, mark in ((start, 1), (end, -1)))
    active = peak = overlap = 0
    covered = 0.
    last = edges[0][0]
    for now, event in edges:
        if active:
            covered += now-last
            overlap += int(event == 1)
        active += event
        peak = max(active, peak)
        last = now
    return peak, overlap, covered


def trial(folder, cert, key, *, count, lag, lines, providers, auto, adaptive, late=False):
    hosts = [f"s{i}.example.org" for i in range(providers)]
    policies = {f"p{i}":dict(hosts=[h], requests=count*2, window_seconds=3600,
                              bytes=count*MIB, interval_s=0) for i,h in enumerate(hosts)}
    if adaptive:
        for policy in policies.values():
            policy["adaptive"] = dict(initial_s=lag)
    hub = Frontier(folder/"hub", workers={"w":["cdxj"]}, consumer_id="pc", data_kind=KIND,
                   providers=policies, publisher=dict(reserve_bytes=0, claimants=["w"],
                   parallel=list(policies) if adaptive else []), idle_seconds=1)
    objects, later = prepare(hub, hosts, count, lines, late)
    intake = direct.Intake(hub, folder/"spool", nodes=["w"], reserve=0)
    inbox = Inbox(folder/"pc", "pc", KIND, disk_reserve=0, backlog_bytes=128*MIB)
    tokens = {n: secrets.token_urlsafe(40) for n in ("w", "pc")}
    (folder/"token").write_text(tokens["w"], encoding="ascii")
    times, results = {}, []
    args = SimpleNamespace(command="work", continuous=True, stop_file=folder/"stop", pause_file=None)

    def log(r):
        require(r["state"] in ("complete", "waiting"), "unexpected outcome " + str(r.get("reason")))
        if r["state"] == "complete":
            results.append(r)
            if len(results) == count:
                args.stop_file.touch()

    with ExitStack() as stack:
        arrived = Event()
        opener = origins(stack, objects, cert, key, lag, times, arrived)
        if late:
            stack.enter_context(patch.object(channels, "cpu_capacity", lambda: 1))
            publisher = stack.enter_context(ThreadPoolExecutor(1)).submit(later, arrived)
        port = stack.enter_context(serve(transport.Server(("127.0.0.1", 0), tokens, frontier=hub,
                                       intake=intake, cert_file=cert, key_file=key)))
        config = dict(state="worker", role="worker", node_id="w", data_kind=KIND, capabilities=["cdxj"],
                      push=True, outbox=dict(soft=128*MIB, hard=192*MIB, reserve=0),
                      control=dict(origin="https://127.0.0.1:"+str(port), token_file="token", ca_file="../local.pem"))
        if not auto:
            config["concurrency"] = 1
        save(folder/"worker.json", config)
        node = cli.Node(folder/"worker.json")
        original = node.job

        def job(command):
            tick = original(command)
            tick.__self__.opener = opener
            return tick
        node.job = job
        timer = Timer(30 + count*(1+lag), args.stop_file.touch)
        timer.start()
        try:
            with patch.object(cli, "_log", log):
                node.execute(args)
        finally:
            timer.cancel()
        if late:
            publisher.result()
            require({r["parsers"] for r in results} == {1}, "not one parser")
        require(len(results) == len({r["task_id"] for r in results}) == count, "missing or duplicate work")
        intake.account("w")
        receipt = direct.absorb(hub, intake.root, inbox, limit=count)
        require(not receipt["errors"] and receipt["acked"] == count, "incomplete delivery")
        for slot in channels.open_jobs(node, stack, 1).values():
            slot.tick(paused=True)
            require(slot.box.journal()[0] is None, "unfinished journal")
            with database(slot.box.path) as db:
                require(not db.execute("SELECT 1 FROM files").fetchone(), "leftover worker bytes")
    with database(hub.path) as db:
        rows = list(db.execute("""SELECT a.*,t.description,t.enqueued FROM attempts a JOIN tasks t USING(task_id)"""))
        require(len(rows) == count and all(r["node_id"] == "w" and r["outcome"] == "complete" and
                not r["late"] and not r["unknown"] and r["requests"] == 2 for r in rows), "bad attempts")
        require(tuple(db.execute("""SELECT count(*), count(DISTINCT task_id) FROM batches
                WHERE state='CLEANED' AND lost IS NULL AND received IS NOT NULL""").fetchone()) ==
                (count, count), "incomplete cleanup")
        charged = tuple(db.execute("SELECT sum(requests),sum(bytes) FROM providers").fetchone())
    expected_bytes = count*len(RULES)+sum(len(b) for fs in objects.values() for b in fs.values())
    require(charged == (2*count, expected_bytes) and sum(map(len,times.values())) == 2*count
            and sum(r["bytes"] for r in rows) == expected_bytes, "unreconciled cost")
    spans = []
    reports = {json.loads(r["description"])["source_url"]: r for r in rows}
    post = []
    items = inbox.ready(count+1)
    require(len(items) == count, "missing inbox")
    for item in items:
        task, manifest = item["task"], item["manifest"]
        p = urlsplit(task["source_url"])
        (span,) = times[p.hostname, p.path]
        spans.append(span)
        row = reports[task["source_url"]]
        require(row["issued"] <= span[0] < span[1] <= row["reported"], "GET outside lease")
        post.append((span[1], row["reported"]))
        require(task["transport"] == "https" and not item["late"] and
                len(list(evidence.records(inbox.file(manifest["batch_id"]), task, manifest, hub.limits)))
                == lines, "incomplete evidence")
    duration = max(r["reported"] for r in rows)-min(r["issued"] for r in rows)
    peak, overlap, covered = sweep(spans)
    service = sum(b-a for a,b in spans)
    # Intersect the union of downloads with the union of post-download
    # intervals. This counts real overlap, including verification, waits
    # for a parser, reporting and accounting. No CPU utilization is inferred.
    post_union = sweep(post)[2]
    intersection = max(0., covered + post_union - sweep(post+spans)[2])
    require((auto and (providers > 1 or adaptive)) or peak == 1, "unexpected concurrent original GET")
    extra = {}
    if late:
        _, second = sorted(rows, key=lambda r:r["enqueued"])
        initial, subsequent = sorted(spans)
        require(initial[0] < second["enqueued"] < initial[1], "publication outside initial GET")
        extra = dict(parsers=1, enqueued_after_first_start_ms=round(1000*(second["enqueued"]-initial[0]),2),
                     late_claim_wait_ms=round(1000*(second["issued"]-second["enqueued"]),2),
                     late_get_wait_ms=round(1000*(subsequent[0]-second["enqueued"]),2),
                     overlap_ms=round(1000*max(0, initial[1]-subsequent[0]),2))
    return dict(**extra, lag_ms=round(lag*1000), providers=providers, worker="auto" if auto else "one", adaptive=adaptive,
                attempts=count, acked=count, cleaned=count, charged_bytes=expected_bytes,
                source_requests=count*2, reports_s=round(count/duration,3), elapsed_s=round(duration,4),
                get_peak=peak, starts_during_other_get=overlap, get_p50_ms=round(median(b-a for a,b in spans)*1000,2),
                get_mean_inflight=round(service/duration,3), get_total_s=round(service,4),
                get_union_s=round(covered,4), no_original_get_s=round(duration-covered,4),
                post_get_union_s=round(post_union,4), get_during_post_get_s=round(intersection,4),
                lease_peak=sweep([(r["issued"],r["reported"]) for r in rows])[0],
                target_peak=max(r["target"] for r in results), slots_used=len({r["slot"] for r in results}))


def run(count, lag_ms, lines, repeats, late_only):
    require(count >= 8 and lag_ms > 0 and 0 < lines <= 256 and repeats > 0, "invalid fixture")
    matrix = dict(single_zero=(8, False, False, 0), auto_zero=(8, True, False, 0),
                  single=(8, False, False, lag_ms), auto=(8, True, False, lag_ms),
                  one_origin=(1, True, False, lag_ms), adaptive_origin=(1, True, True, lag_ms))
    with TemporaryDirectory() as temp:
        root = Path(temp)
        cert, key = certificate(root)
        late = [trial(root/("late"+str(i)), cert, key, count=2, lag=.35, lines=lines,
                      providers=2, auto=True, adaptive=False, late=True) for i in range(repeats)]
        if late_only:
            return dict(production=False, tls_loopback=True, fixture=KIND, net_eed=None, late_arrival=late)
        trials = {name: [] for name in matrix}
        for i in range(repeats):
            for name in (list(matrix) if not i%2 else reversed(matrix)):
                providers, auto, adaptive, delay = matrix[name]
                result = trial(root/(name+str(i)), cert, key, count=count, lag=delay/1000, lines=lines,
                               providers=providers, auto=auto, adaptive=adaptive)
                trials[name].append(result)
                print(i, name, result["elapsed_s"], result["get_peak"], file=sys.stderr, flush=True)
        fields = ("elapsed_s", "reports_s", "get_peak", "starts_during_other_get", "get_mean_inflight",
                  "get_p50_ms", "no_original_get_s", "post_get_union_s", "get_during_post_get_s")
        medians = {name:{k:round(median(r[k] for r in rows),4) for k in fields}
                   for name, rows in trials.items()}
        t = {name:m["elapsed_s"] for name,m in medians.items()}
        return dict(production=False, tls_loopback=True, fixture=KIND, net_eed=None,
                    count=count, lines=lines, original_delay_ms=lag_ms, trials=trials, medians=medians,
                    late_arrival=late,
                    speedup=round(t["single"]/t["auto"],3),
                    single_extra_s=round(t["single"]-t["single_zero"],4),
                    auto_extra_s=round(t["auto"]-t["auto_zero"],4))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=32)
    parser.add_argument("--lag-ms", type=int, default=180)
    parser.add_argument("--lines", type=int, default=16)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--late-only", action="store_true")
    print(json.dumps(run(**vars(parser.parse_args())), sort_keys=True, indent=2))
