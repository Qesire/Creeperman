"""Replay recorded directory responses through a fresh hub, injecting one HTTP 429.

No external network. Feed and CLI Worker use a private recording adapter. TLS
to the controller is real. Sleep the measured time_total of each matching GET,
using the median per URL for repeated robots responses. Keep policy delays,
actual parser, control and disk times. Use only successfully captured objects.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
from statistics import median
from tempfile import TemporaryDirectory
from threading import Lock
import time
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit

from check_directory_field_20261227 import TRACE, spans
from check_download_pipeline_20261227 import serve, certificate
from creeperman.d140 import channels, cli, direct, directory_feed as df, potential, transport
from creeperman.d140.common import database, fingerprint, MIB, require, save
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox


ORIGINS = ("education", "lsm", "impress")


class Recorded:
    held = "education"
    expected_tasks, expected_batches = 31, 50
    routes = {key: key for key in ORIGINS}
    acquire = True
    requests = 24

    def __init__(self, source):
        events = json.loads((source/"events.json").read_bytes())
        require(fingerprint(events) == TRACE, "wrong trace")
        rows = events["directories"]["wire"]
        self.data, self.exclude, self.calls = {}, [], []
        self.lock = Lock()
        self.refused = False
        for r in rows:
            if r["status"] != 200:
                continue
            url = r["url"]
            name = url.split("/")[-1] if url.endswith(".gz") else r["sha"]+".body"
            body = (source/"raw"/name).read_bytes()
            require(hashlib.sha256(body).hexdigest() == r["sha"], "changed response")
            delay = median(item["duration"] for item in rows if item["url"] == url)
            self.data[url] = (r, body, delay)
        for key in ORIGINS:
            index = df.INDEXES[key]
            self.exclude.extend(r["url"] for r in df.candidates(key, self.data[index][1])
                                if r["url"] not in self.data)

    @contextmanager
    def get(self, url, agent, timeout, *, check_deadline, headers=None):
        require(url in self.data and not headers, "uncaptured request")
        r, body, delay = self.data[url]
        start = time.time()
        with self.lock:
            limited = r["phase"] == "original" and r["service"] == self.held and not self.refused
            self.refused |= limited
        time.sleep(delay)
        check_deadline()
        extra = [("Content-Type", r["content_type"])]
        if r["encoding"]:
            extra.append(("Content-Encoding", r["encoding"]))
        if limited:
            body, extra = b"", [("Retry-After", "30")]
        with io.BytesIO(body) as f:
            f.status = 429 if limited else 200
            f.getheaders = lambda: extra+[("Content-Length", str(len(body)))]
            with self.lock:
                self.calls.append((r["service"], r["phase"], start, time.time(), f.status))
            yield f


def execute(base, capture, *, limit=2, feed_pause=None, summarize=None, include_collections=True):
    keys = list(dict.fromkeys(capture.routes.values()))
    policies = {k:dict(interval_s=2, adaptive=dict(initial_s=5), window_seconds=3600, requests=capture.requests,
                       bytes=64*MIB, hosts=[urlsplit(df.INDEXES[k]).hostname]) for k in keys}
    hub = Frontier(base/"hub", workers={"d":["discovery"], "a":["html","text"]},
                   consumer_id="pc", data_kind="recorded", providers=policies,
                   discovery=dict(node="d", low=2, high=6, online_s=180,
                                  providers={k:dict(requests_max=2, bytes_max=3*MIB) for k in keys}),
                   publisher=dict(reserve_bytes=0, claimants=["a"], parallel=keys))
    with database(hub.path, write=True) as db:
        potential.activate(db, "rank", time.time())
    intake = direct.Intake(hub, base/"spool", nodes=["a"], reserve=0)
    inbox = Inbox(base/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=512*MIB)
    feed = df.Feed(hub, base/"index", providers=capture.routes, max_pending=limit, acquire=capture.acquire,
                   opener=capture.get, exclude=capture.exclude, agent="Creeperman-D140/1.0",
                   include_collections=include_collections)
    with ExitStack() as stack:
        cert, key = certificate(base)
        tokens = {n:secrets.token_urlsafe(40) for n in ("a","pc","d")}
        (base/"token").write_text(tokens["a"], encoding="ascii")
        port = stack.enter_context(serve(transport.Server(("127.0.0.1", 0), tokens, frontier=hub,
                                          intake=intake, cert_file=cert, key_file=key)))
        save(base/"worker.json", dict(state="worker", role="worker", node_id="a", data_kind="recorded",
             capabilities=["html","text"], push=True, reuse_http=True, outbox=dict(soft=320*MIB, hard=512*MIB, reserve=0),
             control=dict(origin=f"https://127.0.0.1:{port}", token_file="token", ca_file="local.pem")))
        node = cli.Node(base/"worker.json")
        original = node.job

        def job(cmd):
            tick = original(cmd)
            tick.__self__.opener = capture.get
            return tick

        node.job = job
        args = SimpleNamespace(command="work", continuous=True, stop_file=base/"stop", pause_file=None)
        stack.enter_context(patch.object(cli, "_log", lambda r: None))
        stack.enter_context(patch.object(channels, "cpu_capacity", lambda: 1))
        pool = stack.enter_context(ThreadPoolExecutor(4))
        worker = pool.submit(node.execute, args)
        began = time.time()
        try:
            while time.time()-began < 360:
                if worker.done():
                    raise RuntimeError(worker.result())
                if not feed_pause or not feed_pause[0] <= time.time()-began < feed_pause[1]:
                    feed.tick(pool)
                require(not feed.problems, "invalid index")
                intake.account("a")
                received = direct.absorb(hub, intake.root, inbox, limit=128)
                require(not received["errors"], "inbox failure")
                with database(hub.path) as db:
                    done = db.execute("SELECT count(*) FROM tasks WHERE state='PRODUCED'").fetchone()[0]
                    cleaned = db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0]
                if done == capture.expected_tasks and cleaned == capture.expected_batches:
                    break
                time.sleep(.5)
        finally:
            args.stop_file.touch()
            worker.result(timeout=100)
    return (summarize or measure)(hub, capture, began)


def debits(db, maximum=24):
    # The providers table rolls over on the hour. Compare its live window
    # with that window's receipts, then compare all receipts with the wire.
    windows, total = Counter(), Counter()
    for provider, window, requests in db.execute("""
            SELECT provider,window,json_extract(CAST(cost AS TEXT),'$.requests') FROM discovery_attempts
            UNION ALL SELECT t.provider,a.window,a.requests FROM attempts a JOIN tasks t USING(task_id)"""):
        windows[provider, window] += requests
        total[provider] += requests
    for provider, window, requests in db.execute("SELECT provider,window,requests FROM providers"):
        require(windows[provider, window] == requests, "wrong current window")
    require(max(windows.values()) <= maximum, "exceeded window")
    return total


def measure(hub, capture, began):
    with database(hub.path) as db:
        rows = [dict(r) for r in db.execute("""SELECT t.provider,t.task_id,a.issued,a.reported,a.reason,
            a.outcome,a.retry_after,a.late,t.enqueued,coalesce(n.at,a.reported) AS released
            FROM attempts a JOIN tasks t USING(task_id)
            LEFT JOIN network_finished n ON a.attempt_id=n.attempt_id ORDER BY a.issued""")]
        budget = debits(db, capture.requests)
        signed = db.execute("SELECT count(*) FROM batches WHERE received IS NOT NULL AND state='CLEANED'").fetchone()[0]
    require(budget == Counter(c[0] for c in capture.calls), "wrong debit")
    limited, = [a for a in rows if a["reason"] == "service_backoff_429"]
    lo, hi = limited["reported"], limited["reported"]+30
    require(limited["retry_after"] == 30 and not any(lo < c[2] < hi for c in capture.calls
            if c[0] == capture.held), "retry too early")
    complete = [a for a in rows if a["outcome"] == "complete"]
    retried, = [r for r in complete if r["task_id"] == limited["task_id"]]
    require(len(rows) == capture.expected_tasks+1 and len({a["task_id"] for a in complete}) == capture.expected_tasks
            and retried["issued"] >= hi
            and not any(a["late"] for a in rows) and signed == capture.expected_batches, "incomplete retry")
    peers = [r for r in complete if lo < r["issued"] < r["reported"] < hi]
    require(peers and all(r["provider"] != capture.held for r in peers), "no peer refill")
    live = spans([(max(lo,r["issued"]), min(hi,r["reported"])) for r in complete
                  if r["issued"] < hi and r["reported"] > lo])
    # When no lease is active, a positive provider floor remains mandatory
    # after its last network release. Charge any remaining gap as potentially
    # dispatchable, even if the feed has no eligible work at that moment.
    waits = []
    for r in complete:
        if r["provider"] != capture.held:
            start = max(lo, r["released"])
            end = min(hi, r["released"]+2)
            if end > start:
                waits.append((r["provider"], start, end))
    points = {lo, hi}
    for row in complete:
        points.update(v for v in (row["issued"], row["reported"]) if lo < v < hi)
    for name, start, end in waits:
        points.update((start, end))
    gaps = []
    for start, end in zip(sorted(points), sorted(points)[1:]):
        if any(row["issued"] <= start < row["reported"] for row in complete):
            continue
        held = sorted(k for k, a, b in waits if a <= start < b)
        gaps.append(dict(offset_s=round(start-lo, 4), duration_ms=round(1000*(end-start), 2), cooling=held))
    recovery = [r for r in complete if r["provider"] == capture.held]
    return dict(offline=True, simulated_status=429, gaps=gaps,
                recovered_provider_after_hold_s=round(recovery[0]["issued"]-hi,4),
                **{"other_"+capture.held+"_completions_before_retry": sum(
                    r["reported"] <= retried["issued"] for r in recovery)},
                simulated_timing="curl_total_plus_real_control", retry_after_s=30, providers=budget, workers=1, parsers=1,
                accepted_batches=signed, attempts=len(rows), complete=len(complete), held_window_leases=live,
                new_and_reported_during_hold=Counter(r["provider"] for r in peers),
                same_task_retry_after_hold_s=round(retried["issued"]-hi, 4),
                elapsed_to_last_report_s=round(max(a["reported"] for a in rows)-began, 3))


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        result = execute(Path(folder), Recorded(Path(os.environ["D140_DIRECTORY_INPUTS"])))
        print(json.dumps(result, sort_keys=True, indent=2))
