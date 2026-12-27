"""An independent origin may arrive after the last grant quoted zero room."""
from contextlib import contextmanager
from io import BytesIO
import threading
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, cdx
from relevance_fixtures import target_task
from test_d140_channels import fixture
from test_d140_direct import server, TOKEN
from creeperman.d140 import channels, direct, resources, transport
from creeperman.d140.common import database, MIB
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import slot_roots
from creeperman.d140.worker import Worker


@pytest.mark.parametrize("parsers", [1, 2])
def test_new_origin_downloads_while_initial_window_is_full(tmp_path, monkeypatch, parsers):
    f, _, inbox, node = fixture(tmp_path)
    node.values["concurrency"] = "auto"
    monkeypatch.setattr(channels, "cpu_capacity", lambda: parsers)
    monkeypatch.setattr(resources, "available", lambda _: 320*parsers*MIB)
    hosts = {f"p{i}": f"p{i}.example.org" for i in range(parsers+1)}
    f.central = Frontier(tmp_path/"origins", workers=f.central.workers, consumer_id="pc",
                         data_kind=KIND, publisher=dict(claimants=["w"], reserve_bytes=0),
                         providers={p: dict(hosts=[h], requests=2, bytes=MIB, window_seconds=3600,
                                            interval_s=0) for p, h in hosts.items()})
    intake = direct.Intake(f.central, tmp_path/"direct", nodes=["w"], reserve=0)
    bodies = {host: cdx(host) for host in hosts.values()}

    def enqueue(p):
        task = f.source(bodies[hosts[p]], p)
        task.pop("source_semantics")
        task["source_url"] = f"https://{hosts[p]}/indexes/{p}.cdxj"
        f.central.enqueue(target_task(task), provider=p, contract="fixture", transport="https",
                          requests_max=2, bytes_max=MIB, output_max_bytes=MIB)

    late = f"p{parsers}"
    for i in range(parsers):
        enqueue(f"p{i}")
    lock = threading.Lock()
    arrivals = []
    released = threading.Event()

    @contextmanager
    def open_fixture(url, agent, timeout):
        parsed = urlsplit(url)
        host, rules = parsed.hostname, parsed.path == "/robots.txt"
        if not rules:
            with lock:
                arrivals.append(host)
                if len(arrivals) == parsers:
                    # Each old task already has its grant. Only now does
                    # another publisher make the independent task ready.
                    enqueue(late)
                if host == hosts[late]:
                    released.set()
            assert released.wait(6), "late origin had to wait for a download to finish"
        stream = BytesIO(b"" if rules else bodies[host])
        stream.status, stream.getheaders = (404 if rules else 200), lambda: []
        yield stream

    job = node.job

    def work(command):
        tick = job(command)
        tick.__self__.opener = open_fixture
        return tick

    node.job = work
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=None)
    completed = set()

    def log(row):
        if row["state"] == "complete":
            assert row["parsers"] == parsers
            assert row["download_ms"] > 0 and "network" not in row["cost"]
            completed.add(row["task_id"])
            if len(completed) == len(hosts):
                args.stop_file.touch()

    with server(f, intake) as client:
        node.client = lambda cfg: transport.Client(client.url.geturl(), TOKEN["w"])
        timer = threading.Timer(15, args.stop_file.touch)
        timer.start()
        try:
            channels.run(node, args, log)
        finally:
            timer.cancel()
        intake.account("w")
        assert direct.absorb(f.central, intake.root, inbox)["acked"] == len(hosts)
    assert sorted(arrivals) == sorted(hosts.values())
    with database(f.central.path) as db:
        rows = list(db.execute("SELECT issued,reported,requests FROM attempts"))
        assert len(rows) == len(completed) == len(hosts) and all(r["requests"] == 2 for r in rows)
        assert max(r["issued"] for r in rows) < min(r["reported"] for r in rows)


def test_one_pending_transfer_reuses_only_one_empty_scout(tmp_path, monkeypatch):
    _, _, _, node = fixture(tmp_path)
    node.values["concurrency"] = "auto"
    monkeypatch.setattr(channels, "cpu_capacity", lambda: 1)
    monkeypatch.setattr(resources, "available", lambda _: 1024*MIB)
    args = SimpleNamespace(stop_file=tmp_path/"stop", pause_file=None)
    finished = threading.Event()
    probes = []
    grant = dict(transport="https", grant={"requests_max": 2})
    node.client = lambda cfg: SimpleNamespace(claim_batch=lambda *_: {"tasks": [grant]})
    # Even after slower jobs, a real long poll pays only its short
    # retry gap. Its lone scout must not exponentially back off again.
    pool = channels.pool_capacity
    prior = pool.Pipeline(16, 1)
    prior.last = (.05, 20.)
    quotes = pool.Quotes(4)
    monkeypatch.setattr(pool, "Pipeline", lambda *a, **kw: prior)
    monkeypatch.setattr(pool, "Quotes", lambda *a: quotes)

    def tick(worker, *, paused):
        assert not paused
        if worker.box.stream_slot == 0:
            worker.frontier.claim_batch("w", {})
            worker.on_claim(0)
            assert finished.wait(5)
            return dict(state="complete")
        worker.frontier.claim_started = channels.time.monotonic()
        return dict(state="waiting", reason="queue_wait", retry_after_s=.1)

    def log(row):
        if row["state"] == "waiting":
            probes.append((row["slot"], row["target"]))
            if len(probes) == 3:
                args.stop_file.touch()
                finished.set()

    monkeypatch.setattr(Worker, "tick", tick)
    channels.run(node, args, log)
    assert probes == [(1, 2)] * 3
    assert .1 <= quotes.wait < .12
    assert set(slot_roots(node.root)) == {0, 1}


def test_only_paid_transfer_grants_allow_a_scout():
    client = SimpleNamespace(claim_batch=lambda node, body: {"tasks": [body]})
    rpc = channels.Calls(client, threading.BoundedSemaphore(1))
    for transport_name, requests in [("https", 2), ("https", 0), ("retained", 0)]:
        rpc.begin_tick()
        assert not rpc.network_grant
        rpc.claim_batch("w", dict(transport=transport_name, grant={"requests_max": requests}))
        assert rpc.network_grant is bool(requests)
